import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from a2a.helpers import new_task_from_user_message, new_text_message
from a2a.server.agent_execution.agent_executor import AgentExecutor
from a2a.server.agent_execution.context import RequestContext
from a2a.server.events.event_queue import EventQueue
from a2a.server.request_handlers.default_request_handler import LegacyRequestHandler
from a2a.server.routes.common import DefaultServerCallContextBuilder
from a2a.server.routes.jsonrpc_routes import JsonRpcDispatcher
from a2a.server.tasks.inmemory_task_store import InMemoryTaskStore
from a2a.types import Role, TaskState

ROOT = Path(__file__).resolve().parent


def utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + f".{int(time.time() * 1000) % 1000:03d}Z"


class ExecutionGuard:
    def __init__(self, port: int):
        self.path = ROOT / "state" / f"guard-{port}.sqlite3"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.pending: dict[str, asyncio.Future] = {}
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS execution_records (
                owner TEXT NOT NULL,
                message_id TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                state TEXT NOT NULL,
                task_id TEXT,
                response_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (owner, message_id)
            )
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS business_effects (
                business_key TEXT PRIMARY KEY,
                effect_id TEXT NOT NULL,
                result_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        self.conn.commit()

    def now(self) -> str:
        return utc_now()

    def begin(self, owner: str, message_id: str, request_hash: str) -> tuple[str, dict[str, Any] | None, asyncio.Future | None]:
        with self.lock:
            row = self.conn.execute(
                "SELECT request_hash, state, response_json FROM execution_records WHERE owner=? AND message_id=?",
                (owner, message_id),
            ).fetchone()
            if row:
                if row[0] != request_hash:
                    return "conflict", None, None
                if row[1] == "done" and row[2]:
                    return "done", json.loads(row[2]), None
                future = self.pending.get(f"{owner}:{message_id}")
                if future is not None:
                    return "wait", None, future
                return "recover", None, None
            now = self.now()
            self.conn.execute(
                "INSERT INTO execution_records VALUES (?,?,?,?,NULL,NULL,?,?)",
                (owner, message_id, request_hash, "running", now, now),
            )
            self.conn.commit()
            loop = asyncio.get_running_loop()
            future = loop.create_future()
            self.pending[f"{owner}:{message_id}"] = future
            return "new", None, future

    def finish(self, owner: str, message_id: str, task_id: str, response: dict[str, Any]) -> None:
        with self.lock:
            self.conn.execute(
                "UPDATE execution_records SET state='done', task_id=?, response_json=?, updated_at=? WHERE owner=? AND message_id=?",
                (task_id, json.dumps(response, ensure_ascii=False), self.now(), owner, message_id),
            )
            self.conn.commit()
            future = self.pending.pop(f"{owner}:{message_id}", None)
            if future and not future.done():
                future.set_result(response)

    def fail(self, owner: str, message_id: str) -> None:
        with self.lock:
            self.conn.execute(
                "UPDATE execution_records SET state='failed', updated_at=? WHERE owner=? AND message_id=?",
                (self.now(), owner, message_id),
            )
            self.conn.commit()
            future = self.pending.pop(f"{owner}:{message_id}", None)
            if future and not future.done():
                future.set_exception(RuntimeError("execution failed"))

    def business_begin(self, business_key: str) -> dict[str, Any] | None:
        with self.lock:
            row = self.conn.execute(
                "SELECT effect_id, result_json FROM business_effects WHERE business_key=?",
                (business_key,),
            ).fetchone()
            return {"effect_id": row[0], **json.loads(row[1])} if row else None

    def business_finish(self, business_key: str, effect_id: str, result: dict[str, Any]) -> None:
        with self.lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO business_effects VALUES (?,?,?,?)",
                (business_key, effect_id, json.dumps(result, ensure_ascii=False), self.now()),
            )
            self.conn.commit()


class RetryExecutor(AgentExecutor):
    def __init__(self, args, guard: ExecutionGuard | None = None):
        self.args = args
        self.guard = guard
        self.events_path = ROOT / "logs" / f"events-{args.port}.jsonl"
        self.effects_path = ROOT / "logs" / f"effects-{args.port}.jsonl"
        # Port-separated ledgers keep crash experiments independent.
        self.events_path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, path: Path, record: dict[str, Any]) -> None:
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")

    def event(self, kind: str, context: RequestContext, **data) -> dict[str, Any]:
        message = context.message
        record = {
            "ts": utc_now(),
            "monotonic": time.perf_counter(),
            "kind": kind,
            "task_id": context.task_id,
            "context_id": context.context_id,
            "message_id": message.message_id if message else None,
            "request_message_task_id": message.task_id if message else None,
            "request_context_id": message.context_id if message else None,
            "data": data,
        }
        self.write(self.events_path, record)
        return record

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        run_id = context.call_context.state.get("experiment_id", uuid.uuid4().hex)
        raw = context.get_user_input()
        try:
            command = json.loads(raw)
        except json.JSONDecodeError:
            command = {"operation": "echo", "amount": 0}

        message = context.message
        request_key = f"{message.message_id}:{context.task_id}"
        request_hash = hashlib.sha256(
            json.dumps(command, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        owner = "lab-owner"
        guard_state = "disabled"
        guard_future = None
        self.event("execute_enter", context, run_id=run_id, command=command, pid=os.getpid(), guard=guard_state)

        if self.guard and command.get("business_guard"):
            business_key = command.get("business_key")
            previous = self.guard.business_begin(business_key)
            if previous:
                self.event("business_guard_hit", context, run_id=run_id, business_key=business_key, effect_id=previous["effect_id"])
                result = dict(previous, replayed=True, message_id=message.message_id, task_id=context.task_id)
                await event_queue.enqueue_event(new_text_message(
                    json.dumps(result, ensure_ascii=False), role=Role.ROLE_AGENT,
                    task_id=context.task_id, context_id=context.context_id,
                ))
                return

        updater = None
        if self.args.task_mode:
            from a2a.server.tasks.task_updater import TaskUpdater
            updater = TaskUpdater(event_queue, context.task_id, context.context_id)
            if context.current_task is None:
                initial = new_task_from_user_message(context.message)
                await event_queue.enqueue_event(initial)
                await updater.start_work()

        delay_ms = command.get("delay_ms", self.args.delay_ms)
        if delay_ms:
            await asyncio.sleep(delay_ms / 1000)

        fault = command.get("fault", self.args.fault)
        if os.environ.get("A2A_DISABLE_FAULTS") == "1":
            fault = "none"
        if fault == "before_effect":
            self.event("fault_before_effect", context, run_id=run_id)
            os._exit(81)

        effect_id = uuid.uuid4().hex
        effect = {
            "ts": utc_now(),
            "effect_id": effect_id,
            "message_id": message.message_id,
            "task_id": context.task_id,
            "context_id": context.context_id,
            "request_key": request_key,
            "run_id": run_id,
            "operation": command.get("operation"),
            "business_key": command.get("business_key"),
            "amount": command.get("amount"),
            "pid": os.getpid(),
        }
        self.write(self.effects_path, effect)
        self.event("effect_committed", context, run_id=run_id, effect_id=effect_id)

        if fault == "after_effect":
            self.event("fault_after_effect", context, run_id=run_id, effect_id=effect_id)
            os._exit(82)

        response_delay_ms = command.get("response_delay_ms", self.args.response_delay_ms)
        if response_delay_ms:
            await asyncio.sleep(response_delay_ms / 1000)

        result = {
            "ok": True,
            "effect_id": effect_id,
            "message_id": message.message_id,
            "task_id": context.task_id,
            "context_id": context.context_id,
            "amount": command.get("amount"),
            "run_id": run_id,
        }
        reply = json.dumps(result, ensure_ascii=False, separators=(",", ":"))

        if updater is not None and command.get("final_state") == "input_required":
            await updater.requires_input(
                message=new_text_message(
                    reply,
                    role=Role.ROLE_AGENT,
                    task_id=context.task_id,
                    context_id=context.context_id,
                )
            )
        elif updater is not None:
            await updater.complete(
                message=new_text_message(
                    reply,
                    role=Role.ROLE_AGENT,
                    task_id=context.task_id,
                    context_id=context.context_id,
                )
            )
        else:
            outbound = new_text_message(
                reply,
                role=Role.ROLE_AGENT,
                task_id=context.task_id,
                context_id=context.context_id,
            )
            await event_queue.enqueue_event(outbound)

        self.event("execute_return", context, run_id=run_id, effect_id=effect_id)

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        self.event("cancel", context)


class ContextBuilder(DefaultServerCallContextBuilder):
    def build(self, request: Request):
        context = super().build(request)
        context.state["experiment_id"] = request.headers.get("x-experiment-id", "")
        return context


def build_app(args) -> Starlette:
    executor = RetryExecutor(args)
    store = InMemoryTaskStore()
    handler = LegacyRequestHandler(agent_executor=executor, task_store=store, agent_card=None)
    dispatcher = JsonRpcDispatcher(handler, context_builder=ContextBuilder())

    async def health(request: Request):
        return JSONResponse({"ok": True, "pid": os.getpid(), "port": args.port, "task_mode": args.task_mode})

    async def a2a_endpoint(request: Request):
        return await dispatcher.handle_requests(request)

    return Starlette(routes=[Route("/health", health), Route("/a2a", a2a_endpoint, methods=["POST"])])


class ResponseDropMiddleware:
    """Drop the first generated HTTP response for a marked message once."""

    def __init__(self, app, port: int):
        self.app = app
        self.port = port
        self.dropped: set[str] = set()

    def write_event(self, scope, data: dict[str, Any]) -> None:
        path = ROOT / "logs" / f"events-{self.port}.jsonl"
        record = {
            "ts": utc_now(),
            "monotonic": time.perf_counter(),
            "kind": "response_suppressed",
            "task_id": None,
            "context_id": None,
            "message_id": data.get("message_id"),
            "request_message_task_id": None,
            "request_context_id": None,
            "data": data,
        }
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http" or scope.get("path") != "/a2a":
            await self.app(scope, receive, send)
            return

        chunks = []
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                return
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        raw = b"".join(chunks)
        try:
            rpc = json.loads(raw)
            message = (rpc.get("params") or {}).get("message") or {}
            text = "\n".join(
                part.get("text", "") for part in message.get("parts", [])
                if isinstance(part, dict)
            )
            command = json.loads(text)
        except (json.JSONDecodeError, AttributeError):
            command = {}
            message = {}

        mid = message.get("message_id")
        drop = (
            command.get("fault") == "response_lost"
            and os.environ.get("A2A_DISABLE_FAULTS") != "1"
            and mid not in self.dropped
        )

        async def replay_receive():
            return {"type": "http.request", "body": raw, "more_body": False}

        if not drop:
            await self.app(scope, replay_receive, send)
            return

        self.dropped.add(mid)

        async def suppress_send(message):
            return None

        await self.app(scope, replay_receive, suppress_send)
        self.write_event(scope, {
            "run_id": scope.get("headers") and dict(scope["headers"]).get(b"x-experiment-id", b"").decode(),
            "message_id": mid,
        })


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9201)
    parser.add_argument("--delay-ms", type=int, default=0)
    parser.add_argument("--response-delay-ms", type=int, default=0)
    parser.add_argument("--fault", choices=["none", "before_effect", "after_effect"], default="none")
    parser.add_argument("--task-mode", action="store_true")
    args = parser.parse_args()
    app = ResponseDropMiddleware(build_app(args), args.port)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
