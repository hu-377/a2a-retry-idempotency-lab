import argparse
import asyncio
import datetime as dt
import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

ROOT = Path(__file__).resolve().parent


def utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def response_route(body: str) -> tuple[str, str]:
    try:
        data = json.loads(body)
        result = data.get("result") or {}
        task = result.get("task") or result
        task_id = task.get("taskId") or task.get("id") or ""
        context_id = task.get("contextId") or ""
        return task_id, context_id
    except (json.JSONDecodeError, AttributeError):
        return "", ""


class GuardStore:
    def __init__(
        self,
        path: Path,
        ttl_seconds: float = 0,
        unknown_policy: str = "block",
        business_atomic: bool = False,
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.ttl_seconds = ttl_seconds
        self.unknown_policy = unknown_policy
        self.business_atomic = business_atomic
        self.pending_business: dict[str, asyncio.Future] = {}
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS message_records (
                owner TEXT NOT NULL,
                message_id TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                task_id TEXT NOT NULL,
                context_id TEXT NOT NULL,
                state TEXT NOT NULL,
                response_body TEXT,
                status_code INTEGER,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (owner, message_id)
            )
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS business_records (
                owner TEXT NOT NULL,
                business_key TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'done',
                response_body TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (owner, business_key)
            )
        """)
        columns = {
            row[1] for row in self.conn.execute("PRAGMA table_info(business_records)")
        }
        if "state" not in columns:
            self.conn.execute(
                "ALTER TABLE business_records ADD COLUMN state TEXT NOT NULL DEFAULT 'done'"
            )
        if "updated_at" not in columns:
            self.conn.execute(
                "ALTER TABLE business_records ADD COLUMN updated_at TEXT"
            )
        self.conn.commit()
        self.pending: dict[str, asyncio.Future] = {}

    def request_hash(self, message: dict[str, Any]) -> str:
        # taskId/contextId are routing data. A first-send retry may gain these
        # identifiers after the client learns them from an earlier response.
        canonical = {
            "role": message.get("role"),
            "parts": message.get("parts", []),
        }
        return hashlib.sha256(
            json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode()
        ).hexdigest()

    @staticmethod
    def route_conflict(row_task: str, row_context: str, message: dict[str, Any]) -> bool:
        new_task = message.get("taskId") or ""
        new_context = message.get("contextId") or ""
        return bool(
            (row_task and new_task and row_task != new_task)
            or (row_context and new_context and row_context != new_context)
        )

    def update_route(self, owner: str, mid: str, task_id: str, context_id: str) -> None:
        self.conn.execute(
            """
            UPDATE message_records
            SET task_id=CASE WHEN task_id='' THEN ? ELSE task_id END,
                context_id=CASE WHEN context_id='' THEN ? ELSE context_id END
            WHERE owner=? AND message_id=?
            """,
            (task_id, context_id, owner, mid),
        )
        self.conn.commit()

    def begin_message(self, owner: str, mid: str, digest: str, message: dict[str, Any]):
        key = f"{owner}:{mid}"
        row = self.conn.execute(
            """
            SELECT request_hash,task_id,context_id,state,response_body,status_code,updated_at
            FROM message_records WHERE owner=? AND message_id=?
            """,
            (owner, mid),
        ).fetchone()

        if row and row[3] == "done" and row[6] and self.ttl_seconds > 0:
            updated = dt.datetime.strptime(row[6], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
            if (dt.datetime.now(dt.timezone.utc) - updated).total_seconds() > self.ttl_seconds:
                self.conn.execute(
                    "DELETE FROM message_records WHERE owner=? AND message_id=?",
                    (owner, mid),
                )
                self.conn.commit()
                row = None

        if row:
            if row[0] != digest:
                return "payload_conflict", None
            if self.route_conflict(row[1] or "", row[2] or "", message):
                return "route_conflict", None

            new_task = message.get("taskId") or ""
            new_context = message.get("contextId") or ""
            if (new_task and not row[1]) or (new_context and not row[2]):
                self.update_route(owner, mid, new_task, new_context)

            if row[3] == "done" and row[4]:
                return "done", {"body": row[4], "status": row[5]}
            if row[3] == "unknown":
                if self.unknown_policy == "retry":
                    self.conn.execute(
                        "DELETE FROM message_records WHERE owner=? AND message_id=?",
                        (owner, mid),
                    )
                    self.conn.commit()
                else:
                    return "unknown", None
            else:
                future = self.pending.get(key)
                if future is not None:
                    return "wait", future
                if self.unknown_policy == "block":
                    return "unknown", None
                self.conn.execute(
                    "DELETE FROM message_records WHERE owner=? AND message_id=?",
                    (owner, mid),
                )
                self.conn.commit()

        now = utc_now()
        self.conn.execute(
            "INSERT OR REPLACE INTO message_records VALUES (?,?,?,?,?,'running',NULL,NULL,?,?)",
            (
                owner, mid, digest, message.get("taskId") or "",
                message.get("contextId") or "", now, now,
            ),
        )
        self.conn.commit()
        future = asyncio.get_running_loop().create_future()
        self.pending[key] = future
        return "new", future

    def finish_message(self, owner: str, mid: str, response_body: str, status_code: int) -> None:
        task_id, context_id = response_route(response_body)
        self.conn.execute(
            """
            UPDATE message_records
            SET state='done',response_body=?,status_code=?,updated_at=?,
                task_id=CASE WHEN task_id='' THEN ? ELSE task_id END,
                context_id=CASE WHEN context_id='' THEN ? ELSE context_id END
            WHERE owner=? AND message_id=?
            """,
            (
                response_body, status_code, utc_now(), task_id,
                context_id, owner, mid,
            ),
        )
        self.conn.commit()
        future = self.pending.pop(f"{owner}:{mid}", None)
        if future and not future.done():
            future.set_result({"body": response_body, "status": status_code})

    def mark_unknown(self, owner: str, mid: str) -> None:
        self.conn.execute(
            "UPDATE message_records SET state='unknown',updated_at=? WHERE owner=? AND message_id=?",
            (utc_now(), owner, mid),
        )
        self.conn.commit()
        future = self.pending.pop(f"{owner}:{mid}", None)
        if future and not future.done():
            future.set_result({"unknown": True})

    def begin_business(self, owner: str, business_key: str):
        key = f"{owner}:{business_key}"
        now = utc_now()
        self.conn.execute("BEGIN IMMEDIATE")
        row = self.conn.execute(
            "SELECT state,response_body FROM business_records WHERE owner=? AND business_key=?",
            (owner, business_key),
        ).fetchone()
        if row:
            self.conn.commit()
            if row[0] == "done" and row[1]:
                return "done", {"body": row[1]}
            future = self.pending_business.get(key)
            if future is not None:
                return "wait", future
            return "unknown", None
        self.conn.execute(
            "INSERT INTO business_records VALUES (?,?, 'running', NULL, ?, ?)",
            (owner, business_key, now, now),
        )
        self.conn.commit()
        future = asyncio.get_running_loop().create_future()
        self.pending_business[key] = future
        return "new", future

    def finish_business(self, owner: str, business_key: str, body: str | None) -> None:
        now = utc_now()
        if body is None:
            self.conn.execute(
                "UPDATE business_records SET state='unknown',updated_at=? WHERE owner=? AND business_key=?",
                (now, owner, business_key),
            )
        else:
            self.conn.execute(
                "UPDATE business_records SET state='done',response_body=?,updated_at=? WHERE owner=? AND business_key=?",
                (body, now, owner, business_key),
            )
        self.conn.commit()
        future = self.pending_business.pop(f"{owner}:{business_key}", None)
        if future and not future.done():
            future.set_result({"body": body} if body else {"unknown": True})


def rewrite_rpc_id(body: str, request_id: Any) -> str:
    try:
        data = json.loads(body)
        if isinstance(data, dict) and "id" in data:
            data["id"] = request_id
            return json.dumps(data, ensure_ascii=False)
    except json.JSONDecodeError:
        pass
    return body


def extract_command(message: dict[str, Any]) -> dict[str, Any]:
    texts = [
        p.get("text", "") for p in message.get("parts", [])
        if isinstance(p, dict) and "text" in p
    ]
    if not texts:
        return {}
    try:
        value = json.loads("\n".join(texts))
        return value if isinstance(value, dict) else {}
    except json.JSONDecodeError:
        return {}


def rpc_error(request_id: Any, message: str, reason: str) -> JSONResponse:
    return JSONResponse({
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {
            "code": -32000,
            "message": message,
            "data": [{"reason": reason}],
        },
    })


def build_app(upstream: str, store: GuardStore) -> Starlette:
    async def health(request: Request):
        return JSONResponse({"ok": True, "upstream": upstream})

    async def proxy(request: Request):
        raw = await request.body()
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return Response(raw, status_code=400, media_type="application/json")

        headers = {
            "Content-Type": "application/json",
            "A2A-Version": "1.0",
            "X-Experiment-Id": request.headers.get("X-Experiment-Id", ""),
        }
        if data.get("method") != "SendMessage":
            async with httpx.AsyncClient(timeout=60, trust_env=False) as client:
                resp = await client.post(upstream, content=raw, headers=headers)
            return Response(resp.content, status_code=resp.status_code, media_type="application/json")

        params = data.get("params") or {}
        message = params.get("message") or {}
        mid = message.get("messageId")
        owner = request.headers.get("X-Caller-Id", "lab-owner")
        request_id = data.get("id")
        command = extract_command(message)
        business_key = command.get("business_key") if command.get("business_guard") else None

        business_future = None
        if business_key and store.business_atomic:
            business_state, business_future = store.begin_business(owner, business_key)
            if business_state == "done":
                return Response(
                    rewrite_rpc_id(business_future["body"], request_id), status_code=200,
                    media_type="application/json", headers={"X-Guard": "business-hit"},
                )
            if business_state == "unknown":
                response = rpc_error(
                    request_id,
                    "business outcome unresolved; reconcile the ledger before retry",
                    "BUSINESS_OUTCOME_UNKNOWN",
                )
                response.headers["X-Guard"] = "business-unknown"
                return response
            if business_state == "wait":
                result = await business_future
                if result.get("unknown"):
                    response = rpc_error(
                        request_id,
                        "business outcome unresolved; reconcile the ledger before retry",
                        "BUSINESS_OUTCOME_UNKNOWN",
                    )
                    response.headers["X-Guard"] = "business-unknown"
                    return response
                return Response(
                    rewrite_rpc_id(result["body"], request_id), status_code=200,
                    media_type="application/json", headers={"X-Guard": "business-wait"},
                )

        if not mid:
            async with httpx.AsyncClient(timeout=60, trust_env=False) as client:
                resp = await client.post(upstream, content=raw, headers=headers)
            return Response(resp.content, status_code=resp.status_code, media_type="application/json")

        digest = store.request_hash(message)
        state, pending = store.begin_message(owner, mid, digest, message)
        if state == "payload_conflict":
            response = rpc_error(request_id, "messageId payload conflict", "PAYLOAD_CONFLICT")
            response.headers["X-Guard"] = "payload-conflict"
            return response
        if state == "route_conflict":
            response = rpc_error(request_id, "messageId route conflict", "ROUTE_CONFLICT")
            response.headers["X-Guard"] = "route-conflict"
            return response
        if state == "unknown":
            response = rpc_error(
                request_id,
                "messageId outcome unresolved; reconcile before retry",
                "OUTCOME_UNKNOWN",
            )
            response.headers["X-Guard"] = "unknown"
            return response
        if state == "done":
            return Response(
                rewrite_rpc_id(pending["body"], request_id), status_code=pending["status"],
                media_type="application/json", headers={"X-Guard": "message-hit"},
            )
        if state == "wait":
            result = await pending
            if result.get("unknown"):
                response = rpc_error(
                    request_id,
                    "messageId outcome unresolved; reconcile before retry",
                    "OUTCOME_UNKNOWN",
                )
                response.headers["X-Guard"] = "unknown"
                return response
            return Response(
                rewrite_rpc_id(result["body"], request_id), status_code=result["status"],
                media_type="application/json", headers={"X-Guard": "message-wait"},
            )

        async def forward_to_upstream() -> Response:
            try:
                async with httpx.AsyncClient(timeout=60, trust_env=False) as client:
                    resp = await client.post(upstream, content=raw, headers=headers)
                # Any complete HTTP response, including a JSON-RPC error, is a
                # definite protocol outcome. Some -32603 paths occur after the
                # executor has committed its effect, so errors are not erased.
                body = resp.text
                store.finish_message(owner, mid, body, resp.status_code)
                try:
                    response_data = resp.json()
                    success = "result" in response_data and "error" not in response_data
                except (json.JSONDecodeError, AttributeError):
                    success = False
                if business_key and store.business_atomic:
                    store.finish_business(owner, business_key, body if success else None)
                return Response(
                    resp.content, status_code=resp.status_code,
                    media_type="application/json", headers={"X-Guard": "executed"},
                )
            except Exception as exc:
                store.mark_unknown(owner, mid)
                if business_key and store.business_atomic:
                    store.finish_business(owner, business_key, None)
                body = json.dumps({
                    "jsonrpc": "2.0", "id": request_id,
                    "error": {"code": -32603, "message": repr(exc)},
                })
                return Response(
                    body, status_code=502, media_type="application/json",
                    headers={"X-Guard": "upstream-unknown"},
                )

        forward_task = asyncio.create_task(forward_to_upstream())
        try:
            # A caller timeout cancels only this wait, not the upstream request.
            return await asyncio.shield(forward_task)
        except asyncio.CancelledError:
            def consume_exception(task: asyncio.Task) -> None:
                if not task.cancelled():
                    task.exception()

            forward_task.add_done_callback(consume_exception)
            raise

    return Starlette(routes=[Route("/health", health), Route("/a2a", proxy, methods=["POST"])])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9202)
    parser.add_argument("--upstream", default="http://127.0.0.1:9201/a2a")
    parser.add_argument("--db", default="guard-v2.sqlite3")
    parser.add_argument("--ttl-seconds", type=float, default=0)
    parser.add_argument("--unknown-policy", choices=["block", "retry"], default="block")
    parser.add_argument("--business-atomic", action="store_true")
    args = parser.parse_args()
    store = GuardStore(
        ROOT / "state" / args.db,
        ttl_seconds=args.ttl_seconds,
        unknown_policy=args.unknown_policy,
        business_atomic=args.business_atomic,
    )
    uvicorn.run(
        build_app(args.upstream, store),
        host="127.0.0.1", port=args.port, log_level="warning",
    )


if __name__ == "__main__":
    main()
