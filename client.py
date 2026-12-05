import argparse
import asyncio
import json
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parent


def extract(result: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "message" in result:
        message = result["message"]
        text = "\n".join(p.get("text", "") for p in message.get("parts", []) if "text" in p)
        out["response_text"] = text
        try:
            out["payload"] = json.loads(text)
        except json.JSONDecodeError:
            out["payload"] = None
    if "task" in result:
        task = result["task"]
        out["task_id"] = task.get("id")
        out["context_id"] = task.get("contextId")
        out["state"] = task.get("status", {}).get("state")
        out["history_len"] = len(task.get("history", []))
        out["artifacts"] = len(task.get("artifacts", []))
        history = task.get("history", [])
        if history:
            out["history_message_ids"] = [m.get("messageId") for m in history]
        status_message = task.get("status", {}).get("message")
        if status_message and not out.get("response_text"):
            text = "\n".join(p.get("text", "") for p in status_message.get("parts", []) if "text" in p)
            out["response_text"] = text
            try:
                out["payload"] = json.loads(text)
            except json.JSONDecodeError:
                out["payload"] = None
    return out


async def send(
    endpoint: str,
    message_id: str,
    command: dict[str, Any],
    task_id: str | None = None,
    context_id: str | None = None,
    experiment_id: str = "mvp",
    timeout: float = 10,
    method: str = "SendMessage",
    return_immediately: bool = False,
) -> dict[str, Any]:
    message: dict[str, Any] = {
        "messageId": message_id,
        "role": "ROLE_USER",
        "parts": [{"text": json.dumps(command, ensure_ascii=False)}],
    }
    if task_id:
        message["taskId"] = task_id
    if context_id:
        message["contextId"] = context_id
    request = {
        "jsonrpc": "2.0",
        "id": uuid.uuid4().hex,
        "method": method,
        "params": {"message": message},
    }
    if return_immediately:
        request["params"]["configuration"] = {"returnImmediately": True}
    started = time.perf_counter()
    record: dict[str, Any] = {
        "started": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()),
        "message_id": message_id,
        "request_task_id": task_id,
        "request_context_id": context_id,
        "command": command,
        "experiment_id": experiment_id,
        "request_id": request["id"],
    }
    try:
        async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
            response = await client.post(
                endpoint,
                json=request,
                headers={"A2A-Version": "1.0", "X-Experiment-Id": experiment_id},
            )
        record["http_status"] = response.status_code
        record["guard"] = response.headers.get("x-guard")
        record["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
        record["raw"] = response.text
        data = response.json()
        record["rpc_id"] = data.get("id")
        if "error" in data:
            record["error"] = data["error"]
        if "result" in data:
            record["result"] = extract(data["result"])
            result = data["result"]
            if result.get("message"):
                record["task_id"] = result["message"].get("taskId")
                record["context_id"] = result["message"].get("contextId")
    except Exception as exc:
        record["transport_error"] = repr(exc)
        record["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
    return record


def print_record(label: str, record: dict[str, Any]) -> None:
    summary = {
        "label": label,
        "http": record.get("http_status"),
        "error": record.get("error"),
        "transport": record.get("transport_error"),
        "task": record.get("task_id") or record.get("result", {}).get("task_id"),
        "ctx": record.get("context_id") or record.get("result", {}).get("context_id"),
        "state": record.get("result", {}).get("state"),
        "history": record.get("result", {}).get("history_len"),
        "payload": record.get("result", {}).get("payload"),
        "latency_ms": record.get("latency_ms"),
    }
    print(json.dumps(summary, ensure_ascii=False))


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="http://127.0.0.1:9201/a2a")
    parser.add_argument("--mode", choices=["single", "same", "different", "concurrent"], default="single")
    parser.add_argument("--task-id")
    parser.add_argument("--context-id")
    parser.add_argument("--reuse-task", action="store_true")
    parser.add_argument("--input-required", action="store_true")
    args = parser.parse_args()

    mid = uuid.uuid4().hex
    command = {"operation": "reconcile", "business_key": "INV-MVP-1", "amount": 100}
    if args.input_required:
        command["final_state"] = "input_required"
    if args.mode == "single":
        records = [await send(args.endpoint, mid, command, args.task_id, args.context_id)]
    elif args.mode in ("same", "different"):
        r1 = await send(args.endpoint, mid, command, args.task_id, args.context_id)
        task_id = None
        context_id = None
        if args.reuse_task:
            task_id = r1.get("task_id") or r1.get("result", {}).get("task_id")
            context_id = r1.get("context_id") or r1.get("result", {}).get("context_id")
        changed = dict(command, amount=999) if args.mode == "different" else command
        r2 = await send(args.endpoint, mid, changed, task_id, context_id)
        records = [r1, r2]
    elif args.mode == "concurrent":
        seed_command = dict(command, amount=1, delay_ms=5000)
        seed_record = await send(
            args.endpoint, uuid.uuid4().hex, seed_command,
            experiment_id="mvp-seed", return_immediately=True,
        )
        task_id = seed_record.get("task_id") or seed_record.get("result", {}).get("task_id")
        context_id = seed_record.get("context_id") or seed_record.get("result", {}).get("context_id")
        if not task_id:
            raise RuntimeError(f"seed failed: {seed_record}")
        await asyncio.sleep(0.3)
        records = await asyncio.gather(*[
            send(
                args.endpoint, mid,
                dict(command, request_index=i, delay_ms=1000),
                task_id, context_id, experiment_id="mvp-concurrent",
            )
            for i in range(2)
        ])
        records.insert(0, seed_record)
    else:
        raise ValueError(args.mode)

    for i, record in enumerate(records, 1):
        print_record(f"{args.mode}-{i}", record)
    out = ROOT / "data" / f"mvp-{args.mode}-{uuid.uuid4().hex[:8]}.json"
    out.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")
    print("saved", out)


if __name__ == "__main__":
    asyncio.run(main())
