import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

from client import send

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
LOGS = ROOT / "logs"


async def rpc(method: str, params: dict[str, Any], endpoint: str) -> dict[str, Any]:
    request = {"jsonrpc": "2.0", "id": uuid.uuid4().hex, "method": method, "params": params}
    try:
        async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
            response = await client.post(
                endpoint, json=request,
                headers={"A2A-Version": "1.0", "X-Experiment-Id": "recovery"},
            )
            try:
                data = response.json()
            except json.JSONDecodeError:
                data = {"http_status": response.status_code, "raw": response.text}
            data["_http_status"] = response.status_code
            return data
    except httpx.HTTPError as exc:
        return {"transport_error": repr(exc), "method": method, "params": params}


def effects(run_id: str, port: int = 9201) -> list[dict[str, Any]]:
    # The port selects a separate append-only ledger for each recovery instance.
    path = LOGS / f"effects-{port}.jsonl"
    if not path.exists():
        return []
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [row for row in rows if row.get("run_id") == run_id]


async def get_task(task_id: str, endpoint: str, history_length: int | None = None) -> dict[str, Any]:
    params: dict[str, Any] = {"id": task_id}
    if history_length is not None:
        params["historyLength"] = history_length
    return await rpc("GetTask", params, endpoint)


async def list_tasks(context_id: str, endpoint: str, history_length: int | None = None) -> dict[str, Any]:
    params: dict[str, Any] = {"contextId": context_id, "pageSize": 100}
    if history_length is not None:
        params["historyLength"] = history_length
    return await rpc("ListTasks", params, endpoint)


async def lost_response_recovery(endpoint: str) -> dict[str, Any]:
    run_id = f"lost-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    context_id = f"ctx-{uuid.uuid4().hex}"
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
        "response_delay_ms": 1200,
    }
    first = await send(
        endpoint, mid, command, context_id=context_id,
        experiment_id=run_id, timeout=0.35,
    )
    await asyncio.sleep(1.4)
    listing = await list_tasks(context_id, endpoint)
    tasks = (listing.get("result") or {}).get("tasks", [])
    matches = []
    for task in tasks:
        history = task.get("history", [])
        if any(message.get("messageId") == mid for message in history):
            matches.append(task.get("id"))

    result = {
        "run_id": run_id,
        "message_id": mid,
        "client_context_id": context_id,
        "first_transport_error": first.get("transport_error"),
        "first_task_id": first.get("task_id") or (first.get("result") or {}).get("task_id"),
        "list_total_size": (listing.get("result") or {}).get("totalSize"),
        "list_task_ids": [task.get("id") for task in tasks],
        "history_matches": matches,
        "effects_after_list": len(effects(run_id)),
        "list_response": listing,
    }
    if matches:
        task_id = matches[0]
        task = await get_task(task_id, endpoint)
        result["recovered_task_id"] = task_id
        result["get_task_state"] = ((task.get("result") or {}).get("status") or {}).get("state")
        result["get_task"] = task
    return result


async def known_task_polling(endpoint: str) -> dict[str, Any]:
    run_id = f"poll-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
        "response_delay_ms": 800,
    }
    first = await send(endpoint, mid, command, experiment_id=run_id, timeout=0.3)
    # returnImmediately is tested separately below; here the ID was not seen.
    unknown_id = first.get("task_id") or (first.get("result") or {}).get("task_id")
    await asyncio.sleep(1.0)
    return {
        "run_id": run_id,
        "message_id": mid,
        "first_task_id": unknown_id,
        "effects": len(effects(run_id)),
        "note": "without taskId or contextId, GetTask and ListTasks cannot address this run",
    }


async def return_immediately_recovery(endpoint: str) -> dict[str, Any]:
    run_id = f"immediate-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
        "delay_ms": 800,
    }
    first = await send(
        endpoint, mid, command, experiment_id=run_id,
        timeout=10, return_immediately=True,
    )
    task_id = first.get("task_id") or (first.get("result") or {}).get("task_id")
    state_before = (first.get("result") or {}).get("state")
    await asyncio.sleep(1.1)
    task = await get_task(task_id, endpoint) if task_id else {}
    return {
        "run_id": run_id,
        "message_id": mid,
        "task_id": task_id,
        "initial_state": state_before,
        "final_state": ((task.get("result") or {}).get("status") or {}).get("state"),
        "effects": len(effects(run_id)),
        "get_task": task,
    }


async def crash_after_effect(endpoint: str, port: int) -> dict[str, Any]:
    run_id = f"crash-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
        "fault": "after_effect",
    }
    before_pids = {row["pid"] for row in effects(run_id, port)}
    first = await send(endpoint, mid, command, experiment_id=run_id, timeout=10)
    await asyncio.sleep(1.0)
    effect_rows = effects(run_id, port)
    task_id = None
    # The effect log carries the server-assigned task ID even when the RPC dies
    # before the client sees it. It is an observation aid, not a client lookup key.
    if effect_rows:
        task_id = effect_rows[0]["task_id"]
    get_before_restart = await get_task(task_id, endpoint) if task_id else {}
    return {
        "run_id": run_id,
        "message_id": mid,
        "observed_task_id": task_id,
        "first_response": first,
        "effects": effect_rows,
        "get_before_restart": get_before_restart,
        "before_pids": sorted(before_pids),
    }


async def restart_retry(
    endpoint: str,
    run_id: str,
    mid: str,
    command: dict[str, Any],
    old_task_id: str | None,
    ledger_port: int = 9201,
) -> dict[str, Any]:
    old_get = await get_task(old_task_id, endpoint) if old_task_id else {}
    retry = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    new_task_id = retry.get("task_id") or (retry.get("result") or {}).get("task_id")
    new_get = await get_task(new_task_id, endpoint) if new_task_id else {}
    return {
        "run_id": run_id,
        "message_id": mid,
        "old_task_id": old_task_id,
        "old_get_after_restart": old_get,
        "retry": retry,
        "new_task_id": new_task_id,
        "new_get": new_get,
        "effects": effects(run_id, ledger_port),
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["lost", "immediate", "crash", "retry"])
    parser.add_argument("--endpoint", default="http://127.0.0.1:9201/a2a")
    parser.add_argument("--ledger-port", type=int, default=9201)
    parser.add_argument("--run-id")
    parser.add_argument("--message-id")
    parser.add_argument("--task-id")
    parser.add_argument("--command-json")
    parser.add_argument("--before")
    parser.add_argument("--output")
    args = parser.parse_args()

    if args.mode == "lost":
        result = await lost_response_recovery(args.endpoint)
    elif args.mode == "immediate":
        result = await return_immediately_recovery(args.endpoint)
    elif args.mode == "crash":
        result = await crash_after_effect(args.endpoint, args.ledger_port)
    else:
        if args.before:
            before = json.loads((DATA / args.before).read_text(encoding="utf-8"))
            args.run_id = before["run_id"]
            args.message_id = before["message_id"]
            args.task_id = before["observed_task_id"]
            command = dict(before["effects"][0])
            command = {
                key: command[key] for key in (
                    "operation", "business_key", "amount",
                )
            }
            command["final_state"] = "input_required"
        else:
            command = json.loads(args.command_json)
        result = await restart_retry(
            args.endpoint, args.run_id, args.message_id, command,
            args.task_id, args.ledger_port,
        )

    print(json.dumps(result, ensure_ascii=False, indent=2))
    name = args.output or f"recovery-{args.mode}-{uuid.uuid4().hex[:8]}.json"
    (DATA / name).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print("saved", DATA / name)


if __name__ == "__main__":
    asyncio.run(main())
