import argparse
import asyncio
import json
import uuid
from pathlib import Path

from client import send
from recovery_lab import list_tasks, get_task

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


async def ttl_probe(endpoint: str, wait_seconds: float) -> dict:
    run_id = f"ttl-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
    }
    first = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    immediate = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    await asyncio.sleep(wait_seconds)
    expired = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    effects_path = ROOT / "logs" / "effects-9201.jsonl"
    rows = [json.loads(line) for line in effects_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    effects = [row for row in rows if row.get("run_id") == run_id]
    return {
        "run_id": run_id,
        "message_id": mid,
        "wait_seconds": wait_seconds,
        "first_guard": first.get("guard"),
        "immediate_guard": immediate.get("guard"),
        "expired_guard": expired.get("guard"),
        "first_task_id": (first.get("result") or {}).get("task_id"),
        "expired_task_id": (expired.get("result") or {}).get("task_id"),
        "effect_ids": [row["effect_id"] for row in effects],
        "effect_count": len(effects),
        "immediate": immediate,
        "expired": expired,
    }


async def history_recovery(endpoint: str) -> dict:
    run_id = f"history-{uuid.uuid4().hex[:8]}"
    context_id = f"ctx-{uuid.uuid4().hex}"
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
    }
    first = await send(
        endpoint, uuid.uuid4().hex, command,
        context_id=context_id, experiment_id=run_id, timeout=15,
    )
    task_id = (first.get("result") or {}).get("task_id")
    second_command = dict(command, amount=101)
    second = await send(
        endpoint, uuid.uuid4().hex, second_command,
        task_id, context_id, run_id, timeout=15,
    )
    full = await list_tasks(context_id, endpoint)
    zero = await list_tasks(context_id, endpoint, history_length=0)
    one = await list_tasks(context_id, endpoint, history_length=1)
    return {
        "run_id": run_id,
        "context_id": context_id,
        "task_id": task_id,
        "full_history_ids": [
            message.get("messageId")
            for task in (full.get("result") or {}).get("tasks", [])
            for message in task.get("history", [])
        ],
        "zero_history_lengths": [
            len(task.get("history", []))
            for task in (zero.get("result") or {}).get("tasks", [])
        ],
        "one_history_lengths": [
            len(task.get("history", []))
            for task in (one.get("result") or {}).get("tasks", [])
        ],
        "note": "historyLength=0 removes the client-side messageId matching evidence",
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["ttl", "history"])
    parser.add_argument("--endpoint", default="http://127.0.0.1:9206/a2a")
    parser.add_argument("--wait", type=float, default=2.5)
    parser.add_argument("--output")
    args = parser.parse_args()
    if args.mode == "ttl":
        result = await ttl_probe(args.endpoint, args.wait)
        name = args.output or "recovery-ttl.json"
    else:
        result = await history_recovery("http://127.0.0.1:9201/a2a")
        name = args.output or "recovery-history.json"
    (DATA / name).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in result.items() if key not in ("immediate", "expired")}, ensure_ascii=False, indent=2))
    print("saved", DATA / name)


if __name__ == "__main__":
    asyncio.run(main())
