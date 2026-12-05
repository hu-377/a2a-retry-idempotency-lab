import argparse
import asyncio
import json
import uuid
from pathlib import Path

from client import send
from recovery_lab import effects, get_task

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


async def create(endpoint: str) -> dict:
    run_id = f"persist-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
    }
    first = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    task_id = first.get("task_id") or (first.get("result") or {}).get("task_id")
    return {
        "run_id": run_id,
        "message_id": mid,
        "command": command,
        "task_id": task_id,
        "context_id": first.get("context_id") or (first.get("result") or {}).get("context_id"),
        "first": first,
    }


async def replay(endpoint: str, state: dict) -> dict:
    before = await get_task(state["task_id"], endpoint)
    second = await send(
        endpoint, state["message_id"], state["command"],
        state["task_id"], state["context_id"], state["run_id"], timeout=15,
    )
    after = await get_task(state["task_id"], endpoint)
    return {
        **{key: state[key] for key in ("run_id", "message_id", "task_id", "context_id")},
        "get_before": before,
        "replay": second,
        "get_after": after,
        "effects": effects(state["run_id"], 9204),
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["create", "replay"])
    parser.add_argument("--endpoint", default="http://127.0.0.1:9205/a2a")
    parser.add_argument("--state", default="persistence-state.json")
    parser.add_argument("--output")
    args = parser.parse_args()
    path = DATA / args.state
    if args.mode == "create":
        result = await create(args.endpoint)
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        state = json.loads(path.read_text(encoding="utf-8"))
        result = await replay(args.endpoint, state)
        name = args.output or "persistence-replay.json"
        (DATA / name).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
