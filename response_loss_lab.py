import argparse
import asyncio
import json
import uuid
from pathlib import Path

from client import send
from recovery_lab import get_task, list_tasks

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


async def run_once(index: int, port: int) -> dict:
    endpoint = f"http://127.0.0.1:{port}/a2a"
    run_id = f"responseloss-{index:02d}-{uuid.uuid4().hex[:6]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
        "fault": "response_lost",
    }
    first = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
    # The middleware consumes and suppresses the response after task persistence.
    retry_command = dict(command)
    retry_command.pop("fault")
    second = await send(endpoint, mid, retry_command, experiment_id=run_id, timeout=15)

    events_path = ROOT / "logs" / f"events-{port}.jsonl"
    events = [json.loads(line) for line in events_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    own = [event for event in events if event.get("data", {}).get("run_id") == run_id]
    effects_path = ROOT / "logs" / f"effects-{port}.jsonl"
    effects = [json.loads(line) for line in effects_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    own_effects = [effect for effect in effects if effect.get("run_id") == run_id]
    task_ids = sorted({effect["task_id"] for effect in own_effects})
    old_task = await get_task(task_ids[0], endpoint) if task_ids else {}
    listing = await list_tasks("", endpoint)
    return {
        "run_id": run_id,
        "message_id": mid,
        "first_transport_error": first.get("transport_error"),
        "first_http": first.get("http_status"),
        "first_task_id": first.get("task_id") or (first.get("result") or {}).get("task_id"),
        "suppressed_events": sum(event["kind"] == "response_suppressed" for event in own),
        "task_ids_from_ledger": task_ids,
        "old_task_get": old_task,
        "retry_task_id": second.get("task_id") or (second.get("result") or {}).get("task_id"),
        "retry_guard": second.get("guard"),
        "effect_count": len(own_effects),
        "effect_ids": [effect["effect_id"] for effect in own_effects],
        "listing_total_without_context": (listing.get("result") or {}).get("totalSize"),
    }


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--port", type=int, default=9213)
    parser.add_argument("--output", default="matrix-response-loss.jsonl")
    args = parser.parse_args()
    output = DATA / args.output
    for index in range(1, args.n + 1):
        result = await run_once(index, args.port)
        with output.open("a", encoding="utf-8") as f:
            f.write(json.dumps(result, ensure_ascii=False) + "\n")
        print(index, "suppressed", result["suppressed_events"], "tasks", len(result["task_ids_from_ledger"]), "effects", result["effect_count"], "old", (result["old_task_get"].get("error") or {}).get("code"))


if __name__ == "__main__":
    asyncio.run(main())
