import argparse
import asyncio
import json
import uuid
from pathlib import Path

from client import send
from failure_matrix import run_trial

ROOT = Path(__file__).resolve().parent


def print_response(label: str, record: dict) -> None:
    result = record.get("result") or {}
    payload = result.get("payload") or {}
    error = record.get("rpc_error") or record.get("error")
    print(
        f"{label}: http={record.get('http_status')} "
        f"guard={record.get('guard') or 'direct'} "
        f"rpc_error={error['code'] if error else 'none'}"
    )
    task_id = record.get("task_id") or result.get("task_id")
    if task_id:
        print(f"  taskId={task_id}")
    if payload.get("effect_id"):
        print(f"  effect={payload['effect_id']} amount={payload.get('amount')}")
    if record.get("transport_error"):
        print(f"  transport={record['transport_error']}")
    if error:
        print(f"  message={error.get('message')}")


async def conflict() -> None:
    for label, endpoint in [
        ("DIRECT", "http://127.0.0.1:9201/a2a"),
        ("GUARD ", "http://127.0.0.1:9202/a2a"),
    ]:
        run_id = f"terminal-{label.strip().lower()}-{uuid.uuid4().hex[:6]}"
        mid = uuid.uuid4().hex
        first_command = {
            "operation": "reconcile",
            "business_key": run_id,
            "amount": 100,
            "final_state": "input_required",
        }
        second_command = dict(first_command, amount=999)
        print(f"\n[{label}] POST {endpoint} run_id={run_id}")
        print(f"messageId={mid}")
        first = await send(endpoint, mid, first_command, experiment_id=run_id, timeout=20)
        print_response("amount=100 first ", first)
        second = await send(endpoint, mid, second_command, experiment_id=run_id, timeout=20)
        print_response("amount=999 retry ", second)

        effects_path = ROOT / "logs" / "effects-9201.jsonl"
        rows = [
            json.loads(line)
            for line in effects_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        own = [row for row in rows if row.get("run_id") == run_id]
        print(f"ledger count={len(own)}")
        for row in own:
            print(f"  effect={row['effect_id']} amount={row['amount']} pid={row['pid']}")
            print(f"    taskId={row['task_id']}")


async def crash() -> None:
    print("[CRASH] after_effect: start isolated SDK on port 9214")
    result = await run_trial("after_effect_crash", 1, 9214)
    old_error = (result.get("old_get_after_restart") or {}).get("error") or {}
    print(f"run_id={result['run_id']} messageId={result['message_id']}")
    print(f"first transport_error={result['first_transport_error']}")
    print(f"server exit_code={result['exit_code']} (82 means after effect)")
    print(f"ledger before restart={result['effect_count_before_restart']}")
    print(f"old taskId={result['old_task_id']}")
    print(f"GetTask after restart: code={old_error.get('code')} message={old_error.get('message')}")
    print(f"retry taskId={result['retry_task_id']}")
    retry_error = result.get("retry_rpc_error")
    print(f"retry rpc_error={retry_error['code'] if retry_error else 'none'}")
    print(f"ledger after identical retry={result['effect_count_after_retry']}")
    for effect_id, task_id, pid in zip(
        result["effect_ids"], result["task_ids"], result["pids"]
    ):
        print(f"  effect={effect_id} pid={pid}")
        print(f"    taskId={task_id}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["conflict", "crash"])
    args = parser.parse_args()
    if args.mode == "conflict":
        asyncio.run(conflict())
    else:
        asyncio.run(crash())


if __name__ == "__main__":
    main()
