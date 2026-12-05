import argparse
import asyncio
import json
import time
import uuid
from pathlib import Path
from typing import Any

from client import send

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
LOGS = ROOT / "logs"


def command(run_id: str, amount: int = 100, **extra) -> dict[str, Any]:
    return {
        "operation": "reconcile",
        "business_key": run_id,
        "amount": amount,
        "final_state": "input_required",
        **extra,
    }


def ids(record: dict[str, Any]) -> tuple[str | None, str | None]:
    result = record.get("result", {})
    return (
        record.get("task_id") or result.get("task_id"),
        record.get("context_id") or result.get("context_id"),
    )


def outcome(record: dict[str, Any]) -> dict[str, Any]:
    result = record.get("result", {})
    payload = result.get("payload") or {}
    return {
        "http_status": record.get("http_status"),
        "guard": record.get("guard"),
        "rpc_error": record.get("error"),
        "transport_error": record.get("transport_error"),
        "task_id": ids(record)[0],
        "context_id": ids(record)[1],
        "state": result.get("state"),
        "history_len": result.get("history_len"),
        "effect_id": payload.get("effect_id"),
        "amount": payload.get("amount"),
        "latency_ms": record.get("latency_ms"),
    }


async def seed(endpoint: str, run_id: str) -> tuple[dict[str, Any], str, str]:
    rec = await send(endpoint, uuid.uuid4().hex, command(run_id, amount=1), experiment_id=run_id, timeout=15)
    task_id, context_id = ids(rec)
    if not task_id:
        raise RuntimeError(f"seed failed: {outcome(rec)}")
    return rec, task_id, context_id


def read_effects(port: int) -> list[dict[str, Any]]:
    path = LOGS / f"effects-{port}.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


async def run_trial(case: str, endpoint: str, port: int, index: int) -> dict[str, Any]:
    run_id = f"{case}-{index:03d}-{uuid.uuid4().hex[:6]}"
    before = len(read_effects(port))
    records: list[dict[str, Any]] = []
    task_id = context_id = None
    message_id = uuid.uuid4().hex

    if case == "new_task_same_mid":
        first_command = command(run_id)
        r1 = await send(endpoint, message_id, first_command, experiment_id=run_id, timeout=15)
        r2 = await send(endpoint, message_id, first_command, experiment_id=run_id, timeout=15)
        records = [r1, r2]
    elif case == "new_task_same_mid_changed_amount":
        r1 = await send(endpoint, message_id, command(run_id, amount=100), experiment_id=run_id, timeout=15)
        r2 = await send(endpoint, message_id, command(run_id, amount=999), experiment_id=run_id, timeout=15)
        records = [r1, r2]
    elif case in ("same_task_same_mid", "same_task_new_mid", "context_only_new_mid", "terminal_same_task"):
        if case == "terminal_same_task":
            seed_command = command(run_id, amount=1, final_state="completed")
            r0 = await send(endpoint, uuid.uuid4().hex, seed_command, experiment_id=run_id, timeout=15)
        else:
            r0, task_id, context_id = await seed(endpoint, run_id)
        records.append(r0)
        if not task_id:
            task_id, context_id = ids(r0)
        followup = command(run_id, amount=1)
        if case == "same_task_same_mid":
            mid = r0.get("message_id")
            # Repeat the seed request verbatim, including its original command.
            retry_command = r0.get("command") or command(run_id, amount=1)
            r1 = await send(endpoint, mid, retry_command, task_id, context_id, run_id, timeout=15)
            r2 = await send(endpoint, mid, retry_command, task_id, context_id, run_id, timeout=15)
            records.extend([r1, r2])
        elif case == "same_task_new_mid":
            r1 = await send(endpoint, uuid.uuid4().hex, followup, task_id, context_id, run_id, timeout=15)
            records.append(r1)
        elif case == "context_only_new_mid":
            r1 = await send(endpoint, uuid.uuid4().hex, followup, None, context_id, run_id, timeout=15)
            records.append(r1)
        else:
            retry_command = r0.get("command") or followup
            r1 = await send(endpoint, r0.get("message_id"), retry_command, task_id, context_id, run_id, timeout=15)
            records.append(r1)
    elif case == "concurrent_same_task_same_mid":
        r0, task_id, context_id = await seed(endpoint, run_id)
        records.append(r0)
        mid = uuid.uuid4().hex
        results = await asyncio.gather(*[
            send(endpoint, mid, command(run_id, delay_ms=250), task_id, context_id, run_id, timeout=20)
            for _ in range(2)
        ])
        records.extend(results)
    elif case == "timeout_then_retry_new_task":
        mid = uuid.uuid4().hex
        first_command = command(run_id, response_delay_ms=1500)
        r1 = await send(
            endpoint, mid, first_command,
            experiment_id=run_id, timeout=0.4,
        )
        records.append(r1)
        # Retry before the delayed response is published to exercise the
        # in-flight follower path, then issue a third identical retry.
        r2 = await send(endpoint, mid, first_command, experiment_id=run_id, timeout=15)
        await asyncio.sleep(1.4)
        r3 = await send(endpoint, mid, first_command, experiment_id=run_id, timeout=15)
        records.extend([r2, r3])
    elif case == "business_key_new_mid":
        first = dict(command(run_id), business_guard=True)
        second = dict(command(run_id), business_guard=True)
        r1 = await send(endpoint, uuid.uuid4().hex, first, experiment_id=run_id, timeout=15)
        r2 = await send(endpoint, uuid.uuid4().hex, second, experiment_id=run_id, timeout=15)
        records = [r1, r2]
    elif case == "concurrent_new_tasks_same_mid":
        mid = uuid.uuid4().hex
        results = await asyncio.gather(*[
            send(endpoint, mid, command(run_id, delay_ms=250), None, None, run_id, timeout=20)
            for _ in range(2)
        ])
        records.extend(results)
    else:
        raise ValueError(case)

    effects = [e for e in read_effects(port)[before:] if e.get("run_id") == run_id]
    return {
        "run_id": run_id,
        "case": case,
        "index": index,
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "requests": [outcome(r) for r in records],
        "raw_records": records,
        "effect_count": len(effects),
        "retry_effect_count": max(0, len(effects) - 1),
        "effect_ids": [e["effect_id"] for e in effects],
        "effects": effects,
        "execute_count": len({e["effect_id"] for e in effects}),
    }


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="http://127.0.0.1:9201/a2a")
    parser.add_argument("--port", type=int, default=9201)
    parser.add_argument("--n", type=int, default=10)
    parser.add_argument("--cases", nargs="+", default=[
        "new_task_same_mid",
        "new_task_same_mid_changed_amount",
        "same_task_same_mid",
        "same_task_new_mid",
        "context_only_new_mid",
        "terminal_same_task",
        "timeout_then_retry_new_task",
        "business_key_new_mid",
        "concurrent_same_task_same_mid",
        "concurrent_new_tasks_same_mid",
    ])
    parser.add_argument("--output", default="matrix.jsonl")
    args = parser.parse_args()

    output = DATA / args.output
    for case in args.cases:
        for index in range(1, args.n + 1):
            try:
                result = await run_trial(case, args.endpoint, args.port, index)
            except Exception as exc:
                result = {"case": case, "index": index, "fatal": repr(exc)}
            with output.open("a", encoding="utf-8") as f:
                f.write(json.dumps(result, ensure_ascii=False) + "\n")
            if "fatal" in result:
                print(case, index, "FATAL", result["fatal"])
            else:
                states = [r.get("state") or ("ERROR:" + str((r.get("rpc_error") or {}).get("code"))) for r in result["requests"]]
                print(case, index, "effects", result["effect_count"], "states", states)
    print("saved", output)


if __name__ == "__main__":
    asyncio.run(main())
