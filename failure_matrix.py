import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx

from client import send
from recovery_lab import get_task

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
LOGS = ROOT / "logs"


def read_effects(run_id: str, port: int) -> list[dict]:
    path = LOGS / f"effects-{port}.jsonl"
    if not path.exists():
        return []
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [row for row in rows if row.get("run_id") == run_id]


async def wait_health(port: int, process: subprocess.Popen) -> None:
    async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
        for _ in range(60):
            if process.poll() is not None:
                raise RuntimeError(f"server exited early: {process.returncode}")
            try:
                response = await client.get(f"http://127.0.0.1:{port}/health")
                if response.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.2)
    raise RuntimeError("server did not become healthy")


async def start_server(port: int, log_file, disable_faults: bool = False) -> subprocess.Popen:
    env = dict(os.environ)
    if disable_faults:
        env["A2A_DISABLE_FAULTS"] = "1"
    process = subprocess.Popen(
        [sys.executable, "server.py", "--port", str(port), "--task-mode"],
        cwd=ROOT,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        env=env,
    )
    await wait_health(port, process)
    return process


def stop_server(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


async def run_trial(case: str, index: int, port: int) -> dict:
    endpoint = f"http://127.0.0.1:{port}/a2a"
    run_id = f"{case}-{index:02d}-{uuid.uuid4().hex[:6]}"
    mid = uuid.uuid4().hex
    fault = "before_effect" if case == "before_effect_crash" else "after_effect"
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required", "fault": fault,
    }
    log_path = LOGS / f"failure-server-{port}.log"
    with log_path.open("a", encoding="utf-8") as log_file:
        process = await start_server(port, log_file)
        first = await send(endpoint, mid, command, experiment_id=run_id, timeout=10)
        for _ in range(50):
            if process.poll() is not None:
                break
            await asyncio.sleep(0.1)
        exit_code = process.poll()
        if exit_code is None:
            stop_server(process)
            raise RuntimeError("fault injection did not terminate server")
        effects_before = read_effects(run_id, port)
        old_task_id = effects_before[0]["task_id"] if effects_before else None
        old_get_before = await get_task(old_task_id, endpoint) if old_task_id else None

        process = await start_server(port, log_file, disable_faults=True)
        old_get_after = await get_task(old_task_id, endpoint) if old_task_id else None
        retry = await send(endpoint, mid, command, experiment_id=run_id, timeout=15)
        retry_task_id = retry.get("task_id") or (retry.get("result") or {}).get("task_id")
        new_get = await get_task(retry_task_id, endpoint) if retry_task_id else None
        stop_server(process)

    effects_after = read_effects(run_id, port)
    return {
        "case": case,
        "index": index,
        "run_id": run_id,
        "message_id": mid,
        "exit_code": exit_code,
        "first_transport_error": first.get("transport_error"),
        "effect_count_before_restart": len(effects_before),
        "old_task_id": old_task_id,
        "old_get_before_restart": old_get_before,
        "old_get_after_restart": old_get_after,
        "retry_task_id": retry_task_id,
        "retry_guard": retry.get("guard"),
        "retry_rpc_error": retry.get("rpc_error"),
        "new_get_state": ((new_get.get("result") or {}).get("status") or {}).get("state") if new_get else None,
        "effect_count_after_retry": len(effects_after),
        "effect_ids": [row["effect_id"] for row in effects_after],
        "pids": [row["pid"] for row in effects_after],
        "task_ids": [row["task_id"] for row in effects_after],
    }


async def main_async(args) -> None:
    output = DATA / args.output
    for case in ("before_effect_crash", "after_effect_crash"):
        for index in range(1, args.n + 1):
            result = await run_trial(case, index, args.port)
            with output.open("a", encoding="utf-8") as f:
                f.write(json.dumps(result, ensure_ascii=False) + "\n")
            print(case, index, "exit", result["exit_code"], "before", result["effect_count_before_restart"], "after", result["effect_count_after_retry"], "old", (result["old_get_after_restart"] or {}).get("error", {}).get("code"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=5)
    parser.add_argument("--port", type=int, default=9210)
    parser.add_argument("--output", default="matrix-failure.jsonl")
    args = parser.parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
