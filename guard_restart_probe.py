import asyncio
import json
import uuid
from pathlib import Path

from client import send

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


async def main():
    run_id = f"guardrestart-{uuid.uuid4().hex[:8]}"
    mid = uuid.uuid4().hex
    command = {
        "operation": "reconcile", "business_key": run_id,
        "amount": 100, "final_state": "input_required",
    }
    first = await send(
        "http://127.0.0.1:9212/a2a", mid, command,
        experiment_id=run_id, timeout=15,
    )
    state = {"run_id": run_id, "message_id": mid, "command": command, "first": first}
    (DATA / "guard-restart-state.json").write_text(
        json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps({
        "run_id": run_id,
        "guard": first.get("guard"),
        "task_id": first.get("task_id") or (first.get("result") or {}).get("task_id"),
        "effect_id": (first.get("result") or {}).get("effect_id"),
    }, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
