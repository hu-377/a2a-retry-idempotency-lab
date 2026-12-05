import argparse
import asyncio
import json
import uuid
from pathlib import Path

from client import send

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


def effect_rows(run_id: str) -> list[dict]:
    path = ROOT / "logs" / "effects-9201.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [row for row in rows if row.get("run_id") == run_id]


async def run_once(index: int, endpoint: str) -> dict:
    run_id = f"bizconcurrent-{index:02d}-{uuid.uuid4().hex[:6]}"
    business_key = f"INV-{run_id}"
    results = await asyncio.gather(*[
        send(
            endpoint, uuid.uuid4().hex,
            {
                "operation": "reconcile", "business_key": business_key,
                "amount": 100, "final_state": "input_required",
                "business_guard": True, "delay_ms": 300,
            },
            experiment_id=run_id, timeout=20,
        )
        for _ in range(2)
    ])
    effects = effect_rows(run_id)
    return {
        "run_id": run_id,
        "business_key": business_key,
        "guards": [record.get("guard") for record in results],
        "task_ids": [(record.get("result") or {}).get("task_id") for record in results],
        "effect_ids": [row["effect_id"] for row in effects],
        "effect_count": len(effects),
        "responses": results,
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=10)
    parser.add_argument("--endpoint", default="http://127.0.0.1:9202/a2a")
    parser.add_argument("--output", default="matrix-business-concurrent.jsonl")
    args = parser.parse_args()
    output = DATA / args.output
    for index in range(1, args.n + 1):
        result = await run_once(index, args.endpoint)
        with output.open("a", encoding="utf-8") as f:
            f.write(json.dumps(result, ensure_ascii=False) + "\n")
        print(index, "effects", result["effect_count"], "guards", result["guards"])


if __name__ == "__main__":
    asyncio.run(main())
