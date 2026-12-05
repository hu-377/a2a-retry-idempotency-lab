import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent
name = sys.argv[1] if len(sys.argv) > 1 else "matrix-main.jsonl"
rows = [
    json.loads(line)
    for line in (ROOT / "data" / name).read_text(encoding="utf-8").splitlines()
    if line.strip()
]
groups = defaultdict(list)
for row in rows:
    if "fatal" not in row:
        groups[row["case"]].append(row)

summary = {}
for case, items in groups.items():
    effect_counts = Counter(r["effect_count"] for r in items)
    errors = Counter()
    states = Counter()
    guards = Counter()
    timeouts = 0
    latencies = []
    task_counts = Counter()
    response_effect_changes = 0
    for r in items:
        task_ids = set()
        payload_effects = []
        for req in r["requests"]:
            if req.get("rpc_error"):
                errors[str(req["rpc_error"].get("code"))] += 1
            if req.get("transport_error"):
                timeouts += 1
            if req.get("state"):
                states[req["state"]] += 1
            if req.get("guard"):
                guards[req["guard"]] += 1
            if req.get("task_id"):
                task_ids.add(req["task_id"])
            if req.get("effect_id"):
                payload_effects.append(req["effect_id"])
            if req.get("latency_ms") is not None:
                latencies.append(req["latency_ms"])
        task_counts[len(task_ids)] += 1
        if len(payload_effects) >= 2 and len(set(payload_effects)) > 1:
            response_effect_changes += 1

    summary[case] = {
        "n": len(items),
        "effect_counts": dict(sorted(effect_counts.items())),
        "total_effects": sum(r["effect_count"] for r in items),
        "total_retry_effects": sum(r["retry_effect_count"] for r in items),
        "rpc_errors": dict(errors),
        "transport_errors": timeouts,
        "states": dict(states),
        "guards": dict(guards),
        "distinct_task_ids_per_trial": dict(sorted(task_counts.items())),
        "trials_with_multiple_response_effect_ids": response_effect_changes,
        "latency_p50_ms": round(statistics.median(latencies), 2) if latencies else None,
        "latency_p95_ms": round(
            sorted(latencies)[max(0, int(len(latencies) * 0.95) - 1)], 2
        ) if latencies else None,
        "latency_max_ms": round(max(latencies), 2) if latencies else None,
    }

out_name = "summary.json" if name == "matrix-main.jsonl" else f"summary-{name.removeprefix('matrix-').removesuffix('.jsonl')}.json"
(ROOT / "data" / out_name).write_text(
    json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
)
print(json.dumps(summary, ensure_ascii=False, indent=2))
print("saved", out_name)
