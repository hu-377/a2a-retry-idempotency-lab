import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"

checks = []


def check(name: str, condition: bool, detail=""):
    checks.append({"name": name, "pass": bool(condition), "detail": detail})


main = [json.loads(line) for line in (DATA / "matrix-main-exact.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
check("main 10 cases x 20", len(main) == 200 and Counter(row["case"] for row in main) == {
    name: 20 for name in {row["case"] for row in main}
}, f"rows={len(main)}")

for row in main:
    raw = row.get("raw_records", [])
    if row["case"] in ("new_task_same_mid", "timeout_then_retry_new_task"):
        first = raw[0]
        for later in raw[1:]:
            check(
                f"identical retry {row['run_id']}",
                later["message_id"] == first["message_id"] and later["command"] == first["command"],
            )
    if row["case"] == "same_task_same_mid":
        first = raw[0]
        for later in raw[1:]:
            check(
                f"same-task exact retry {row['run_id']}",
                later["message_id"] == first["message_id"] and later["command"] == first["command"],
            )
    if row["case"] == "terminal_same_task":
        first = raw[0]
        later = raw[1]
        check(
            f"terminal exact retry {row['run_id']}",
            later["message_id"] == first["message_id"] and later["command"] == first["command"],
        )

expected_main = {
    "new_task_same_mid": 2,
    "new_task_same_mid_changed_amount": 2,
    "same_task_same_mid": 3,
    "same_task_new_mid": 2,
    "context_only_new_mid": 2,
    "terminal_same_task": 1,
    "timeout_then_retry_new_task": 3,
    "concurrent_same_task_same_mid": 3,
    "concurrent_new_tasks_same_mid": 2,
}
for case, count in expected_main.items():
    rows = [row for row in main if row["case"] == case]
    check(f"effect count {case}", all(row["effect_count"] == count for row in rows), f"expected={count}")

guard = [json.loads(line) for line in (DATA / "matrix-guard-final.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
check("guard 10 cases x 20", len(guard) == 200, f"rows={len(guard)}")
expected_guard = {
    "new_task_same_mid": 1,
    "new_task_same_mid_changed_amount": 1,
    "same_task_same_mid": 1,
    "same_task_new_mid": 2,
    "context_only_new_mid": 2,
    "terminal_same_task": 1,
    "timeout_then_retry_new_task": 1,
    "business_key_new_mid": 1,
    "concurrent_same_task_same_mid": 2,
    "concurrent_new_tasks_same_mid": 1,
}
for case, count in expected_guard.items():
    rows = [row for row in guard if row["case"] == case]
    check(f"guard effect count {case}", all(row["effect_count"] == count for row in rows), f"expected={count}")

failure = [json.loads(line) for line in (DATA / "matrix-failure-exact.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
for case, before, after in [("before_effect_crash", 0, 1), ("after_effect_crash", 1, 2)]:
    rows = [row for row in failure if row["case"] == case]
    check(
        f"failure {case}",
        len(rows) == 5 and all(
            row["effect_count_before_restart"] == before and row["effect_count_after_retry"] == after
            for row in rows
        ),
    )

for fn, expected in [("matrix-business-concurrent.jsonl", 2), ("matrix-business-atomic.jsonl", 1)]:
    rows = [json.loads(line) for line in (DATA / fn).read_text(encoding="utf-8").splitlines() if line.strip()]
    check(fn, len(rows) == 10 and all(row["effect_count"] == expected for row in rows), f"rows={len(rows)}")

failed = [item for item in checks if not item["pass"]]
summary = {
    "checks": len(checks),
    "passed": len(checks) - len(failed),
    "failed": len(failed),
    "failures": failed[:20],
}
(DATA / "validation.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(summary, ensure_ascii=False, indent=2))
if failed:
    raise SystemExit(1)
