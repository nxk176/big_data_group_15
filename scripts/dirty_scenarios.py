"""Run the named dirty-data scenarios through the production cleaning and visit code.

    PYTHONPATH=src python scripts/dirty_scenarios.py            # table of all scenarios, exit 1 on a mismatch
    PYTHONPATH=src python scripts/dirty_scenarios.py signal_gap # one scenario, row by row
"""
from __future__ import annotations

import sys

from harbortrace import scenarios


def show(scenario_id: str) -> None:
    result = scenarios.evaluate(scenario_id)
    print(f"{result['title']}\n  problem : {result['problem']}\n  decision: {result['decision']}\n  why     : {result['why']}")
    print("  rows:")
    for row in result["rows"]:
        extra = f" ({row['reason']})" if row.get("reason") else ""
        flags = f" flags={row['flags']}" if row.get("flags") else ""
        knots = f" implied {row['implied_knots']} kn" if row.get("implied_knots") else ""
        when = row["time"] or "-"
        print(f"    {row['row']:>2} {when:<22} ({row['longitude']:.4f}, {row['latitude']:.4f}) -> {row['fate']}{extra}{flags}{knots}")
    print("  visits:")
    if not result["visits"]:
        print("    none")
    for visit in result["visits"]:
        print(f"    {visit['status']:<10} {visit['first_inside']} .. {visit['last_inside']}  "
              f"{visit['observation_count']} obs  flags={list(visit['quality_flags'])}")
    print("  expected outcome:", "met" if result["expected_met"] else f"NOT met {result['problems']}")


def main() -> int:
    if len(sys.argv) > 1:
        show(sys.argv[1])
        return 0
    failed = 0
    print(f"{'scenario':<24} {'rows':>4} {'kept':>4} {'quar.':>5} {'dup.':>4} {'out':>3}  {'visits':<27} result")
    for item in scenarios.catalogue():
        result = scenarios.evaluate(item["id"])
        a = result["accounting"]
        visits = ", ".join(v["status"] for v in result["visits"]) or "none"
        ok = result["expected_met"]
        failed += not ok
        print(f"{item['id']:<24} {a['source_rows']:>4} {a['canonical']:>4} {a['invalid'] + a['conflict_rows']:>5} "
              f"{a['duplicate_rows']:>4} {a['outside_region']:>3}  {visits:<27} {'PASS' if ok else 'FAIL'}")
    total = len(scenarios.SCENARIOS)
    print(f"\n{total - failed}/{total} scenarios meet their expected outcome; every row is accounted for.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
