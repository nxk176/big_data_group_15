"""What happens to the visits if a rule's number changes? One rule at a time, on real data.

Rebuilds the visits of the chosen ports with the production state machine (visits.VesselTracker)
for each value of confirm_minutes, exit_minutes and max_gap_minutes, the other two at their
defaults. With the defaults the result must equal a Spark batch artifact of the same input and
ports (--reference), which shows this script uses the pipeline's logic and nothing else.

    PYTHONPATH=src python scripts/rule_sensitivity.py --canonical <day dir> [<day dir> ...] \
        --ports 4110 4120 --reference <batch artifact> --output <file.json>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import time
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow.compute as pc
import pyarrow.dataset as ds

from harbortrace.contracts import Observation
from harbortrace.visits import Rules, VesselTracker

COLUMNS = ["mmsi", "event_time", "longitude", "latitude", "source_file", "source_row", "source_record_id",
           "logical_id", "replay_id", "sog", "quality_flags", "assignment", "assignment_flags"]
GRID = {"confirm_minutes": [5, 10, 15, 20, 30], "exit_minutes": [5, 10, 20, 30], "max_gap_minutes": [15, 30, 60, 120]}


def observation(row) -> Observation:
    return Observation(
        mmsi=row.mmsi, event_time=datetime.fromisoformat(row.event_time.replace("Z", "+00:00")),
        longitude=row.longitude, latitude=row.latitude, source_file=row.source_file,
        source_row=int(row.source_row), source_record_id=row.source_record_id, logical_id=row.logical_id,
        replay_id=row.replay_id, sog=None if pd.isna(row.sog) else row.sog,
        quality_flags=tuple(row.quality_flags if row.quality_flags is not None else ()),
        assignment=row.assignment, assignment_flags=tuple(row.assignment_flags if row.assignment_flags is not None else ()))


def load(paths: list[Path], ports: list[str]) -> list[list[Observation]]:
    dataset = ds.dataset([ds.dataset(str(p), format="parquet", exclude_invalid_files=True) for p in paths])
    touched = pc.unique(dataset.to_table(columns=["mmsi"], filter=ds.field("assignment").isin(ports))["mmsi"])
    table = dataset.to_table(columns=COLUMNS, filter=ds.field("mmsi").isin(touched)).to_pandas()
    table["ts"] = pd.to_datetime(table["event_time"], utc=True, format="ISO8601")
    table = table.sort_values(["mmsi", "ts", "logical_id", "source_record_id"], kind="stable")
    return [[observation(r) for r in group.itertuples(index=False)] for _, group in table.groupby("mmsi", sort=True)]


def rebuild(tracks, ports, rules: Rules) -> list[dict]:
    visits = []
    for track in tracks:
        tracker = VesselTracker(track[0].mmsi, rules, ports=ports)
        for obs in track:
            visits.extend(tracker.feed(obs))
        visits.extend(tracker.close())
    return [v.as_json() for v in visits]


def summary(visits: list[dict]) -> dict:
    reconciled = [v for v in visits if v["status"] == "reconciled"]
    spans = sorted(v["observed_span_seconds"] / 60 for v in reconciled)
    flag = lambda name: sum(name in v["quality_flags"] for v in visits)
    return {
        "visits": len(visits), "reconciled": len(reconciled), "candidates": len(visits) - len(reconciled),
        "median_reconciled_minutes": round(statistics.median(spans), 1) if spans else None,
        "short_excursion_or_boundary_jitter": flag("short_excursion_or_boundary_jitter"),
        "long_gap_unknown_continuity": flag("long_gap_unknown_continuity"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--canonical", type=Path, nargs="+", required=True)
    parser.add_argument("--ports", nargs="+", required=True)
    parser.add_argument("--reference", type=Path, help="Batch artifact of the same input; must match the defaults")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    started = time.time()
    tracks = load(args.canonical, args.ports)
    base = Rules()
    default = rebuild(tracks, args.ports, base)
    check = None
    if args.reference:
        ids = lambda rows: sorted(v["visit_id"] for v in rows)
        reference = [json.loads(line) for line in (args.reference / "visits.jsonl").read_text().splitlines() if line]
        reference = [v for v in reference if v["port_id"] in set(args.ports)]
        check = {"reference_visits_for_these_ports": len(reference), "same_visit_ids_as_reference": ids(reference) == ids(default),
                 "same_statuses_as_reference": sorted((v["visit_id"], v["status"]) for v in reference)
                 == sorted((v["visit_id"], v["status"]) for v in default)}
        if not check["same_visit_ids_as_reference"]:
            raise SystemExit(f"defaults do not reproduce the reference: {check}")
    results = {"default": summary(default)}
    for rule, values in GRID.items():
        results[rule] = {str(value): (results["default"] if value == getattr(base, rule)
                                      else summary(rebuild(tracks, args.ports, replace(base, **{rule: value}))))
                         for value in values}
    output = {
        "input": [p.parent.name if p.name.startswith("day=") else p.name for p in args.canonical],
        "ports": args.ports, "vessels": len(tracks), "observations": sum(map(len, tracks)),
        "defaults": {rule: getattr(base, rule) for rule in GRID},
        "check_against_spark": check, "results": results,
        "visits_sha256_default": hashlib.sha256("".join(sorted(v["visit_id"] for v in default)).encode()).hexdigest(),
        "seconds": round(time.time() - started, 1),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(output, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: output[k] for k in ("vessels", "observations", "check_against_spark", "seconds")}, indent=2))
    for rule in GRID:
        print(rule)
        for value, row in output["results"][rule].items():
            print(f"  {value:>4}: {row}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
