"""Does a position spike change a visit? Remove each spike inside a port and rebuild that vessel's visits.

A spike is an observation whose incoming and outgoing implied speeds both exceed 50 knots (the same
definition as scripts/audit_dirty_data.py). For every spike inside a port polygon, this rebuilds the
vessel's visits with the production state machine (visits.VesselTracker, default rules) twice, with
and without the spike, and compares the visit of that port that contains the spike.

    PYTHONPATH=src python scripts/spike_ablation.py --canonical <day dir> --output <file.json>
"""
from __future__ import annotations

import argparse
import collections
import json
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from harbortrace.contracts import Observation
from harbortrace.visits import Rules, VesselTracker

COLUMNS = ["mmsi", "event_time", "longitude", "latitude", "source_file", "source_row", "source_record_id",
           "logical_id", "replay_id", "sog", "quality_flags", "assignment", "assignment_flags"]


def spikes(table: pd.DataFrame) -> pd.Series:
    same = table["mmsi"].eq(table["mmsi"].shift())
    lat1, lat2 = np.radians(table["latitude"].shift()), np.radians(table["latitude"])
    dlon = np.radians(table["longitude"] - table["longitude"].shift())
    hav = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    km = 6371.0088 * 2 * np.arcsin(np.sqrt(np.clip(hav, 0, 1)))
    seconds = (table["ts"] - table["ts"].shift()).dt.total_seconds()
    knots = (km / 1.852 / (seconds / 3600)).where(same & (seconds > 0))
    following = knots.shift(-1).where(table["mmsi"].eq(table["mmsi"].shift(-1)))
    return (knots > 50) & (following > 50) & table["assignment"].notna()


def observation(row) -> Observation:
    return Observation(
        mmsi=row.mmsi, event_time=datetime.fromisoformat(row.event_time.replace("Z", "+00:00")),
        longitude=row.longitude, latitude=row.latitude, source_file=row.source_file,
        source_row=int(row.source_row), source_record_id=row.source_record_id, logical_id=row.logical_id,
        replay_id=row.replay_id, sog=None if pd.isna(row.sog) else row.sog,
        quality_flags=tuple(row.quality_flags if row.quality_flags is not None else ()),
        assignment=row.assignment, assignment_flags=tuple(row.assignment_flags if row.assignment_flags is not None else ()))


def rebuild(observations: list[Observation]) -> list[dict]:
    tracker = VesselTracker(observations[0].mmsi, Rules())
    visits = [v for obs in observations for v in tracker.feed(obs)] + tracker.close()
    return [v.as_json() for v in visits]


def containing(visits: list[dict], port: str, when: str) -> dict | None:
    for v in visits:
        if v["port_id"] == port and v["first_inside"] <= when <= v["last_inside"]:
            return v
    return None


def overlapping(visits: list[dict], port: str, start: str, end: str) -> list[dict]:
    return [v for v in visits if v["port_id"] == port and v["first_inside"] <= end and v["last_inside"] >= start]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--canonical", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    light = ds.dataset(str(args.canonical), format="parquet", exclude_invalid_files=True).to_table(
        columns=["mmsi", "event_time", "longitude", "latitude", "assignment", "logical_id"]).to_pandas()
    light["ts"] = pd.to_datetime(light["event_time"], utc=True, format="ISO8601")
    light = light.sort_values(["mmsi", "ts"], kind="stable").reset_index(drop=True)
    flagged = light.loc[spikes(light), ["mmsi", "assignment", "logical_id"]]
    vessels = sorted(set(flagged["mmsi"]))
    full = ds.dataset(str(args.canonical), format="parquet", exclude_invalid_files=True).to_table(
        columns=COLUMNS, filter=ds.field("mmsi").isin(vessels)).to_pandas()
    full["ts"] = pd.to_datetime(full["event_time"], utc=True, format="ISO8601")
    full = full.sort_values(["mmsi", "ts", "logical_id"], kind="stable")
    tracks = {m: [observation(r) for r in g.itertuples(index=False)] for m, g in full.groupby("mmsi", sort=False)}
    tracks = {m: sorted(obs, key=lambda o: (o.event_time, o.logical_id)) for m, obs in tracks.items()}
    baseline = {m: rebuild(obs) for m, obs in tracks.items()}

    outcome = collections.Counter()
    distinct: dict = collections.defaultdict(set)   # outcome -> original visits involved
    examples = []
    for spike in flagged.itertuples(index=False):
        obs = tracks[spike.mmsi]
        target = next(o for o in obs if o.logical_id == spike.logical_id)
        when = target.event_time.isoformat()
        before = containing(baseline[spike.mmsi], spike.assignment, when)
        if before is None:
            outcome["not_in_a_visit"] += 1
            continue
        kind = "single_observation" if before["observation_count"] == 1 else "with_other_observations"
        rest = [o for o in obs if o.logical_id != spike.logical_id]
        after = overlapping(rebuild(rest), spike.assignment, before["first_inside"], before["last_inside"]) if rest else []
        confirmed_after = sum(v["status"] == "reconciled" for v in after)
        if not after:
            change = "visit_disappears"
        elif len(after) > 1:
            change = f"visit_splits_{confirmed_after}_of_{len(after)}_parts_reconciled"
        elif after[0]["status"] != before["status"]:
            change = f"status_{before['status']}_to_{after[0]['status']}"
        elif (after[0]["first_inside"], after[0]["last_inside"]) != (before["first_inside"], before["last_inside"]):
            change = "same_status_bounds_change"
        else:
            change = "unchanged"
        key = f"{before['status']}_{kind}: {change}"
        outcome[key] += 1
        original = (spike.mmsi, spike.assignment, before["first_inside"])
        distinct[key].add(original)
        if before["status"] == "reconciled":
            distinct["any: reconciled visit with a spike"].add(original)
            if change != "unchanged":
                distinct["any: reconciled visit changed in at least one trial"].add(original)
            if confirmed_after == 0:
                outcome["any: reconciled visit loses all confirmation"] += 1
                distinct["any: reconciled visit loses all confirmation"].add(original)
        distinct["any: visit with a spike"].add(original)
        if change.startswith("status_") and len(examples) < 10:
            examples.append({"mmsi": spike.mmsi, "port_id": spike.assignment, "spike_time": when,
                             "before": {k: before[k] for k in ("status", "first_inside", "last_inside", "observation_count")},
                             "after": {k: after[0][k] for k in ("status", "first_inside", "last_inside", "observation_count")}})
    result = {"canonical": args.canonical.parent.name if args.canonical.name.startswith("day=") else args.canonical.name,
              "rules": {"confirm_minutes": Rules().confirm_minutes, "exit_minutes": Rules().exit_minutes,
                        "max_gap_minutes": Rules().max_gap_minutes},
              "spikes_inside_a_port": int(len(flagged)), "vessels": len(vessels),
              "unit": "one trial per spike; a visit with several spikes is tried several times",
              "trials_by_outcome": dict(sorted(outcome.items())),
              "distinct_original_visits_by_outcome": {k: len(v) for k, v in sorted(distinct.items())},
              "reconciled_visits_unchanged_in_every_trial": len(distinct["any: reconciled visit with a spike"]
                                                                 - distinct["any: reconciled visit changed in at least one trial"]),
              "examples_of_status_changes": examples}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "examples_of_status_changes"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
