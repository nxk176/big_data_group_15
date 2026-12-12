"""Measure the dirty data that reaches visit reconstruction, and what each defence did with it.

Reads one canonical Parquet directory (output of the preparation job, with its _quarantine) and the
visits artifact built from it, and writes a JSON report:

- rows the preparation rejected, by reason (from the quarantine written next to the canonical data);
- AIS station types of the vessels that produced visits (MMSI prefix: ships have a country code 2-7;
  99x are aids to navigation, 970/972/974 are distress beacons, 98x craft attached to a ship,
  111 search-and-rescue aircraft, 8x handheld radios);
- position jumps: consecutive positions of one vessel that imply more than 50, 100 or 500 knots,
  isolated spikes (jump in and out), and how many of those were inside a port;
- visit statuses and quality flags, which show where the visit rules absorbed the remaining noise.

Usage: python scripts/audit_dirty_data.py --canonical DIR --visits ARTIFACT_DIR --output FILE.json
"""
from __future__ import annotations

import argparse
import collections
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds


def station_type(mmsi: str) -> str:
    if mmsi.startswith("99"):
        return "aid_to_navigation_99x"
    if mmsi.startswith("111"):
        return "sar_aircraft_111"
    if mmsi.startswith(("970", "972", "974")):
        return "distress_beacon_97x"
    if mmsi.startswith("98"):
        return "craft_of_a_ship_98x"
    if mmsi.startswith("0"):
        return "coast_station_or_group_0x"
    if mmsi[0] in "234567":
        return "ship"
    if mmsi[0] == "8":
        return "handheld_8x"
    return "invalid_country_code"


def quarantine_reasons(canonical: Path) -> dict:
    counts: collections.Counter = collections.Counter()
    root = canonical / "_quarantine"
    if root.is_dir():
        for path in root.rglob("*"):
            if path.is_file() and path.suffix in (".json", ".jsonl", ".txt", "") and not path.name.startswith(("_", ".")):
                with path.open(encoding="utf-8", errors="replace") as handle:
                    for line in handle:
                        line = line.strip()
                        if line.startswith("{"):
                            counts[json.loads(line).get("reason", "unknown")] += 1
    manifest = canonical / "_manifest.json"
    accounting = json.loads(manifest.read_text()).get("row_accounting") if manifest.is_file() else None
    return {"quarantine_by_reason": dict(counts.most_common()), "accounting": accounting}


def position_jumps(canonical: Path) -> dict:
    table = ds.dataset(str(canonical), format="parquet", exclude_invalid_files=True).to_table(
        columns=["mmsi", "event_time", "longitude", "latitude", "assignment"]).to_pandas()
    table["ts"] = pd.to_datetime(table["event_time"], utc=True, format="ISO8601")
    table = table.sort_values(["mmsi", "ts"], kind="stable").reset_index(drop=True)
    same = table["mmsi"].eq(table["mmsi"].shift())
    lat1, lat2 = np.radians(table["latitude"].shift()), np.radians(table["latitude"])
    dlon = np.radians(table["longitude"] - table["longitude"].shift())
    hav = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    km = 6371.0088 * 2 * np.arcsin(np.sqrt(np.clip(hav, 0, 1)))
    seconds = (table["ts"] - table["ts"].shift()).dt.total_seconds()
    knots = (km / 1.852 / (seconds / 3600)).where(same & (seconds > 0))
    following = knots.shift(-1).where(table["mmsi"].eq(table["mmsi"].shift(-1)))
    spike = (knots > 50) & (following > 50)
    pairs = int(knots.notna().sum())
    result = {"observations": len(table), "vessels": int(table["mmsi"].nunique()), "consecutive_pairs": pairs}
    for limit in (50, 100, 500):
        over = knots > limit
        result[f"pairs_over_{limit}_knots"] = int(over.sum())
        result[f"vessels_over_{limit}_knots"] = int(table.loc[over, "mmsi"].nunique())
    per_vessel = (knots > 500).groupby(table["mmsi"]).sum()
    suspects = sorted(per_vessel[per_vessel >= 3].index)
    result["vessels_with_3_or_more_jumps_over_500_knots"] = len(suspects)
    result["_suspects"] = suspects
    result["share_pairs_over_50_knots"] = round(result["pairs_over_50_knots"] / pairs, 6) if pairs else None
    result["isolated_spikes"] = int(spike.sum())
    inside = spike & table["assignment"].notna()
    result["isolated_spikes_inside_a_port"] = int(inside.sum())
    # A spike whose two neighbours are in the same port leaves the port sequence unchanged.
    before = table["assignment"].shift().where(same)
    after = table["assignment"].shift(-1).where(table["mmsi"].eq(table["mmsi"].shift(-1)))
    unchanged = inside & before.eq(table["assignment"]) & after.eq(table["assignment"])
    result["spikes_inside_a_port_with_both_neighbours_in_that_port"] = int(unchanged.sum())
    result["spikes_that_enter_a_port_the_neighbours_are_not_in"] = int((inside & ~unchanged).sum())
    result["_spikes"] = [(m, a, t.isoformat()) for m, a, t in
                         table.loc[inside, ["mmsi", "assignment", "ts"]].itertuples(index=False)]
    return result


def spike_visits(spikes: list, visits_dir: Path) -> dict:
    """What the visit rules made of each spike inside a port: a visit of that vessel at that port
    whose inside interval contains the spike."""
    by_key: dict = collections.defaultdict(list)
    for line in (visits_dir / "visits.jsonl").open():
        if line.strip():
            v = json.loads(line)
            by_key[(v["mmsi"], v["port_id"])].append(v)
    outcome: collections.Counter = collections.Counter()
    for mmsi, port, when in spikes:
        stamp = pd.Timestamp(when)
        hits = [v for v in by_key.get((mmsi, port), [])
                if pd.Timestamp(v["first_inside"]) <= stamp <= pd.Timestamp(v["last_inside"])]
        if not hits:
            outcome["no_visit"] += 1
        else:
            v = hits[0]
            alone = v["observation_count"] == 1
            outcome[v["status"] + ("_single_observation" if alone else "_with_other_observations")] += 1
    return dict(outcome.most_common())


def visit_noise(visits_dir: Path) -> dict:
    visits = [json.loads(line) for line in (visits_dir / "visits.jsonl").open() if line.strip()]
    types = collections.Counter(station_type(v["mmsi"]) for v in visits)
    candidates = [v for v in visits if v["status"] == "candidate"]
    return {
        "visits": len(visits),
        "by_station_type": dict(types.most_common()),
        "non_ship_visits": [{"mmsi": v["mmsi"], "port_id": v["port_id"], "type": station_type(v["mmsi"]),
                             "status": v["status"], "hours": round(v["observed_span_seconds"] / 3600, 2)}
                            for v in visits if station_type(v["mmsi"]) != "ship"][:50],
        "by_status": dict(collections.Counter(v["status"] for v in visits)),
        "candidates_with_at_most_2_observations": sum(v["observation_count"] <= 2 for v in candidates),
        "quality_flags": dict(collections.Counter(f for v in visits for f in v["quality_flags"]).most_common()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--canonical", type=Path, required=True)
    parser.add_argument("--visits", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = {"canonical": args.canonical.name, "visits_artifact": args.visits.name,
              "preparation": quarantine_reasons(args.canonical),
              "position_jumps": position_jumps(args.canonical),
              "visit_noise": visit_noise(args.visits)}
    spikes = report["position_jumps"].pop("_spikes")
    suspects = set(report["position_jumps"].pop("_suspects"))
    visits = [json.loads(line) for line in (args.visits / "visits.jsonl").open() if line.strip()]
    theirs = [v for v in visits if v["mmsi"] in suspects]
    # Repeated jumps of hundreds of kilometres suggest two transmitters with one MMSI (shared or
    # spoofed identity). The pipeline does not split such identities; this measures the visits involved.
    report["visits_of_vessels_with_repeated_impossible_jumps"] = {
        "vessels": len(suspects), "visits": len(theirs),
        "reconciled": sum(v["status"] == "reconciled" for v in theirs),
        "share_of_all_visits": round(len(theirs) / len(visits), 4) if visits else None}
    report["position_jumps"]["what_the_visit_rules_made_of_spikes_inside_a_port"] = spike_visits(spikes, args.visits)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: report[k] for k in ("position_jumps",)}, indent=1))
    print(json.dumps({k: v for k, v in report["visit_noise"].items() if k != "non_ship_visits"}, indent=1))


if __name__ == "__main__":
    main()
