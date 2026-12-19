"""Answer port questions from a completed batch artifact, for a live demo.

Reads visits.jsonl from a batch run and prints:
  1. which vessels stayed in which port, and for how long (fully observed stays);
  2. how long vessels stay at the busiest ports (median of fully observed stays);
  3. which ports are linked: a vessel's next visit is in another port;
  4. with --mmsi, the port itinerary of one vessel.

Only reconciled visits are used. A stay is "fully observed" when it is not censored
at either end, so its span is a measured stay rather than a lower bound.

Usage:
  python3 scripts/port_insights.py
  python3 scripts/port_insights.py --port "Long Beach"
  python3 scripts/port_insights.py --mmsi 367721190
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_VISITS = ROOT / "data/engine/all-ports-2024-01-01/visits.jsonl"
PORTS = ROOT / "data/boundaries/usace_ports.geojson"


def port_names() -> dict[str, str]:
    features = json.loads(PORTS.read_text(encoding="utf-8"))["features"]
    return {str(f["properties"]["PORTIDPK"]): f["properties"]["FEATURENAME"] for f in features}


def hours(seconds: float) -> str:
    return f"{seconds / 3600:5.1f} h"


def hhmm(timestamp: str) -> str:
    return timestamp[:16].replace("T", " ")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--visits", type=Path, default=DEFAULT_VISITS)
    parser.add_argument("--port", help="only ports whose name contains this text")
    parser.add_argument("--mmsi", help="show the port itinerary of one vessel")
    parser.add_argument("--top", type=int, default=10)
    args = parser.parse_args()

    names = port_names()
    name = lambda pid: names.get(pid, f"port {pid}")
    visits = [json.loads(line) for line in args.visits.open(encoding="utf-8")]
    confirmed = [v for v in visits if v["status"] == "reconciled"]
    full = [v for v in confirmed if not v["left_censored"] and not v["right_censored"]]
    wanted = (lambda pid: args.port.lower() in name(pid).lower()) if args.port else (lambda pid: True)

    print(f"Input: {args.visits.relative_to(ROOT) if args.visits.is_relative_to(ROOT) else args.visits}")
    print(f"{len(visits):,} visits, {len(confirmed):,} confirmed, {len(full):,} fully observed stays, "
          f"{len({v['port_id'] for v in visits}):,} ports, {len({v['mmsi'] for v in visits}):,} vessels\n")

    if args.mmsi:
        mine = sorted((v for v in confirmed if v["mmsi"] == args.mmsi), key=lambda v: v["first_inside"])
        print(f"Vessel {args.mmsi}: {len(mine)} confirmed visits")
        for v in mine:
            print(f"  {hhmm(v['first_inside'])} -> {hhmm(v['last_inside'])}  {hours(v['observed_span_seconds'])}  {name(v['port_id'])}")
        return

    print(f"1. Which vessel stayed in which port, and how long (longest fully observed stays)")
    rows = sorted((v for v in full if wanted(v["port_id"])), key=lambda v: -v["observed_span_seconds"])[: args.top]
    for v in rows:
        print(f"  vessel {v['mmsi']:>9}  {name(v['port_id'])[:34]:34}  {hhmm(v['first_inside'])} -> {hhmm(v['last_inside'])[11:]}  {hours(v['observed_span_seconds'])}")

    print(f"\n2. How long vessels stay, busiest ports (median of fully observed stays)")
    by_port = defaultdict(list)
    for v in full:
        by_port[v["port_id"]].append(v["observed_span_seconds"])
    busy = Counter(v["port_id"] for v in confirmed if wanted(v["port_id"]))
    for pid, count in busy.most_common(args.top):
        spans = by_port.get(pid, [])
        median = f"{statistics.median(spans) / 60:6.0f} min" if spans else "     n/a"
        print(f"  {name(pid)[:34]:34}  {count:5,} confirmed visits   median stay {median}  ({len(spans)} full stays)")

    print(f"\n3. Which ports are linked (a vessel's next confirmed visit is in another port)")
    by_vessel = defaultdict(list)
    for v in confirmed:
        by_vessel[v["mmsi"]].append(v)
    moves, movers = Counter(), defaultdict(set)
    for mmsi, items in by_vessel.items():
        items.sort(key=lambda v: v["first_inside"])
        for a, b in zip(items, items[1:]):
            if a["port_id"] != b["port_id"]:
                moves[(a["port_id"], b["port_id"])] += 1
                movers[(a["port_id"], b["port_id"])].add(mmsi)
    linked = [(pair, n) for pair, n in moves.most_common() if wanted(pair[0]) or wanted(pair[1])][: args.top]
    for (src, dst), n in linked:
        print(f"  {name(src)[:30]:30} -> {name(dst)[:30]:30}  {n:4} moves by {len(movers[(src, dst)]):4} vessels")
    print(f"  ({len(moves):,} linked port pairs in total)")


if __name__ == "__main__":
    main()
