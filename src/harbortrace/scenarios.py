"""Named dirty-data scenarios run through the production cleaning and visit code.

Each scenario is a handful of raw-shaped AIS rows around a small fictional port. ``run`` passes
them through the same functions the pipeline uses (``quality.canonicalize``, the region check,
``spatial.assign``, ``quality.classify_same_time`` and ``visits.VesselTracker``) and records the
fate of every row and the resulting visits. ``check`` compares that with the scenario's expected
outcome, so the catalogue doubles as a test and as the dashboard's data-quality lab.

The port and positions are synthetic; they are not NOAA or USACE data.
"""
from __future__ import annotations

import struct
from dataclasses import replace
from functools import lru_cache

from shapely.geometry import box

from .quality import canonicalize, classify_same_time, implied_knots
from .spatial import Port, assign, region_bounds
from .visits import Rules, VesselTracker

SOURCE = "scenario.parquet"
REGION_MARGIN_DEGREES = 0.35
JITTER_METERS = 100
# A fictional square port of about 2.2 x 2.2 km.
PORT = Port("9001", "Scenario port", 2024, box(0.0, 0.0, 0.02, 0.02))

IN, IN2, OUT, NEAR_EDGE, FAR = (0.010, 0.010), (0.012, 0.011), (-0.010, 0.010), (0.0004, 0.010), (-0.200, 0.010)
def T(minute: int) -> str:
    return f"2024-01-01T{minute // 60:02d}:{minute % 60:02d}:00Z"


def _row(mmsi, minute, point, sog=3.0, time=None):
    return {"mmsi": mmsi, "time": T(minute) if time is None else time, "point": point, "sog": sog}


A = "367000001"
SCENARIOS: list[dict] = [
    {
        "id": "clean_visit", "group": "reference", "title": "A clean port visit",
        "problem": "Positions every 5 minutes: outside, 20 minutes inside, then outside again.",
        "options": ["This is the reference case for every other scenario."],
        "decision": "One reconciled visit with entry and exit intervals.",
        "why": "The vessel stayed inside at least 10 minutes and was seen outside for 10 minutes after.",
        "rows": [_row(A, 0, OUT), _row(A, 5, IN), _row(A, 10, IN2), _row(A, 15, IN), _row(A, 20, IN2),
                 _row(A, 25, IN), _row(A, 30, OUT), _row(A, 40, OUT)],
        "expect": {"canonical": 8, "visits": [{"status": "reconciled", "observation_count": 5}]},
    },
    {
        "id": "invalid_mmsi", "group": "row", "title": "Malformed vessel identity",
        "problem": "The MMSI has 5 digits instead of 9.",
        "options": ["Pad or guess the identity", "Keep it as an unknown vessel", "Quarantine the row"],
        "decision": "Quarantine with reason invalid_mmsi.",
        "why": "Without a valid identity the position cannot be joined to any vessel track; guessing would attach it to the wrong ship.",
        "rows": [_row("36700", 0, IN)],
        "expect": {"quarantine": {"invalid_mmsi": 1}},
    },
    {
        "id": "missing_time", "group": "row", "title": "Missing timestamp",
        "problem": "A position has no time.",
        "options": ["Use the time of the previous row", "Use the file's day", "Quarantine the row"],
        "decision": "Quarantine with reason missing_event_time.",
        "why": "Visit boundaries are times. An invented time would move an entry or exit.",
        "rows": [_row(A, 0, IN, time="")],
        "expect": {"quarantine": {"missing_event_time": 1}},
    },
    {
        "id": "not_available_position", "group": "row", "title": "Position 'not available' (181, 91)",
        "problem": "AIS encodes an unknown position as longitude 181 and latitude 91.",
        "options": ["Treat it as a real point", "Interpolate from neighbours", "Quarantine the row"],
        "decision": "Quarantine with reason invalid_coordinates.",
        "why": "181/91 is outside the valid range by design; interpolating would create a position that was never reported.",
        "rows": [_row(A, 0, (181.0, 91.0))],
        "expect": {"quarantine": {"invalid_coordinates": 1}},
    },
    {
        "id": "negative_speed", "group": "row", "title": "Negative speed over ground",
        "problem": "Speed is -2 knots.",
        "options": ["Clip to 0", "Drop only the speed", "Quarantine the row"],
        "decision": "Quarantine with reason invalid_sog.",
        "why": "A negative speed means the message was decoded wrongly, so its position is not trusted either.",
        "rows": [_row(A, 0, IN, sog=-2.0)],
        "expect": {"quarantine": {"invalid_sog": 1}},
    },
    {
        "id": "implausible_speed", "group": "row", "title": "Implausible but possible speed",
        "problem": "Reported speed 75 knots: faster than almost any vessel, but the position looks normal.",
        "options": ["Quarantine", "Cap the speed", "Keep and flag"],
        "decision": "Keep the row, flag suspicious_sog; the flag is carried into the visit.",
        "why": "Speed is not used to find visits; the position is. Dropping it would lose a valid position.",
        "rows": [_row(A, 0, OUT), _row(A, 5, IN, sog=75.0), _row(A, 10, IN2), _row(A, 15, IN), _row(A, 20, OUT), _row(A, 30, OUT)],
        "expect": {"canonical": 6, "visits": [{"status": "reconciled", "flag": "suspicious_sog"}]},
    },
    {
        "id": "exact_duplicate", "group": "group", "title": "The same message sent twice",
        "problem": "A receiver resent one message: same vessel, time and position.",
        "options": ["Keep both", "Keep one", "Drop both"],
        "decision": "Keep the first copy; count the second as duplicate.",
        "why": "Both copies carry the same information. Keeping both would double the observation count.",
        "rows": [_row(A, 0, OUT), _row(A, 5, IN), _row(A, 5, IN), _row(A, 10, IN2), _row(A, 15, IN), _row(A, 20, OUT), _row(A, 30, OUT)],
        "expect": {"canonical": 6, "duplicate_rows": 1, "visits": [{"status": "reconciled", "observation_count": 3}]},
    },
    {
        "id": "same_time_conflict", "group": "group", "title": "Two positions at the same instant",
        "problem": "One vessel reports two different positions at the same second, one inside and one outside the port.",
        "options": ["Keep the first", "Average the positions", "Keep the one inside the port", "Reject both"],
        "decision": "Reject both rows with reason same_time_position_conflict.",
        "why": "Nothing says which one is right. Choosing would decide the visit by file order.",
        "rows": [_row(A, 0, IN), _row(A, 0, OUT)],
        "expect": {"conflict_rows": 2, "quarantine": {"same_time_position_conflict": 2}},
    },
    {
        "id": "outside_region", "group": "row", "title": "Far outside every port",
        "problem": "A valid position hundreds of kilometres from any selected port.",
        "options": ["Keep everything", "Drop it silently", "Count it as outside the region"],
        "decision": "Counted as outside_region, not kept.",
        "why": "It cannot affect a visit, and counting it keeps the row accounting complete.",
        "rows": [_row(A, 0, (5.0, 5.0))],
        "expect": {"outside_region": 1},
    },
    {
        "id": "pass_through", "group": "sequence", "title": "Passing through in 5 minutes",
        "problem": "The vessel crosses the port area and is inside for only 5 minutes.",
        "options": ["Count it as a visit", "Drop it", "Keep it as an unconfirmed candidate"],
        "decision": "A candidate visit with insufficient_confirmation.",
        "why": "A crossing is not a stay. It is kept so a reviewer can see it, and left out of the analytics.",
        "rows": [_row(A, 0, OUT), _row(A, 5, IN), _row(A, 10, IN2), _row(A, 15, OUT), _row(A, 25, OUT)],
        "expect": {"visits": [{"status": "candidate", "flag": "insufficient_confirmation"}]},
    },
    {
        "id": "position_spike", "group": "sequence", "title": "One impossible jump into the port",
        "problem": "A vessel 23 km away appears inside the port for one message, then is back 23 km away 5 minutes later.",
        "options": ["Delete points above a speed limit", "Interpolate the track", "Keep it; the visit rule needs 10 minutes"],
        "decision": "Kept; on its own it becomes at most a one-observation candidate, never a confirmed visit. Inside a stay it is not harmless: on 1 January, removing a single spike took the confirmation away from 9 of the 55 reconciled visits that contain one.",
        "why": "A speed filter would also delete real points after a long gap. The 10-minute rule already stops a single spike.",
        "rows": [_row(A, 0, FAR), _row(A, 5, IN), _row(A, 10, FAR), _row(A, 20, FAR)],
        "expect": {"visits": [{"status": "candidate", "observation_count": 1}]},
    },
    {
        "id": "signal_gap", "group": "sequence", "title": "Signal lost for 45 minutes inside the port",
        "problem": "The vessel is inside, goes silent for 45 minutes, then reports inside again.",
        "options": ["Join both parts into one visit", "Split at the gap"],
        "decision": "Split: the first part ends with long_gap_unknown_continuity; the second part starts a new visit.",
        "why": "After 30 minutes without data we cannot know whether the vessel left and came back.",
        "rows": [_row(A, 0, OUT), _row(A, 5, IN), _row(A, 15, IN2), _row(A, 60, IN), _row(A, 70, IN2), _row(A, 75, OUT), _row(A, 85, OUT)],
        "expect": {"visits": [{"status": "reconciled", "flag": "long_gap_unknown_continuity"},
                              {"status": "reconciled", "left_censored": True}]},
    },
    {
        "id": "boundary_jitter", "group": "sequence", "title": "GPS jitter at the port edge",
        "problem": "A vessel moored at the edge: some positions fall inside within 100 m of the boundary.",
        "options": ["Ignore it", "Move the boundary", "Keep and flag near_boundary"],
        "decision": "Visit kept, flagged near_boundary so the exact times can be read with care.",
        "why": "The polygon is a statistical area, not a quay line; a few metres of GPS error can flip inside and outside.",
        "rows": [_row(A, 0, OUT), _row(A, 5, NEAR_EDGE), _row(A, 10, NEAR_EDGE), _row(A, 15, NEAR_EDGE), _row(A, 20, OUT), _row(A, 30, OUT)],
        "expect": {"visits": [{"status": "reconciled", "flag": "near_boundary"}]},
    },
    {
        "id": "out_of_order", "group": "stream", "title": "Messages arrive out of order",
        "problem": "The rows of the clean visit arrive shuffled, as after a network delay.",
        "options": ["Process in arrival order", "Sort by event time before the visit rule"],
        "decision": "The batch sorts by event time per vessel, so the visit equals the clean case.",
        "why": "Arrival order is a property of the network, not of the vessel. Streaming handles this with a watermark; batch restores it exactly.",
        "rows": [_row(A, 20, IN2), _row(A, 0, OUT), _row(A, 40, OUT), _row(A, 10, IN2), _row(A, 5, IN),
                 _row(A, 30, OUT), _row(A, 25, IN), _row(A, 15, IN)],
        "expect": {"canonical": 8, "same_as": "clean_visit"},
    },
    {
        "id": "already_in_port", "group": "sequence", "title": "Already inside when the data starts",
        "problem": "The first position of the vessel is already inside the port.",
        "options": ["Use the first position as the entry time", "Mark the entry as unknown"],
        "decision": "A visit with left_censored = true and no possible_entry_after.",
        "why": "The vessel may have entered hours earlier; the data cannot say.",
        "rows": [_row(A, 0, IN), _row(A, 5, IN2), _row(A, 10, IN), _row(A, 15, IN2), _row(A, 20, OUT), _row(A, 30, OUT)],
        "expect": {"visits": [{"status": "reconciled", "left_censored": True}]},
    },
]


def _raw(row: dict) -> dict:
    return {"mmsi": row["mmsi"], "base_date_time": row["time"] or None,
            "geometry": struct.pack("<BIdd", 1, 1, *row["point"]), "sog": row["sog"]}


def run(scenario: dict, rules: Rules | None = None) -> dict:
    """Run one scenario through the production functions and report every row's fate."""
    rules = rules or Rules()
    bounds = region_bounds([PORT], REGION_MARGIN_DEGREES)
    rows, accepted, count = [], [], {"source_rows": 0, "invalid": 0, "outside_region": 0,
                                     "duplicate_rows": 0, "conflict_rows": 0, "canonical": 0}
    quarantine: dict[str, int] = {}
    for index, raw in enumerate(scenario["rows"]):
        count["source_rows"] += 1
        trace = {"row": index, "mmsi": raw["mmsi"], "time": raw["time"] or None,
                 "longitude": raw["point"][0], "latitude": raw["point"][1], "sog": raw["sog"]}
        rows.append(trace)
        try:
            item = canonicalize(_raw(raw), SOURCE, index)
        except (ValueError, TypeError, OverflowError) as error:
            count["invalid"] += 1
            quarantine[str(error)] = quarantine.get(str(error), 0) + 1
            trace.update(fate="quarantined", reason=str(error))
            continue
        if not (bounds[0] <= item.longitude <= bounds[2] and bounds[1] <= item.latitude <= bounds[3]):
            count["outside_region"] += 1
            trace.update(fate="outside_region", reason="outside the selected ports and their margin")
            continue
        port_id, flags = assign(item.longitude, item.latitude, [PORT], JITTER_METERS)
        accepted.append(replace(item, assignment=port_id, assignment_flags=flags))
        trace.update(fate="kept", port=port_id, flags=list(item.quality_flags) + list(flags))
    kept, records = classify_same_time(accepted)
    by_record = {item.source_record_id: item.source_row for item in accepted}
    for record in records:
        reason = record["reason"]
        quarantine[reason] = quarantine.get(reason, 0) + 1
        if reason == "duplicate":
            count["duplicate_rows"] += 1
            rows[by_record[record["source_record_id"]]].update(fate="duplicate", reason="identical copy of row "
                                                                f"{by_record[record['kept_source_record_id']]}")
        else:
            count["conflict_rows"] += 1
            rows[by_record[record["source_record_id"]]].update(fate="quarantined", reason=reason)
    count["canonical"] = len(kept)
    visits = []
    ordered = sorted(kept, key=lambda x: (x.mmsi, x.event_time, x.logical_id, x.source_record_id))
    previous = None
    for item in ordered:
        if previous is not None and previous.mmsi == item.mmsi:
            knots = implied_knots(previous, item)
            if knots is not None:
                rows[item.source_row]["implied_knots"] = round(knots, 1)
        previous = item
    trackers: dict[str, VesselTracker] = {}
    for item in ordered:
        tracker = trackers.setdefault(item.mmsi, VesselTracker(item.mmsi, rules))
        visits.extend(tracker.feed(item))
    for mmsi in sorted(trackers):
        visits.extend(trackers[mmsi].close())
    accounted = sum(count[key] for key in ("invalid", "outside_region", "duplicate_rows", "conflict_rows", "canonical"))
    return {"id": scenario["id"], "rows": rows, "accounting": {**count, "accounted_rows": accounted},
            "quarantine": quarantine, "visits": [visit.as_json() for visit in visits],
            "rules": {"confirm_minutes": rules.confirm_minutes, "exit_minutes": rules.exit_minutes,
                      "max_gap_minutes": rules.max_gap_minutes}}


def check(scenario: dict, result: dict) -> list[str]:
    """Differences between a result and the scenario's expected outcome; empty means it passed."""
    expect, problems = scenario["expect"], []
    accounting = result["accounting"]
    if accounting["accounted_rows"] != accounting["source_rows"]:
        problems.append(f"row accounting does not balance: {accounting}")
    for key in ("canonical", "duplicate_rows", "conflict_rows", "outside_region"):
        if key in expect and accounting[key] != expect[key]:
            problems.append(f"{key}: expected {expect[key]}, got {accounting[key]}")
    if "quarantine" in expect and result["quarantine"] != expect["quarantine"]:
        problems.append(f"quarantine: expected {expect['quarantine']}, got {result['quarantine']}")
    if "visits" in expect:
        visits = result["visits"]
        if len(visits) != len(expect["visits"]):
            problems.append(f"visits: expected {len(expect['visits'])}, got {len(visits)}")
        for wanted, visit in zip(expect["visits"], visits):
            for key, value in wanted.items():
                if key == "flag":
                    if value not in visit["quality_flags"]:
                        problems.append(f"visit flags {visit['quality_flags']} lack {value}")
                elif visit[key] != value:
                    problems.append(f"visit {key}: expected {value!r}, got {visit[key]!r}")
    elif "same_as" not in expect and result["visits"]:
        problems.append(f"expected no visit, got {len(result['visits'])}")
    if "same_as" in expect:
        reference = run(next(s for s in SCENARIOS if s["id"] == expect["same_as"]),
                        Rules(**{"confirm_minutes": result["rules"]["confirm_minutes"]}))
        # Row positions differ when rows are shuffled, so the source row identities may differ too.
        strip = lambda visits: [{k: v for k, v in visit.items() if k not in ("source_record_ids", "source_digest")}
                                for visit in visits]
        if strip(reference["visits"]) != strip(result["visits"]):
            problems.append(f"visits differ from scenario {expect['same_as']}")
    return problems


def catalogue() -> list[dict]:
    """Scenario descriptions without their rows, for listing."""
    return [{key: scenario[key] for key in ("id", "group", "title", "problem", "options", "decision", "why")}
            for scenario in SCENARIOS]


@lru_cache(maxsize=64)
def evaluate(scenario_id: str, confirm_minutes: int = Rules().confirm_minutes) -> dict:
    scenario = next((s for s in SCENARIOS if s["id"] == scenario_id), None)
    if scenario is None:
        raise KeyError(scenario_id)
    defaults = Rules()
    rules = defaults if confirm_minutes == defaults.confirm_minutes else Rules(
        confirm_minutes=confirm_minutes, version=f"{defaults.version}-lab-{confirm_minutes}min")
    result = run(scenario, rules)
    problems = check(scenario, result) if rules is defaults else []
    return {**{key: scenario[key] for key in ("id", "group", "title", "problem", "options", "decision", "why")},
            **result, "expected_met": not problems if rules is defaults else None, "problems": problems,
            "port": {"id": PORT.port_id, "bounds": list(PORT.geometry.bounds)}}
