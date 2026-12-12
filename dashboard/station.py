"""Render the recorded processing run, vessel replay, and generation-pinned port atlas."""
from __future__ import annotations

import json
from datetime import datetime
from functools import lru_cache
from html import escape
from pathlib import Path
from string import Template

from harbortrace.contracts import Observation
from harbortrace.visits import Rules, VesselTracker

ASSETS = Path(__file__).with_name("assets")
STATIC_TYPES = {
    "station.css": "text/css",
    "pipeline.css": "text/css",
    "station.js": "text/javascript",
    "pipeline.js": "text/javascript",
    "chart.js": "text/javascript",
    "beacon.svg": "image/svg+xml",
    "quality.css": "text/css",
    "quality.js": "text/javascript",
    "quality.html": "text/html",
    "cluster.html": "text/html",
    "cluster.css": "text/css",
    "cluster.js": "text/javascript",
}


@lru_cache(maxsize=len(STATIC_TYPES))
def asset(name: str) -> bytes:
    return (ASSETS / name).read_bytes()


@lru_cache(maxsize=1)
def _archive() -> dict:
    return json.loads((ASSETS / "archive-2024-01-01.json").read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def port_names() -> dict[str, str]:
    return {port["id"]: port["name"] for port in _archive()["ports"]}


@lru_cache(maxsize=1)
def _chart() -> dict:
    return json.loads((ASSETS / "san-pedro-bay.json").read_text(encoding="utf-8"))


@lru_cache(maxsize=2)
def _template(name: str) -> Template:
    return Template(Path(__file__).with_name(name + ".html").read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def pipeline_evidence() -> dict:
    archive = _archive()
    ports = archive["ports"]
    reconciled = sum(port["reconciled"] for port in ports)
    candidate = sum(port["candidate"] for port in ports)
    return {"source": "recorded", "run_id": archive["run_id"], "date": archive["date"],
            **archive["processing"],
            "output": {"ports": len(ports), "visits": reconciled + candidate, "reconciled": reconciled,
                       "candidate": candidate, "visits_sha256": archive["visits_sha256"]}}


@lru_cache(maxsize=1)
def _observations() -> tuple[Observation, ...]:
    return tuple(Observation.from_json(row) for row in _archive()["replay"]["observations"])


def sample_visit(confirm_minutes: int) -> dict:
    """Run the batch engine's vessel tracker on the same reports as the harbor map."""
    observations = _observations()
    defaults = Rules()
    rules = defaults if confirm_minutes == defaults.confirm_minutes else Rules(
        confirm_minutes=confirm_minutes, version=f"{defaults.version}-sample-{confirm_minutes}min")
    tracker = VesselTracker(observations[0].mmsi, rules)
    visits = []
    for row in observations:
        visits.extend(tracker.feed(row))
    visits.extend(tracker.close())
    visit, = visits  # The fixed excerpt contains one uninterrupted period inside port 4120.
    return {"confirm_minutes": confirm_minutes, "visit": visit.as_json()}


def _atlas(generation: dict | None, summary: list[dict]) -> dict:
    archive = _archive()
    if generation is None:
        return {"source": "archive", "synthetic": False, "date": archive["date"],
                "run_id": archive["run_id"], "visits_sha256": archive["visits_sha256"], "ports": archive["ports"]}

    names = port_names()
    grouped = {}
    for row in summary:
        port_id = row["port_id"]
        port = grouped.setdefault(port_id, {"id": port_id, "name": names.get(port_id, port_id),
                                            "reconciled": 0, "candidate": 0})
        port[row["status"]] += row["visits"]
    ports = sorted(grouped.values(), key=lambda port: (-(port["reconciled"] + port["candidate"]), port["id"]))
    # The activation timestamp is not the date of the observations.
    date = archive["date"] if generation.get("visits_sha256") == archive["visits_sha256"] else None
    return {"source": "published", "synthetic": generation["synthetic"], "date": date,
            "run_id": generation["run_id"], "visits_sha256": generation.get("visits_sha256"), "ports": ports}


def _json_for_html(data: dict) -> str:
    # The HTML parser recognizes a closing script tag even in a JSON data block.
    return (json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("&", "\\u0026")
            .replace("<", "\\u003c").replace(">", "\\u003e"))


def _pipeline_html(run: dict, atlas: dict, ranking: dict | None) -> str:
    batch, stream, output = run["batch"], run["stream"], run["output"]
    study = run["late_arrivals"]
    initial = next(case for case in study["cases"] if case["minutes"] == stream["lateness_minutes"])
    choices = []
    for case in study["cases"]:
        minutes = case["minutes"]
        checked = " checked" if case == initial else ""
        choices.append(f'<label><input type="radio" name="lateness" value="{minutes}"{checked}>'
                       f'<span>{minutes} min</span></label>')

    if atlas["source"] == "archive":
        publication = "The port atlas shows archived counts for this run."
        output_link = '<a href="#ports">Explore the archived port atlas →</a>'
    elif atlas["date"] == run["date"] and not atlas["synthetic"]:
        publication = "This batch is active in the connected database."
        output_link = '<a href="/results">Query this batch in visit records →</a>'
    else:
        publication = "The connected database serves a different run."
        output_link = '<a href="/results">Inspect the current publication →</a>'

    return _template("pipeline").substitute(
        query_hidden="" if ranking else "hidden",
        query_published="true" if (ranking and atlas["source"] == "published" and ranking["run_id"] == atlas["run_id"]
                                   and ranking["visits_sha256"] == atlas["visits_sha256"]) else "false",
        query_scope=("Synthetic batch" if ranking and ranking["synthetic"] else "Batch artifact"),
        query_run=escape(ranking["run_id"]) if ranking else "",
        query_rows=f'{ranking["input_rows"]:,}' if ranking else "",
        map_action_class="pl-query-shortcut" if ranking else "pl-maplink",
        query_shortcut='<a class="pl-maplink" href="#spark-query">Run a Spark query <span aria-hidden="true">↓</span></a>' if ranking else "",
        run_id=escape(run["run_id"]), positions=f'{batch["input_rows"]:,}', visits=f'{output["visits"]:,}',
        ports=output["ports"], vessels=f'{run["input"]["vessels"]:,}', polygons=run["input"]["port_polygons"],
        raw_rows=f'{run["input"]["source_rows"]:,}', partitions=batch["partitions"], master=batch["master"],
        batch_seconds=batch["elapsed_seconds"], spark_version=batch["spark_version"],
        reconciled=f'{output["reconciled"]:,}', candidates=f'{output["candidate"]:,}',
        files=stream["files"], batches=stream["batches"], updates=f'{stream["updates"]:,}',
        provisional=f'{stream["provisional_visits"]:,}', batch_only=stream["batch_only_after_watermark"],
        cutoff=datetime.fromisoformat(stream["watermark"]).strftime("%H:%M:%S"),
        state_mb=f'{stream["state_memory_bytes"] / 1_000_000:.1f}', state_rows=f'{stream["state_rows"]:,}',
        retry=run["publication"]["reused_on_retry"], publication=publication, output_link=output_link,
        messages=f'{study["replay_messages"]:,}', delayed=f'{study["delayed_messages"]:,}',
        delay=study["delay_minutes"], choices="".join(choices), dropped=f'{initial["dropped"]:,}',
        buffered=f'{initial["peak_buffered"]:,}', different=initial["different_visits"],
        expected=initial["expected_visits"], max_dropped=study["delayed_messages"],
        max_buffered=max(case["peak_buffered"] for case in study["cases"]),
        initial_dropped=initial["dropped"], initial_buffered=initial["peak_buffered"],
    )


def render(generation: dict | None, summary: list[dict], ranking: dict | None = None) -> str:
    chart, run = _chart(), pipeline_evidence()
    atlas = _atlas(generation, summary)
    observations = _observations()
    first, last = observations[0], observations[-1]
    replay = {"mmsi": first.mmsi, "port_id": first.assignment, "samples": [
        {"time": row.event_time.isoformat(), "lat": row.latitude, "lon": row.longitude} for row in observations]}
    chart_data = {key: chart[key] for key in ("width", "height", "bounds", "labels", "areas")}
    payload = _json_for_html({"chart": chart_data, "replay": replay, "atlas": atlas, "pipeline": run})
    events = []
    for index, row in enumerate(observations):
        clock = row.event_time.strftime("%H:%M:%S")
        events.append(
            f'<button type="button" data-event="{index}" aria-label="Show report {index+1} at {clock} UTC">'
            f'<span class="hs-index" aria-hidden="true">{index+1:02}</span><span><strong>{clock}</strong>'
            f'<small>{"First report" if index == 0 else "Queued"}</small></span>'
            '<i class="hs-dot" aria-hidden="true"></i></button>')
    total = sum(port["reconciled"] + port["candidate"] for port in atlas["ports"])
    source = "Archived port totals"
    if atlas["source"] == "published":
        source = "Published fixture" if atlas["synthetic"] else "Published batch"
    sample = sample_visit(Rules().confirm_minutes)
    visit = sample["visit"]
    return _template("station").substitute(
        **{f"path_{name}": escape(path, quote=True) for name, path in chart["layers"].items()},
        pipeline=_pipeline_html(run, atlas, ranking), payload=payload, mmsi=escape(first.mmsi),
        replay_date=first.event_time.date().isoformat(), first_clock=first.event_time.strftime("%H:%M:%S"),
        duration=int((last.event_time - first.event_time).total_seconds()), events="".join(events),
        signal_count=len(observations), atlas_label=escape(source + " · " + atlas["run_id"]),
        atlas_scope=f"observed {'visit' if total == 1 else 'visits'} across {len(atlas['ports']):,} "
                   f"{'port' if len(atlas['ports']) == 1 else 'ports'}",
        visit_total=f"{total:,}", positions=f'{run["batch"]["input_rows"]:,}',
        source_rows=" and ".join(f"{row.source_row:,}" for row in observations),
        sample_span=visit["observed_span_seconds"] // 60, sample_status=visit["status"].capitalize(),
        sample_rule=sample["confirm_minutes"],
    )
