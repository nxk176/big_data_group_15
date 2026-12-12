"""Dashboard behaviour through the WSGI interface (SYNTHETIC fixtures, mongomock)."""
import io
import json
import re
from pathlib import Path
from unittest.mock import MagicMock

import mongomock
import pytest

from dashboard.app import make_app
from harbortrace import serving
from scripts import serve_dashboard

FIXTURES = Path(__file__).resolve().parents[2] / "tests/fixtures/serving"


def test_dashboard_refuses_writer_environment_without_reader(monkeypatch, capsys):
    monkeypatch.setenv("HARBORTRACE_MONGO_URI", "mongodb://writer.invalid")
    monkeypatch.delenv("HARBORTRACE_MONGO_READER_URI", raising=False)
    monkeypatch.setattr("sys.argv", ["serve_dashboard.py"])
    connect = MagicMock(side_effect=AssertionError("dashboard attempted the writer URI"))
    monkeypatch.setattr(serving, "connect", connect)
    with pytest.raises(SystemExit) as error:
        serve_dashboard.main()
    assert error.value.code == 2 and "HARBORTRACE_MONGO_READER_URI" in capsys.readouterr().err
    connect.assert_not_called()


@pytest.mark.parametrize(("flags", "expected"), [
    ([], "mongodb://reader.invalid"),
    (["--mongo-uri", "mongodb://explicit.invalid"], "mongodb://explicit.invalid"),
])
def test_dashboard_reader_and_explicit_uri_selection(monkeypatch, flags, expected):
    monkeypatch.setenv("HARBORTRACE_MONGO_URI", "mongodb://writer.invalid")
    monkeypatch.setenv("HARBORTRACE_MONGO_READER_URI", "mongodb://reader.invalid")
    monkeypatch.setenv("HARBORTRACE_DATABASE", "selected_database")
    monkeypatch.setattr("sys.argv", ["serve_dashboard.py", *flags])
    connect = MagicMock()
    monkeypatch.setattr(serving, "connect", connect)
    monkeypatch.setattr(serve_dashboard, "make_server", MagicMock())
    serve_dashboard.main()
    connect.assert_called_once_with(expected, "selected_database", read_only=True)


def call(app, path="/", query="", method="GET", headers=None):
    environ = {"REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": query,
               "wsgi.input": io.BytesIO(), "SERVER_NAME": "test", "SERVER_PORT": "80"}
    environ.update(headers or {})
    captured = {}

    def start_response(status, response_headers):
        captured["status"], captured["headers"] = status, dict(response_headers)
    body = b"".join(app(environ, start_response)).decode()
    return int(captured["status"].split()[0]), captured["headers"], body


@pytest.fixture
def db():
    return mongomock.MongoClient()["dashboard_test"]


@pytest.fixture
def published(db):
    serving.publish(db, serving.load_artifact(FIXTURES / "generation_a"), owner="test")
    return db


def test_empty_state(db):
    app = make_app(db, token="")
    status, headers, body = call(app, "/results")
    assert status == 200 and "No published results yet" in body
    assert "No provisional updates received" in body
    assert headers["X-Content-Type-Options"] == "nosniff"
    status, _, body = call(app, "/api/visits")
    assert status == 200 and json.loads(body)["visits"] == []


def test_page_shows_uncertainty_provenance_and_synthetic_label(published):
    status, _, body = call(make_app(published, token=""), "/results")
    assert status == 200
    assert "SYNTHETIC fixture data" in body
    assert "Entry between (UTC)" in body and "unknown" in body  # censored bound displayed
    assert "left_censored" in body and "visits-v1" in body
    assert "Candidate visits did not meet the confirmation rule" in body
    assert "<svg" in body and "2024-01-01 23:55" in body


def test_time_buckets_fill_gaps_and_sum_ports():
    from dashboard.app import _time_buckets
    rows = [{"hour": "2024-01-01T00:00:00+00:00", "confirmed_count": 2, "port_id": "a"},
            {"hour": "2024-01-01T00:00:00+00:00", "confirmed_count": 1, "port_id": "b"},
            {"hour": "2024-01-01T03:00:00+00:00", "confirmed_count": 1, "port_id": "a"}]
    assert [count for _, count in _time_buckets(rows)] == [3, 0, 0, 1]
    rows.append({"hour": "2024-02-01T00:00:00+00:00", "confirmed_count": 5, "port_id": "a"})
    daily = _time_buckets(rows)
    assert len(daily) == 32 and daily[0][1] == 4 and daily[-1][1] == 5


def test_filters_and_empty_filter_result(published):
    app = make_app(published, token="")
    _, _, body = call(app, "/api/visits", "port=4110&start=2024-01-01&end=2024-01-01")
    data = json.loads(body)
    assert data["total"] >= 1
    assert all(v["port_id"] == "4110" and v["first_inside"].startswith("2024-01-01") for v in data["visits"])
    _, _, body = call(app, "/api/visits", "end=2023-12-31")
    assert json.loads(body)["total"] == 0  # the inclusive end date excludes later days
    _, _, body = call(app, "/", "start=2030-01-01")
    assert "No visits match these filters" in body


def test_invalid_filters_are_rejected_and_input_is_escaped(published):
    app = make_app(published, token="")
    status, _, body = call(app, "/api/visits", "start=not-a-date")
    assert status == 400 and "invalid filter" in body
    status, _, _ = call(app, "/api/visits", "status=confirmed")
    assert status == 400
    status, _, body = call(app, "/", "mmsi=%3Cscript%3Ealert(1)%3C/script%3E")
    assert status == 200 and "<script>" not in body and "&lt;script&gt;" in body


def test_summary_counts_match_reader(published):
    _, _, body = call(make_app(published, token=""), "/api/summary")
    rows = json.loads(body)["by_port_status"]
    manifest = json.loads((FIXTURES / "generation_a/manifest.json").read_text())
    assert sum(r["visits"] for r in rows) == manifest["visit_count"]


def test_batch_replaces_stream_visits_in_api_and_page(db):
    steps = json.loads((FIXTURES / "provisional_updates.json").read_text())["steps"]
    serving.apply_update(db, steps[0]["update"])
    app = make_app(db, token="")
    _, _, body = call(app, "/results")
    assert "Provisional:" in body and "may be revised or removed" in body
    before = json.loads(call(app, "/api/provisional", "limit=1")[2])
    assert before["total"] == 2 and len(before["visits"]) == 1

    serving.publish(db, serving.load_artifact(FIXTURES / "generation_a"), owner="test")
    after = json.loads(call(app, "/api/provisional", "limit=1")[2])
    assert after["total"] == 0 and after["visits"] == []
    assert after["cohorts"] == before["cohorts"]
    assert "No provisional visits" in call(app, "/results")[2]


@pytest.mark.parametrize("path", ["/results", "/api/provisional"])
def test_provisional_request_pins_absence_of_batch(db, monkeypatch, path):
    update = json.loads((FIXTURES / "provisional_updates.json").read_text())["steps"][0]["update"]
    serving.apply_update(db, update)
    app = make_app(db, token="")
    original = app.reader.active_generation
    artifact = serving.load_artifact(FIXTURES / "generation_a")

    def activate_after_pin():
        generation = original()
        if generation is None:
            serving.publish(db, artifact, owner="test")
        return generation

    monkeypatch.setattr(app.reader, "active_generation", activate_after_pin)
    status, _, body = call(app, path)
    assert status == 200
    if path == "/results":
        assert "No published results yet" in body and "Provisional:" in body
    else:
        assert json.loads(body)["total"] == 2


def test_token_protects_everything_except_health(published):
    app = make_app(published, token="s3cret")
    assert call(app)[0] == 401
    assert call(app, headers={"HTTP_AUTHORIZATION": "Bearer wrong"})[0] == 401
    assert call(app, headers={"HTTP_AUTHORIZATION": "Bearer s3cret"})[0] == 200
    assert call(app, "/healthz")[0] == 200
    assert call(app, method="POST", headers={"HTTP_AUTHORIZATION": "Bearer s3cret"})[0] == 405


def test_health_and_metrics_endpoints(published):
    app = make_app(published, token="")
    status, _, body = call(app, "/healthz")
    assert status == 200 and json.loads(body)["status"] == "ok"
    published[serving.VISITS].delete_one({})
    status, _, body = call(app, "/healthz")
    assert status == 503 and json.loads(body)["status"] == "critical"
    status, headers, body = call(app, "/metrics")
    assert status == 200 and "harbortrace_http_requests_total" in body
    assert call(app, "/missing")[0] == 404


def test_one_request_uses_one_generation(published, monkeypatch):
    """Even if the pointer moves mid-request, every section reads the pinned generation."""
    app = make_app(published, token="")
    original = app.reader.summary
    gen_a = serving.load_artifact(FIXTURES / "generation_a")
    gen_b = serving.load_artifact(FIXTURES / "generation_b")
    update = json.loads((FIXTURES / "provisional_updates.json").read_text())["steps"][0]["update"]
    update["visits"] = [v for v in gen_a.visits if v["mmsi"] == "990000002" and v["status"] == "candidate"]
    serving.apply_update(published, update)

    def summary_then_switch(query, generation_id=None):
        result = original(query, generation_id)
        serving.publish(published, gen_b, owner="test")  # pointer switches here
        return result
    monkeypatch.setattr(app.reader, "summary", summary_then_switch)
    _, _, body = call(app, "/results")
    assert f"{gen_a.manifest['visit_count']} visits." in body
    assert "No provisional visits" in body


def test_hourly_api_uses_date_status_and_vessel_filters(published):
    app = make_app(published, token="")
    assert json.loads(call(app, "/api/hourly", "start=2030-01-01")[2]) == []
    assert json.loads(call(app, "/api/hourly", "status=candidate")[2]) == []
    assert json.loads(call(app, "/api/hourly", "mmsi=000000000")[2]) == []
    visit = next(v for v in serving.load_artifact(FIXTURES / "generation_a").visits
                 if v["status"] == "reconciled")
    expected = published[serving.VISITS].count_documents({"mmsi": visit["mmsi"], "status": "reconciled"})
    rows = json.loads(call(app, "/api/hourly", f"mmsi={visit['mmsi']}")[2])
    assert sum(row["confirmed_count"] for row in rows) == expected
    assert all(row["port_id"] == visit["port_id"] for row in rows)


def test_candidate_and_unknown_vessel_pages_have_no_unfiltered_chart(published):
    app = make_app(published, token="")
    for query in ("status=candidate", "mmsi=000000000"):
        status, _, body = call(app, query=query)
        assert status == 200
        assert "No reconciled hourly aggregates" in body
        assert "<svg" not in body


def test_port_choices_are_pinned_to_page_generation(published, monkeypatch):
    app = make_app(published, token="")
    original = app.reader.active_generation
    artifact = serving.load_artifact(FIXTURES / "generation_b")
    switched = False

    def generation_then_switch():
        nonlocal switched
        result = original()
        if not switched:
            switched = True
            serving.publish(published, artifact, owner="test")
            published[serving.VISITS].update_many({"generation_id": artifact.generation_id},
                                                {"$set": {"port_id": "new-port"}})
        return result

    monkeypatch.setattr(app.reader, "active_generation", generation_then_switch)
    _, _, body = call(app, "/results")
    assert "value='4110'" in body and "value='4120'" in body
    assert "new-port" not in body


def test_many_port_summary_is_not_limited_to_displayed_visits(db, tmp_path):
    from harbortrace.contracts import digest

    base = next(v for v in serving.load_artifact(FIXTURES / "generation_a").visits
                if v["status"] == "reconciled")
    rows = []
    for index in range(205):
        row = {**base, "port_id": f"SYN{index:04d}"}
        row["visit_id"] = digest(row["mmsi"], row["port_id"], row["first_inside"], row["rule_version"])
        rows.append(row)
    path = serving.write_artifact(tmp_path / "many-ports", rows, run_id="synthetic-205-ports",
                                  rule_version=base["rule_version"], synthetic=True,
                                  created_at="2026-11-20T00:00:00+00:00")
    serving.publish(db, serving.load_artifact(path), owner="test")
    app = make_app(db, token="")
    visits = json.loads(call(app, "/api/visits")[2])
    assert visits["total"] == 205 and len(visits["visits"]) == 200 and visits["truncated"] is True
    summary = json.loads(call(app, "/api/summary")[2])
    assert sum(row["visits"] for row in summary["by_port_status"]) == 205
    assert len(summary["by_port_status"]) == 205
    assert len(station_data(call(app)[2])["atlas"]["ports"]) == 205
    assert "value='SYN0204'" in call(app, "/results")[2]
    assert json.loads(call(app, "/api/visits", "port=SYN0204")[2])["total"] == 1


def station_data(body):
    match = re.search(r'<script type="application/json" id="station-data">(.*?)</script>', body, re.S)
    assert match, "The dashboard landing page must include its pinned replay and port data"
    return json.loads(match[1])


def test_station_opens_the_detailed_map_with_the_recorded_demo(db):
    status, headers, body = call(make_app(db, token=""))
    assert status == 200
    data = station_data(body)
    assert 'id="harbor-map"' in body and 'href="/results"' in body
    assert 'data-mapstyle' not in body and '>Pixel<' not in body
    assert "script-src 'self'" in headers["Content-Security-Policy"]
    atlas = data["atlas"]
    assert atlas["source"] == "archive" and atlas["date"] == "2024-01-01"
    assert len(atlas["ports"]) == 204
    assert sum(port["reconciled"] for port in atlas["ports"]) == 16752
    assert sum(port["candidate"] for port in atlas["ports"]) == 3735
    excerpt = FIXTURES.parent / "real_ais_excerpt.jsonl"
    observations = [json.loads(line) for line in excerpt.read_text().splitlines()]
    assert data["replay"]["mmsi"] == observations[0]["mmsi"]
    assert data["replay"]["samples"] == [
        {"time": row["event_time"], "lat": row["latitude"], "lon": row["longitude"]}
        for row in observations
    ]


def test_station_reads_the_published_generation_even_if_the_pointer_moves(published, monkeypatch):
    app = make_app(published, token="")
    original = app.reader.summary
    generation_a = serving.load_artifact(FIXTURES / "generation_a")
    generation_b = serving.load_artifact(FIXTURES / "generation_b")

    def publish_before_summary(query, generation_id):
        serving.publish(published, generation_b, owner="test")
        return original(query, generation_id)

    monkeypatch.setattr(app.reader, "summary", publish_before_summary)
    atlas = station_data(call(app)[2])["atlas"]
    assert atlas["source"] == "published" and atlas["synthetic"] is True
    assert atlas["run_id"] == generation_a.manifest["run_id"]
    assert len(atlas["ports"]) == 2
    assert sum(p["candidate"] + p["reconciled"] for p in atlas["ports"]) == len(generation_a.visits)


def test_station_assets_are_local_and_use_the_dashboard_access_rules(db):
    app = make_app(db, token="demo-access")
    auth = {"HTTP_AUTHORIZATION": "Bearer demo-access"}
    for path, content_type in [("/assets/station.css", "text/css"), ("/assets/station.js", "text/javascript"),
                               ("/assets/chart.js", "text/javascript"), ("/assets/pipeline.css", "text/css"),
                               ("/assets/pipeline.js", "text/javascript")]:
        assert call(app, path)[0] == 401
        status, headers, content = call(app, path, headers=auth)
        assert status == 200 and headers["Content-Type"].startswith(content_type) and content
    assert call(app, "/assets/private.txt", headers=auth)[0] == 404


def test_pipeline_opens_in_english_and_keeps_historical_runs_separate(published):
    status, _, body = call(make_app(published, token=""))
    assert status == 200 and '<html lang="en">' in body
    assert 'href="#pipeline"' in body and "7,293,107" in body and "20,487" in body
    data = station_data(body)
    assert data["atlas"]["synthetic"] and len(data["atlas"]["ports"]) == 2
    study = data["pipeline"]["late_arrivals"]
    assert study["replay_messages"] == 236213
    assert [(r["minutes"], r["dropped"], r["peak_buffered"]) for r in study["cases"]] == [
        (5, 3945, 6267), (10, 3199, 7172), (30, 0, 10748), (60, 0, 16179)]
    assert "Recorded all-ports run" in body and "Published fixture" in body


def test_sample_visit_uses_the_replay_observations_and_the_engine_rule(published):
    app = make_app(published, token="")
    before = call(app, "/api/generation")[2]
    for minutes, expected in [(10, "reconciled"), (18, "reconciled"), (19, "candidate")]:
        status, _, body = call(app, "/api/sample-visit", f"confirm_minutes={minutes}")
        assert status == 200
        data = json.loads(body)
        visit = data["visit"]
        assert data["confirm_minutes"] == minutes and visit["status"] == expected
        assert (visit["mmsi"], visit["port_id"], visit["observed_span_seconds"]) == ("367721190", "4120", 1080)
        assert visit["possible_entry_after"] is None and visit["possible_exit_by"] is None
        source = [json.loads(line) for line in (FIXTURES.parent / "real_ais_excerpt.jsonl").read_text().splitlines()]
        assert visit["source_record_ids"] == [row["source_record_id"] for row in source]
    assert call(app, "/api/generation")[2] == before


def test_sample_visit_validates_the_threshold_and_requires_dashboard_access(db):
    app = make_app(db, token="station")
    path = "/api/sample-visit"
    auth = {"HTTP_AUTHORIZATION": "Bearer station"}
    assert call(app, path)[0] == 401
    for value in ("later", "0", "31", "1.5"):
        assert call(app, path, f"confirm_minutes={value}", headers=auth)[0] == 400
    assert json.loads(call(app, path, headers=auth)[2])["confirm_minutes"] == 10


def test_spark_query_is_optional_and_read_only(db):
    app = make_app(db, token="demo")
    auth = {"HTTP_AUTHORIZATION": "Bearer demo"}
    path = "/api/spark/ports"
    assert call(app, path)[0] == 401
    assert call(app, path, headers=auth)[0] == 503
    assert call(app, path, method="POST", headers=auth)[0] == 405


def test_open_browser_connection_does_not_block_other_requests(db):
    import socket
    from threading import Thread
    from urllib.request import urlopen
    from wsgiref.simple_server import make_server

    from scripts.serve_dashboard import DashboardServer, QuietHandler

    with make_server("127.0.0.1", 0, make_app(db, token=""),
                     server_class=DashboardServer, handler_class=QuietHandler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with socket.create_connection(server.server_address, timeout=3):
                with urlopen(f"http://127.0.0.1:{server.server_port}/api/pipeline", timeout=3) as result:
                    assert json.load(result)["output"]["visits"] == 20487
        finally:
            server.shutdown()
            worker.join()


def test_quality_lab_page_and_scenarios():
    app = make_app(mongomock.MongoClient().harbortrace)
    status, headers, body = call(app, "/quality")
    assert status == 200 and "Data quality lab" in body and "/assets/quality.js" in body
    for asset in ("quality.js", "quality.css"):
        assert call(app, f"/assets/{asset}")[0] == 200
    status, _, body = call(app, "/api/scenarios")
    listed = json.loads(body)["scenarios"]
    assert status == 200 and len(listed) >= 15 and all(item["expected_met"] for item in listed)
    status, _, body = call(app, "/api/scenarios/signal_gap")
    result = json.loads(body)
    assert status == 200 and result["expected_met"] and len(result["visits"]) == 2
    status, _, body = call(app, "/api/scenarios/pass_through", "confirm_minutes=5")
    assert status == 200 and json.loads(body)["visits"][0]["status"] == "reconciled"
    assert call(app, "/api/scenarios/pass_through", "confirm_minutes=99")[0] == 400
    assert call(app, "/api/scenarios/nope")[0] == 404
