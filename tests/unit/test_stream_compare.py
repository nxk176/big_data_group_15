"""Classes of stream-against-batch differences: a difference is explained only by its own rule."""
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

from engine_stream import compare  # noqa: E402

WATERMARK = datetime(2024, 1, 1, 23, 49, 59, tzinfo=timezone.utc)


def batch_visit(**changes) -> dict:
    visit = {"visit_id": "v1", "mmsi": "123456789", "port_id": "4120", "rule_version": "visits-v1",
             "first_inside": "2024-01-01T20:00:00+00:00", "possible_entry_after": "2024-01-01T19:59:00+00:00",
             "possible_entry_by": "2024-01-01T20:00:00+00:00", "left_censored": False,
             "last_inside": "2024-01-01T23:55:00+00:00", "possible_exit_after": None, "possible_exit_by": None,
             "right_censored": True, "observation_count": 40, "observed_span_seconds": 14100,
             "maximum_gap_seconds": 600, "quality_flags": [], "status": "reconciled",
             "source_digest": "b", "source_record_count": 40, "source_record_ids": []}
    visit.update(changes)
    return visit


def stream_visit(**changes) -> dict:
    visit = batch_visit(last_inside="2024-01-01T23:40:00+00:00", observation_count=37,
                        observed_span_seconds=13200, source_digest="s", source_record_count=37)
    visit.update(changes)
    return visit


def test_identical_visit():
    assert compare({"v1": batch_visit()}, {"v1": batch_visit()}, WATERMARK) == {
        "identical": 1, "stream_only_UNEXPLAINED": 0}


def test_later_observations_explain_only_the_fields_they_change():
    result = compare({"v1": stream_visit()}, {"v1": batch_visit()}, WATERMARK)
    assert result["batch_has_observations_after_watermark"] == 1


def test_a_changed_entry_is_not_explained_by_later_observations():
    view = {"v1": stream_visit(possible_entry_after="2024-01-01T19:50:00+00:00")}
    result = compare(view, {"v1": batch_visit()}, WATERMARK)
    assert result == {"differs_UNEXPLAINED": 1, "stream_only_UNEXPLAINED": 0}


def test_more_observations_in_the_stream_are_not_explained():
    view = {"v1": stream_visit(observation_count=45)}
    result = compare(view, {"v1": batch_visit()}, WATERMARK)
    assert result["differs_UNEXPLAINED"] == 1


def test_batch_visit_missing_from_stream():
    late_start = batch_visit(first_inside="2024-01-01T23:52:00+00:00")
    early_start = batch_visit(visit_id="v2")
    result = compare({}, {"v1": late_start, "v2": early_start}, WATERMARK)
    assert result == {"batch_only_after_watermark": 1, "batch_only_UNEXPLAINED": 1, "stream_only_UNEXPLAINED": 0}
