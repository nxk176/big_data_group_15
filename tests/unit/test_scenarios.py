import pytest

from harbortrace import scenarios


@pytest.mark.parametrize("scenario", scenarios.SCENARIOS, ids=lambda s: s["id"])
def test_scenario_meets_expected_outcome(scenario):
    result = scenarios.run(scenario)
    assert scenarios.check(scenario, result) == []
    accounting = result["accounting"]
    assert accounting["accounted_rows"] == accounting["source_rows"] == len(scenario["rows"])
    assert all("fate" in row for row in result["rows"])


def test_catalogue_explains_every_scenario():
    ids = [item["id"] for item in scenarios.catalogue()]
    assert len(ids) == len(set(ids)) >= 15
    for item in scenarios.catalogue():
        assert item["problem"] and item["decision"] and item["why"] and item["options"]


def test_lab_rule_changes_the_outcome():
    # 5 minutes inside: a candidate under the 10-minute rule, confirmed under a 5-minute rule.
    assert scenarios.evaluate("pass_through")["visits"][0]["status"] == "candidate"
    relaxed = scenarios.evaluate("pass_through", 5)
    assert relaxed["visits"][0]["status"] == "reconciled"
    assert relaxed["expected_met"] is None


def test_spike_reports_implied_speed():
    rows = scenarios.evaluate("position_spike")["rows"]
    assert max(row.get("implied_knots", 0) for row in rows) > 100


def test_unknown_scenario():
    with pytest.raises(KeyError):
        scenarios.evaluate("nope")
