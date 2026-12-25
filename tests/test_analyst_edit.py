"""Chat → dashboard edit flow (LLM and database mocked)."""
from pipelines.analyst import agent
from pipelines.dashboard.editor import EditError

CTX = {"id": "p1", "name": "Pokemon", "domain": "games", "schema": "p_000000000000", "row_count": 3,
       "columns": [], "dashboard": {"widgets": []}}


def setup(monkeypatch, plans, apply):
    calls = {"plans": [], "applied": []}

    def fake_plan(ctx, question, history, sample, **kw):
        calls["plans"].append(kw)
        return plans.pop(0)

    def fake_apply(pid, ops):
        calls["applied"].append(ops)
        return apply(ops)

    monkeypatch.setattr(agent, "_plan", fake_plan)
    monkeypatch.setattr(agent, "apply_ops", fake_apply)
    monkeypatch.setattr(agent, "_sample_rows", lambda *a: "")
    return calls


def test_edit_applied(monkeypatch):
    ops = [{"op": "set_type", "widget": "w1", "type": "pie"}]
    calls = setup(monkeypatch, [{"kind": "edit", "ops": ops}],
                  lambda o: {"changes": ["Changed “Types” from a bar chart to a pie chart"], "can_undo": True})
    plan, sql, result, error = agent._run_with_retries(CTX, "make it a pie", [])
    assert plan["applied"]["ops"] == ops and sql is None and error is None
    assert calls["applied"] == [ops]


def test_rejected_edit_is_fed_back(monkeypatch):
    bad = [{"op": "set_type", "widget": "w9", "type": "pie"}]
    good = [{"op": "set_type", "widget": "w1", "type": "pie"}]

    def apply(ops):
        if ops == bad:
            raise EditError("There's no widget 'w9' on the dashboard")
        return {"changes": ["ok"], "can_undo": True}

    calls = setup(monkeypatch, [{"kind": "edit", "ops": bad}, {"kind": "edit", "ops": good}], apply)
    plan, _, _, error = agent._run_with_retries(CTX, "pie please", [])
    assert plan["applied"]["ops"] == good and error is None
    assert calls["plans"][1]["previous_ops"] == bad and "w9" in calls["plans"][1]["error"]


def test_nothing_to_undo_stops_early(monkeypatch):
    def apply(ops):
        raise EditError("There's nothing to undo")

    calls = setup(monkeypatch, [{"kind": "edit", "ops": [{"op": "undo"}]}] * 3, apply)
    plan, sql, _, error = agent._run_with_retries(CTX, "undo", [])
    assert plan["kind"] == "edit" and "nothing to undo" in error and len(calls["plans"]) == 1


def test_no_dashboard(monkeypatch):
    calls = setup(monkeypatch, [{"kind": "edit", "ops": [{"op": "undo"}]}], lambda o: None)
    _, _, _, error = agent._run_with_retries({**CTX, "dashboard": None}, "undo", [])
    assert "no dashboard" in error.lower() and calls["applied"] == []


# --- partial results ---------------------------------------------------------
def test_default_limit_is_dropped_for_hours_but_not_for_rankings():
    from pipelines.analyst.agent import _whole_cycle

    hours = "SELECT EXTRACT(HOUR FROM created) AS label, COUNT(*) AS value FROM data GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
    assert "LIMIT" not in _whole_cycle(hours, "Which hour has the most complaints?")
    assert _whole_cycle(hours, "Top 10 hours by complaints") == hours
    named = "SELECT to_char(created, 'HH24:00') AS label, COUNT(*) AS value FROM data GROUP BY 1 ORDER BY 1 LIMIT 10"
    assert "LIMIT" not in _whole_cycle(named, "complaints by hour")
    winner = hours.replace("LIMIT 10", "LIMIT 1")
    assert _whole_cycle(winner, "Which hour has the most complaints?") == winner
    cities = "SELECT city AS label, COUNT(*) AS value FROM data WHERE EXTRACT(HOUR FROM created) = 9 GROUP BY 1 LIMIT 10"
    assert _whole_cycle(cities, "Which city is busiest in the morning?") == cities


def test_a_reached_limit_is_reported():
    from pipelines.analyst.agent import _hit_limit

    sql = "SELECT city, COUNT(*) FROM data GROUP BY 1 LIMIT 10"
    assert _hit_limit(sql, 10) == 10
    assert _hit_limit(sql, 6) is None
    assert _hit_limit("SELECT city FROM data", 10) is None
