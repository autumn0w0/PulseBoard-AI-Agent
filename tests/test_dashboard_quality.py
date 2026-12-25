"""Rules that keep meaningless charts and totals off the dashboard (no database needed)."""
import pytest

from pipelines.dashboard import generator
from pipelines.dashboard.kpis import build_kpi_candidates
from pipelines.dashboard.widgets import WidgetError, compile_widget
from pipelines.ingestion.ingest import refine_semantic


def number(name, distinct, lo=1, hi=10**6, **extra):
    return {"name": name, "original_name": name, "dtype": "integer", "semantic": "measure", "null_count": 0,
            "distinct_count": distinct, "min": lo, "max": hi, **extra}


@pytest.mark.parametrize("col, expected", [
    (number("unique_key", 1000), "id"),
    (number("customer_key", 40), "id"),
    (number("row", 1000, 1, 1000), "id"),              # 1, 2, 3 …
    (number("invoice_number", 1000), "id"),
    (number("number", 40), "measure"),                 # repeats, so not an identifier
    (number("population", 1000), "measure"),           # all different, but not a run
    (number("x_coordinate_state_plane", 900), "geo"),
])
def test_numbers_that_must_not_be_added_up(col, expected):
    assert refine_semantic(col, 1000)["semantic"] == expected


CREATED = {"name": "created", "original_name": "Created", "dtype": "datetime", "semantic": "time", "null_count": 0,
           "distinct_count": 900, "min": "2015-01-01T00:00:00", "max": "2015-12-31T23:00:00"}
KEY = refine_semantic(number("unique_key", 1000), 1000)


def cat(name):
    return {"name": name, "original_name": name.title(), "dtype": "text", "semantic": "category", "distinct_count": 5}


COLUMNS = [CREATED, KEY, cat("borough"), cat("city"), cat("status")]


def test_ids_are_never_summed():
    with pytest.raises(WidgetError, match="identifier"):
        compile_widget({"type": "line", "x": "created", "y": "unique_key", "agg": "sum"}, COLUMNS)
    assert compile_widget({"type": "line", "x": "created", "y": "unique_key", "agg": "count_distinct"}, COLUMNS)
    kpis = build_kpi_candidates(COLUMNS, 1000)
    assert not any("unique_key" in k["sql"] for k in kpis)
    latest = next(k for k in kpis if k["kind"] == "latest_change")
    assert "COUNT(*)" in latest["sql"]


def test_hour_and_weekday_charts():
    w = compile_widget({"type": "bar", "x": "created", "x_part": "hour", "agg": "count"}, COLUMNS)
    assert "HH24" in w["sql"] and w["encoding"]["x_type"] == "category" and w["x_part"] == "hour"
    with pytest.raises(WidgetError):
        compile_widget({"type": "bar", "x": "created", "x_part": "minute", "agg": "count"}, COLUMNS)
    with pytest.raises(WidgetError):
        compile_widget({"type": "bar", "x": "created", "x_part": "hour", "agg": "count"}, [{**CREATED, "dtype": "date"}])
    with pytest.raises(WidgetError):
        compile_widget({"type": "line", "x": "created", "x_part": "hour", "agg": "count"}, COLUMNS)


def plan(monkeypatch, charts, data, columns=COLUMNS):
    monkeypatch.setattr(generator, "run_widget", lambda schema, w, timeout_ms=None: {"columns": [], "rows": data[w["x"]]})
    _, made, problems = generator._materialise("p", {"charts": charts}, columns, [])
    return made, problems


def test_lopsided_and_repeated_breakdowns_are_dropped(monkeypatch):
    data = {"status": [["Closed", 993], ["Open", 7]],
            "borough": [["BROOKLYN", 500], ["QUEENS", 300], ["BRONX", 200]],
            "city": [["Brooklyn", 501], ["Astoria", 299], ["Bronx", 200]]}
    made, problems = plan(monkeypatch, [{"type": "pie", "x": "status", "title": "Status"},
                                        {"type": "bar", "x": "borough", "title": "Boroughs"},
                                        {"type": "horizontal_bar", "x": "city", "title": "Cities"}], data)
    assert [w["title"] for w in made] == ["Boroughs"]
    assert "almost everything" in problems[0] and "same as Boroughs" in problems[1]


def test_titles_say_the_real_period(monkeypatch):
    data = {"created": [["2015-01-01", 1], ["2015-02-01", 2]]}
    chart = {"type": "line", "x": "created", "title": "Daily Complaint Trend", "description": "Tracks daily complaints."}
    made, _ = plan(monkeypatch, [chart], data)
    assert made[0]["title"] == "Monthly Complaint Trend"
    assert made[0]["description"] == "Tracks monthly complaints."
    dau = {**cat("dau"), "original_name": "Daily Active Users"}
    made, _ = plan(monkeypatch, [{**chart, "title": "Daily Active Users"}], data, COLUMNS + [dau])
    assert made[0]["title"] == "Daily Active Users"
