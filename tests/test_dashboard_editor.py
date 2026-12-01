"""Dashboard editor: ops on a saved spec (no database needed)."""
import pytest

from pipelines.dashboard.editor import (
    EditError,
    apply_ops_to_spec,
    compatible_types,
    flow_layout,
    parse_color,
)
from pipelines.dashboard.widgets import compile_widget

COLUMNS = [
    {"name": "name", "original_name": "Name", "dtype": "string", "semantic": "label", "distinct_count": 800},
    {"name": "type_1", "original_name": "Type 1", "dtype": "string", "semantic": "category", "distinct_count": 18},
    {"name": "generation", "original_name": "Generation", "dtype": "integer", "semantic": "category", "distinct_count": 6},
    {"name": "attack", "original_name": "Attack", "dtype": "integer", "semantic": "measure"},
    {"name": "defense", "original_name": "Defense", "dtype": "integer", "semantic": "measure"},
    {"name": "caught_on", "original_name": "Caught on", "dtype": "datetime", "semantic": "time",
     "min": "2020-01-01", "max": "2024-12-31"},
]


def no_db(sql):
    raise AssertionError("generated widgets must not need the database")


def make_spec():
    charts = [
        compile_widget({"type": "bar", "x": "type_1", "agg": "count", "title": "Pokémon Count by Primary Type"}, COLUMNS),
        compile_widget({"type": "line", "x": "caught_on", "agg": "count", "title": "Catches over time"}, COLUMNS),
        compile_widget({"type": "scatter", "x": "attack", "y": "defense", "title": "Attack vs Defense"}, COLUMNS),
        compile_widget({"type": "horizontal_bar", "x": "name", "y": "attack", "agg": "max", "title": "Top attackers"}, COLUMNS),
    ]
    for i, c in enumerate(charts, 1):
        c["id"] = f"w{i}"
    kpis = [{"id": "k1", "type": "kpi", "title": "Pokémon", "sql": "SELECT 1 AS value", "format": "number"},
            {"id": "k2", "type": "kpi", "title": "Avg attack", "sql": "SELECT 2 AS value", "format": "number"}]
    return {"version": 1, "generated_by": "llm", "widgets": kpis + charts, "skipped": []}


def by_id(spec, wid):
    return next(w for w in spec["widgets"] if w["id"] == wid)


def edit(spec, *ops):
    return apply_ops_to_spec(spec, list(ops), COLUMNS, no_db)


# --- type ---------------------------------------------------------------
def test_bar_to_pie_by_title():
    new, changes = edit(make_spec(), {"op": "set_type", "widget": "primary type", "type": "pie"})
    w = by_id(new, "w1")
    assert w["type"] == "pie" and w["title"] == "Pokémon Count by Primary Type"
    assert "SELECT" in w["sql"] and w["limit"] == 8
    assert "pie chart" in changes[0]


def test_type_aliases_and_keep_style():
    spec, _ = edit(make_spec(), {"op": "set_color", "widget": "w1", "color": "green"})
    new, _ = edit(spec, {"op": "set_type", "widget": "w1", "type": "donut"})
    assert by_id(new, "w1")["type"] == "pie"
    assert by_id(new, "w1")["style"]["color"] == "#16a34a"


def test_incompatible_type_is_rejected():
    with pytest.raises(EditError, match="can't be shown as a line chart"):
        edit(make_spec(), {"op": "set_type", "widget": "w1", "type": "line"})
    with pytest.raises(EditError, match="KPI"):
        edit(make_spec(), {"op": "set_type", "widget": "k1", "type": "bar"})


def test_compatible_types():
    spec = make_spec()
    assert {"pie", "horizontal_bar", "table"} <= set(compatible_types(by_id(spec, "w1"), COLUMNS))
    assert "line" not in compatible_types(by_id(spec, "w1"), COLUMNS)
    assert {"area", "bar"} <= set(compatible_types(by_id(spec, "w2"), COLUMNS))
    assert compatible_types(by_id(spec, "k1"), COLUMNS) == []


def test_chat_widget_retype_uses_query():
    spec = make_spec()
    spec["widgets"].append({"id": "c1", "type": "bar", "source": "chat", "kind": "chat", "title": "By gen",
                            "sql": "SELECT generation AS label, COUNT(*) AS value FROM data GROUP BY 1",
                            "encoding": {"x": "label", "y": "value", "format": "number", "x_type": "category"}})
    calls = []

    def run(sql):
        calls.append(sql)
        return {"columns": ["label", "value"], "rows": [[1, 151], [2, 100]], "truncated": False}

    new, _ = apply_ops_to_spec(spec, [{"op": "set_type", "widget": "c1", "type": "pie"}], COLUMNS, run)
    w = by_id(new, "c1")
    assert w["type"] == "pie" and w["source"] == "chat" and "data" not in w and calls


# --- colour / theme -----------------------------------------------------
@pytest.mark.parametrize("raw,out", [("#10B981", "#10b981"), ("0f0", "#00ff00"), ("green", "#16a34a"),
                                     ("dark green", "#0e6930"), ("Light-Blue", "#87a9f4"), (None, None),
                                     ("default", None)])
def test_parse_color(raw, out):
    assert parse_color(raw) == out


def test_bad_color():
    with pytest.raises(EditError, match="colour"):
        edit(make_spec(), {"op": "set_color", "widget": "w1", "color": "sparkly"})


def test_reset_color_and_palette():
    spec, _ = edit(make_spec(), {"op": "set_color", "widget": "w1", "color": "red"},
                   {"op": "set_palette", "palette": "ocean"})
    assert spec["theme"] == {"palette": "ocean"}
    spec, _ = edit(spec, {"op": "set_color", "widget": "w1", "color": None})
    assert "style" not in by_id(spec, "w1")
    with pytest.raises(EditError, match="Themes"):
        edit(spec, {"op": "set_palette", "palette": "neon"})


# --- layout -------------------------------------------------------------
def chart_order(spec):
    return [w["id"] for w in spec["widgets"] if w["type"] != "kpi"]


def test_move_switches_to_manual_and_keeps_order():
    spec, _ = edit(make_spec(), {"op": "move", "widget": "w3", "to": "top"})
    assert spec["layout_mode"] == "manual"
    assert chart_order(spec)[0] == "w3"
    first = by_id(spec, "w3")["layout"]
    assert first["x"] == 0 and first["y"] == 1
    spec, _ = edit(spec, {"op": "move", "widget": "w1", "after": "w3"})
    assert chart_order(spec)[:2] == ["w3", "w1"]
    spec, _ = edit(spec, {"op": "move", "widget": "w3", "to": "down"})
    assert chart_order(spec)[:2] == ["w1", "w3"]


def test_kpis_stay_in_their_row():
    spec, _ = edit(make_spec(), {"op": "move", "widget": "k2", "to": "top"})
    assert [w["id"] for w in spec["widgets"][:2]] == ["k2", "k1"]
    with pytest.raises(EditError, match="KPI"):
        edit(make_spec(), {"op": "move", "widget": "k1", "before": "w1"})


def test_resize_and_no_holes():
    spec, _ = edit(make_spec(), {"op": "resize", "widget": "w1", "width": "full"})
    w1 = by_id(spec, "w1")["layout"]
    assert w1["w"] == 12 and w1["picked_w"] == 12
    for row in {w["layout"]["y"] for w in spec["widgets"] if w["type"] != "kpi"}:
        assert sum(w["layout"]["w"] for w in spec["widgets"] if w["type"] != "kpi" and w["layout"]["y"] == row) == 12
    with pytest.raises(EditError):
        edit(make_spec(), {"op": "resize", "widget": "k1", "width": 6})


def test_flow_layout_shares_spare_space():
    ws = [{"type": "bar", "layout": {"w": 4}}, {"type": "bar", "layout": {"w": 4}}]
    flow_layout(ws)
    assert [w["layout"]["w"] for w in ws] == [6, 6]


# --- remove / undo / errors --------------------------------------------
def test_remove_then_undo():
    spec = make_spec()
    spec, _ = edit(spec, {"op": "remove", "widget": "w2"})
    assert "w2" not in chart_order(spec) and len(spec["undo"]) == 1
    spec, changes = edit(spec, {"op": "undo"})
    assert "w2" in chart_order(spec) and spec["undo"] == [] and "Undid" in changes[0]
    with pytest.raises(EditError, match="nothing to undo"):
        edit(spec, {"op": "undo"})


def test_ops_are_all_or_nothing():
    spec = make_spec()
    with pytest.raises(EditError):
        edit(spec, {"op": "set_type", "widget": "w1", "type": "pie"}, {"op": "rename", "widget": "nope", "title": "x"})
    assert by_id(spec, "w1")["type"] == "bar"  # input untouched


def test_ambiguous_title():
    with pytest.raises(EditError, match="More than one"):
        edit(make_spec(), {"op": "rename", "widget": "t", "title": "x"})


def test_undo_stack_is_capped():
    spec = make_spec()
    for i in range(15):
        spec, _ = edit(spec, {"op": "rename", "widget": "w1", "title": f"T{i}"})
    assert len(spec["undo"]) == 10
    assert all("undo" not in snap for snap in spec["undo"])
