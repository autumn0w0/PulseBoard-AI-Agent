"""
Dashboard personalisation: change a chart's type, colour, size, position or title,
the dashboard colour theme, remove widgets, and undo.

Everything goes through `apply_ops(project_id, ops)` — the dashboard UI (menus,
drag & drop) and the analyst chat ("make the type chart a pie") send the same ops:

    {"op": "set_type",    "widget": "w3", "type": "pie"}
    {"op": "set_color",   "widget": "w3", "color": "#10b981" | "green" | null}   # null = theme colour
    {"op": "set_palette", "palette": "ocean"}                                    # whole dashboard
    {"op": "rename",      "widget": "w3", "title": "Pokémon per type"}
    {"op": "move",        "widget": "w3", "to": "top" | "bottom" | "up" | "down"}
    {"op": "move",        "widget": "w3", "before": "w1"}   /  "after": "w1"
    {"op": "resize",      "widget": "w3", "width": "small" | "medium" | "large" | "full" | 3..12}
    {"op": "remove",      "widget": "w3"}
    {"op": "undo"}                                            # must be on its own

One call = one undo step, all-or-nothing (any bad op → EditError, nothing saved).

Layout: generated dashboards are auto-arranged ("bento", generator.layout_widgets).
The first move/resize switches the dashboard to layout_mode = "manual": widgets keep
the order and widths the user chose and are packed row by row (flow_layout).
"""
import copy
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy.orm.attributes import flag_modified

from helpers.database.pg_models import Project
from helpers.database.postgres import get_session
from helpers.logger import get_logger
from pipelines.dashboard.generator import CHART_H, GRID_COLUMNS, layout_widgets
from pipelines.dashboard.widgets import CHART_TYPES, WidgetError, compile_widget

logger = get_logger(__name__)

UNDO_LIMIT = 10

# The first colour of a palette is the main bar/line colour; the rest are series / pie slices.
PALETTES: Dict[str, List[str]] = {
    "default": ["#6366f1", "#0ea5e9", "#10b981", "#f59e0b", "#ef4444", "#8b5cf6", "#14b8a6", "#f97316", "#64748b", "#ec4899"],
    "ocean":   ["#0284c7", "#06b6d4", "#3b82f6", "#14b8a6", "#1e40af", "#38bdf8", "#0e7490", "#93c5fd", "#155e75", "#67e8f9"],
    "forest":  ["#16a34a", "#65a30d", "#0d9488", "#ca8a04", "#15803d", "#84cc16", "#047857", "#a3e635", "#3f6212", "#86efac"],
    "sunset":  ["#f97316", "#ef4444", "#f59e0b", "#ec4899", "#dc2626", "#fb923c", "#e11d48", "#fbbf24", "#be123c", "#fdba74"],
    "berry":   ["#8b5cf6", "#d946ef", "#ec4899", "#6366f1", "#a855f7", "#f472b6", "#7c3aed", "#c026d3", "#e879f9", "#4f46e5"],
    "vivid":   ["#2563eb", "#e11d48", "#16a34a", "#f59e0b", "#9333ea", "#0891b2", "#ea580c", "#db2777", "#4f46e5", "#65a30d"],
    "mono":    ["#475569", "#94a3b8", "#64748b", "#cbd5e1", "#334155", "#78716c", "#a8a29e", "#57534e", "#9ca3af", "#6b7280"],
}

COLOR_NAMES = {
    "red": "#ef4444", "orange": "#f97316", "amber": "#f59e0b", "yellow": "#eab308", "lime": "#84cc16",
    "green": "#16a34a", "emerald": "#10b981", "teal": "#14b8a6", "cyan": "#06b6d4", "sky": "#0ea5e9",
    "blue": "#2563eb", "navy": "#1e3a8a", "indigo": "#6366f1", "violet": "#8b5cf6", "purple": "#9333ea",
    "magenta": "#d946ef", "pink": "#ec4899", "rose": "#f43f5e", "brown": "#92400e", "gold": "#ca8a04",
    "grey": "#64748b", "gray": "#64748b", "black": "#1f2937", "slate": "#475569", "maroon": "#9f1239",
}

WIDTHS = {"small": 4, "medium": 6, "large": 8, "full": 12}
TYPE_NAMES = {"bar": "a bar chart", "horizontal_bar": "a ranking (horizontal bars)", "pie": "a pie chart",
              "line": "a line chart", "area": "an area chart", "scatter": "a scatter plot",
              "histogram": "a histogram", "heatmap": "a heatmap", "map": "a map", "table": "a table"}

# chat widgets carry their own SQL with fixed column aliases (see analyst_sql.jinja)
_CHAT_FAMILY = {"bar": "label", "horizontal_bar": "label", "pie": "label", "line": "period", "area": "period"}


class EditError(ValueError):
    """An edit that can't be applied — the message is shown to the user."""


# ---------------------------------------------------------------------------
# Layout
# ---------------------------------------------------------------------------
def flow_layout(widgets: List[Dict[str, Any]]) -> None:
    """
    Manual layout: KPIs first (in their order), then charts row by row in list order,
    each with the width the user picked. A row's leftover space is shared out so there
    are no holes. Re-orders the list in place (KPIs first) and sets x, y, w, h.
    """
    kpis = [w for w in widgets if w["type"] == "kpi"]
    charts = [w for w in widgets if w["type"] != "kpi"]
    y = 0
    if kpis:
        width = max(1, GRID_COLUMNS // len(kpis))
        for i, w in enumerate(kpis):
            w["layout"] = {"x": min(i * width, GRID_COLUMNS - 1), "y": 0, "w": width, "h": 1}
        y = 1
    rows: List[List[Tuple[Dict[str, Any], int]]] = []
    for w in charts:
        width = _clamp_width((w.get("layout") or {}).get("w") or 6)
        if not rows or sum(c for _, c in rows[-1]) + width > GRID_COLUMNS:
            rows.append([])
        rows[-1].append((w, width))
    for row in rows:
        widths = [c for _, c in row]
        spare = GRID_COLUMNS - sum(widths)
        if spare:
            if len(set(widths)) == 1:
                widths = [GRID_COLUMNS // len(row)] * len(row)
                widths[-1] += GRID_COLUMNS - sum(widths)
            else:
                widths[widths.index(max(widths))] += spare
        x = 0
        for (w, picked), width in zip(row, widths):
            # remember what the user picked; "w" is what fits
            w["layout"] = {"x": x, "y": y, "w": width, "h": CHART_H, "picked_w": picked}
            x += width
        y += CHART_H
    widgets[:] = kpis + charts


def arrange(spec: Dict[str, Any]) -> None:
    """Lay out spec["widgets"] in place with the dashboard's layout mode."""
    widgets = spec.get("widgets", [])
    if spec.get("layout_mode") == "manual":
        for w in widgets:  # pack using the width the user chose, not last time's stretched one
            L = w.get("layout") or {}
            if L.get("picked_w"):
                w["layout"] = {**L, "w": L["picked_w"]}
        flow_layout(widgets)
    else:
        layout_widgets(widgets)


def _clamp_width(w: Any) -> int:
    try:
        return max(3, min(GRID_COLUMNS, int(w)))
    except (TypeError, ValueError):
        return 6


def _to_manual(spec: Dict[str, Any]) -> None:
    """Freeze the current auto layout (order + widths) so the user's change starts from what they see."""
    if spec.get("layout_mode") != "manual":
        layout_widgets(spec["widgets"])
        for w in spec["widgets"]:
            w["layout"]["picked_w"] = w["layout"]["w"]
        spec["layout_mode"] = "manual"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def parse_color(value: Any) -> Optional[str]:
    """'#0f0', '#10b981', 'green', 'Dark green' → '#rrggbb'; None/'default'/'reset' → None."""
    if value is None:
        return None
    s = str(value).strip().lower()
    if s in ("", "default", "reset", "none", "theme", "auto"):
        return None
    if re.fullmatch(r"#?[0-9a-f]{6}", s):
        return "#" + s.lstrip("#")
    if re.fullmatch(r"#?[0-9a-f]{3}", s):
        return "#" + "".join(ch * 2 for ch in s.lstrip("#"))
    m = re.fullmatch(r"(dark|light|bright|deep|pale)?[\s-]*([a-z]+)", s)
    if not m:
        raise EditError(f"I don't know the colour {value!r} — use a name like green or a hex code like #10b981")
    shade, s = m.group(1), m.group(2)
    if s not in COLOR_NAMES:
        raise EditError(f"I don't know the colour {value!r} — use a name like green or a hex code like #10b981")
    return _shade(COLOR_NAMES[s], shade)


def _shade(hex_color: str, shade: Optional[str]) -> str:
    if shade not in ("dark", "deep", "light", "pale", "bright"):
        return hex_color
    r, g, b = (int(hex_color[i:i + 2], 16) for i in (1, 3, 5))
    if shade in ("dark", "deep"):
        r, g, b = (int(c * 0.65) for c in (r, g, b))
    elif shade in ("light", "pale"):
        r, g, b = (int(c + (255 - c) * 0.45) for c in (r, g, b))
    return f"#{r:02x}{g:02x}{b:02x}"


def palette_colors(spec: Dict[str, Any]) -> List[str]:
    return PALETTES.get((spec.get("theme") or {}).get("palette") or "default", PALETTES["default"])


def _find(widgets: List[Dict[str, Any]], ref: Any) -> Dict[str, Any]:
    """Widget by id, or by exact / unique partial title (the chat may pass either)."""
    ref = str(ref or "").strip()
    for w in widgets:
        if w.get("id") == ref:
            return w
    low = ref.lower()
    exact = [w for w in widgets if str(w.get("title", "")).lower() == low]
    if len(exact) == 1:
        return exact[0]
    part = [w for w in widgets if low and low in str(w.get("title", "")).lower()]
    if len(part) == 1:
        return part[0]
    if len(part) > 1:
        raise EditError(f"More than one widget matches {ref!r}: " + ", ".join(f"“{w['title']}”" for w in part[:4]))
    raise EditError(f"There's no widget {ref!r} on the dashboard")


def _label(w: Dict[str, Any]) -> str:
    return f"“{w.get('title') or w.get('id')}”"


def compatible_types(w: Dict[str, Any], columns: List[Dict[str, Any]],
                     result_columns: Optional[List[str]] = None) -> List[str]:
    """Chart types this widget can switch to (used for the menu and to guide the chat)."""
    if w.get("type") == "kpi":
        return []
    if w.get("source") == "chat":
        cols = set(result_columns or [])
        x_time = (w.get("encoding") or {}).get("x_type") == "time"
        if "label" in cols:
            out = ["bar", "horizontal_bar", "pie"] + (["line", "area"] if x_time else []) + ["table"]
        elif "period" in cols:
            out = ["line", "area", "bar", "table"]
        else:
            out = ["table"]
        return [t for t in out if t != w["type"]]
    out = []
    for t in sorted(CHART_TYPES - {w["type"]}):
        try:
            compile_widget(_retype_spec(w, t), columns)
            out.append(t)
        except WidgetError:
            pass
    order = ["bar", "horizontal_bar", "pie", "line", "area", "table", "heatmap", "scatter", "histogram", "map"]
    return sorted(out, key=order.index)


def _retype_spec(w: Dict[str, Any], new_type: str) -> Dict[str, Any]:
    spec = {k: w.get(k) for k in ("type", "title", "description", "x", "x_part", "y", "agg", "series", "limit", "label")}
    spec["type"] = new_type
    if "pie" in (new_type, w.get("type")):  # pie = top 8 + Other; others keep their own default
        spec["limit"] = None
    if new_type in ("line", "area") and w.get("type") not in ("line", "area"):
        spec["limit"] = None
    return spec


# ---------------------------------------------------------------------------
# Ops
# ---------------------------------------------------------------------------
def _set_type(spec, w, op, ctx) -> str:
    new_type = str(op.get("type") or "").lower().replace(" ", "_").replace("-", "_")
    new_type = {"horizontal": "horizontal_bar", "ranking": "horizontal_bar", "donut": "pie",
                "doughnut": "pie", "column": "bar", "trend": "line"}.get(new_type, new_type)
    if w["type"] == "kpi":
        raise EditError("KPI cards are single numbers and can't be turned into charts")
    if new_type not in CHART_TYPES:
        raise EditError(f"Unknown chart type {op.get('type')!r}")
    if new_type == w["type"]:
        return f"{_label(w)} is already {TYPE_NAMES[new_type]}"
    keep = {k: w[k] for k in ("id", "title", "description", "style", "layout") if k in w}

    if w.get("source") == "chat":
        new = _retype_chat_widget(w, new_type, ctx)
    else:
        try:
            new = compile_widget(_retype_spec(w, new_type), ctx["columns"])
        except WidgetError as e:
            raise EditError(f"{_label(w)} can't be shown as {TYPE_NAMES[new_type]}: {e}")
    old_type = w["type"]
    w.clear()
    w.update(new)
    w.update(keep)
    if spec.get("layout_mode") != "manual":  # auto layout picks sizes by type
        w.pop("layout", None)
    return f"Changed {_label(w)} from {TYPE_NAMES[old_type]} to {TYPE_NAMES[new_type]}"


def _retype_chat_widget(w: Dict[str, Any], new_type: str, ctx) -> Dict[str, Any]:
    from pipelines.analyst.agent import build_widget  # agent imports the dashboard package

    sql, have = w["sql"], (ctx["run"](w["sql"])["columns"])
    need = _CHAT_FAMILY.get(new_type)
    if need and need not in have:
        src = "period" if need == "label" else "label"
        if src not in have:
            raise EditError(f"{_label(w)} can't be shown as {TYPE_NAMES[new_type]}")
        rest = ", ".join(c for c in have if c != src)
        sql = f"SELECT {src} AS {need}, {rest} FROM ({sql}) AS q" + (" ORDER BY 1" if need == "period" else "")
    result = ctx["run"](sql)
    enc = w.get("encoding") or {}
    plan = {"visual": new_type, "title": w.get("title"), "value_format": enc.get("format"),
            "x_label": enc.get("x_label"), "y_label": enc.get("y_label")}
    new = build_widget(plan, sql, result, ctx["columns"])
    if not new or new["type"] != new_type:
        raise EditError(f"{_label(w)} can't be shown as {TYPE_NAMES[new_type]} — the data has the wrong shape")
    return {k: v for k, v in new.items() if k not in ("data", "truncated")}


def _set_color(spec, w, op, ctx) -> str:
    color = parse_color(op.get("color"))
    style = dict(w.get("style") or {})
    if color:
        style["color"] = color
        w["style"] = style
        return f"Coloured {_label(w)} {op.get('color')}"
    style.pop("color", None)
    if style:
        w["style"] = style
    else:
        w.pop("style", None)
    return f"Reset {_label(w)} to the theme colour"


def _set_palette(spec, op) -> str:
    name = str(op.get("palette") or "default").strip().lower()
    if name not in PALETTES:
        raise EditError(f"Unknown theme {op.get('palette')!r}. Themes: {', '.join(PALETTES)}")
    spec["theme"] = {"palette": name}
    if op.get("reset_widget_colors"):
        for w in spec["widgets"]:
            (w.get("style") or {}).pop("color", None)
    return f"Switched the dashboard to the {name} colour theme"


def _rename(spec, w, op, ctx) -> str:
    title = str(op.get("title") or "").strip()[:80]
    if not title:
        raise EditError("Give the new title")
    old = _label(w)
    w["title"] = title
    return f"Renamed {old} to “{title}”"


def _move(spec, w, op, ctx) -> str:
    _to_manual(spec)
    ws = spec["widgets"]
    kind = (lambda x: x["type"] == "kpi")
    group = [x for x in ws if kind(x) == kind(w)]
    i = group.index(w)
    group.pop(i)
    if op.get("before") or op.get("after"):
        target = _find(ws, op.get("before") or op.get("after"))
        if target is w:
            raise EditError("A widget can't be moved next to itself")
        if kind(target) != kind(w):
            raise EditError("KPI cards stay in the KPI row and charts stay in the chart grid")
        j = group.index(target) + (1 if op.get("after") else 0)
        where = f"{'after' if op.get('after') else 'before'} {_label(target)}"
    else:
        to = str(op.get("to") or "").lower()
        if to in ("top", "first", "start"):
            j, where = 0, "to the top"
        elif to in ("bottom", "last", "end"):
            j, where = len(group), "to the end"
        elif to in ("up", "left", "earlier"):
            j, where = max(0, i - 1), "up one place"
        elif to in ("down", "right", "later"):
            j, where = min(len(group), i + 1), "down one place"
        else:
            raise EditError("Say where to move it: top, bottom, up, down, or before/after another widget")
    group.insert(j, w)
    others = [x for x in ws if kind(x) != kind(w)]
    spec["widgets"] = (group + others) if kind(w) else (others + group)
    return f"Moved {_label(w)} {where}"


def _resize(spec, w, op, ctx) -> str:
    if w["type"] == "kpi":
        raise EditError("KPI cards share the top row evenly and can't be resized")
    raw = op.get("width")
    width = WIDTHS.get(str(raw).lower()) if isinstance(raw, str) and not str(raw).isdigit() else _clamp_width(raw)
    if width is None:
        raise EditError("Width must be small, medium, large, full or 3-12 columns")
    _to_manual(spec)
    w["layout"] = {**(w.get("layout") or {}), "w": width, "picked_w": width}
    name = next((k for k, v in WIDTHS.items() if v == width), f"{width}/12")
    return f"Resized {_label(w)} to {name} width"


def _remove(spec, w, op, ctx) -> str:
    spec["widgets"] = [x for x in spec["widgets"] if x is not w]
    return f"Removed {_label(w)} from the dashboard"


WIDGET_OPS: Dict[str, Callable] = {
    "set_type": _set_type, "set_color": _set_color, "rename": _rename,
    "move": _move, "resize": _resize, "remove": _remove,
}
OP_ALIASES = {"change_type": "set_type", "type": "set_type", "color": "set_color", "colour": "set_color",
              "set_colour": "set_color", "palette": "set_palette", "theme": "set_palette",
              "set_theme": "set_palette", "title": "rename", "delete": "remove", "width": "resize"}


def apply_ops_to_spec(spec: Dict[str, Any], ops: List[Dict[str, Any]], columns: List[Dict[str, Any]],
                      run: Callable[[str], Dict[str, Any]]) -> Tuple[Dict[str, Any], List[str]]:
    """
    Pure part of the editor (no DB writes): returns (new spec, change descriptions).
    `run(sql)` runs a read-only query on the project (only needed to re-type chat widgets).
    """
    if not isinstance(ops, list) or not ops:
        raise EditError("No changes given")
    names = [OP_ALIASES.get(str(o.get("op")), str(o.get("op"))) if isinstance(o, dict) else None for o in ops]
    if "undo" in names:
        if len(ops) != 1:
            raise EditError("Undo must be on its own")
        stack = list(spec.get("undo") or [])
        if not stack:
            raise EditError("There's nothing to undo")
        previous = stack.pop()
        previous["undo"] = stack
        return previous, ["Undid the last dashboard change"]

    before = {k: copy.deepcopy(v) for k, v in spec.items() if k != "undo"}
    new = copy.deepcopy(before)
    new.setdefault("widgets", [])
    ctx = {"columns": columns, "run": run}
    changes: List[str] = []
    for op, name in zip(ops, names):
        if name is None:
            raise EditError("Each change must be an object")
        if name == "set_palette":
            changes.append(_set_palette(new, op))
            continue
        if name not in WIDGET_OPS:
            raise EditError(f"Unknown change {op.get('op')!r}")
        w = _find(new["widgets"], op.get("widget") or op.get("widget_id") or op.get("id"))
        changes.append(WIDGET_OPS[name](new, w, op, ctx))
    arrange(new)
    new["undo"] = (list(spec.get("undo") or []) + [before])[-UNDO_LIMIT:]
    return new, changes


def apply_ops(project_id, ops: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Apply edits to a project's saved dashboard. Returns {"changes": [...], "can_undo": bool}."""
    from helpers.database.postgres import run_readonly_query

    with get_session() as s:
        project = s.get(Project, project_id)
        if not project:
            raise EditError("Project not found")
        if not project.dashboard:
            raise EditError("There's no dashboard yet")
        columns = project.dataset.columns if project.dataset else []
        schema = project.schema_name
        new, changes = apply_ops_to_spec(project.dashboard.spec or {}, ops, columns,
                                         lambda sql: run_readonly_query(schema, sql, max_rows=5000))
        project.dashboard.spec = new
        flag_modified(project.dashboard, "spec")
    logger.info(f"Dashboard {project_id} edited: {changes}")
    return {"changes": changes, "can_undo": bool(new.get("undo"))}


def describe_for_llm(spec: Dict[str, Any], columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Compact view of the dashboard for the chat planner."""
    widgets = [{**w, "layout": dict(w.get("layout") or {})} for w in spec.get("widgets", [])]
    arrange({**spec, "widgets": widgets})
    out = []
    for n, w in enumerate(widgets, 1):
        L = w.get("layout") or {}
        out.append({
            "id": w.get("id"), "position": n, "type": w["type"], "title": w.get("title"),
            "color": (w.get("style") or {}).get("color") or "theme",
            "width": None if w["type"] == "kpi" else L.get("w"), "row": L.get("y"),
            "can_become": compatible_types(w, columns) if w.get("source") != "chat" else
            ["bar", "horizontal_bar", "pie", "line", "area", "table"],
        })
    return out
