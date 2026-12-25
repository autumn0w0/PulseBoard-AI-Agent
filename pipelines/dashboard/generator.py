"""
Dashboard generator.

    dataset profile ─► KPI candidates (computed) ─┐
                                                  ├─► plan (Gemini, JSON) ─► compile + run each widget
    rules fallback (no LLM needed) ───────────────┘      drop anything broken/empty ─► layout ─► save

The plan only says WHAT to show; widgets.py writes the SQL. If the LLM call
fails or returns junk, a rule-based plan is used, so a dashboard is always made.
"""
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from helpers.database.pg_models import Dashboard, Project
from helpers.database.postgres import get_session, quote_ident
from helpers.llm.call_llm import call_llm_json
from helpers.logger import get_logger
from pipelines.dashboard.kpis import (
    _groupers,
    _measures,
    _time_col,
    _total_agg,
    build_kpi_candidates,
    evaluate_candidates,
    run_kpi,
)
from pipelines.dashboard.summaries import BUILD_TIMEOUT_MS
from pipelines.dashboard.widgets import (
    WidgetError,
    compile_widget,
    is_time,
    run_widget,
    time_grain,
    unit_scale,
)
from pipelines.ingestion.ingest import refine_semantic

logger = get_logger(__name__)

MIN_KPIS, MAX_KPIS = 4, 8
MIN_CHARTS, MAX_CHARTS = 4, 10
GRID_COLUMNS = 12

ProgressFn = Callable[[int, str], None]


# ---------------------------------------------------------------------------
# Prompt context
# ---------------------------------------------------------------------------
def _column_stats(c: Dict[str, Any]) -> str:
    parts = [f"{c.get('distinct_count', '?')} distinct", f"{c.get('null_count', 0)} empty"]
    if c.get("min") is not None:
        parts.append(f"range {c['min']} → {c['max']}")
    if is_time(c):
        parts.append(f"charts group it by {time_grain(c)}")
    if c.get("top_values"):
        parts.append("top: " + ", ".join(f"{t['value']} ({t['count']})" for t in c["top_values"][:5]))
    elif c.get("sample_values"):
        parts.append("e.g. " + ", ".join(str(v) for v in c["sample_values"][:3]))
    return "; ".join(parts)


def _display(k: Dict[str, Any]) -> str:
    r = k["result"]
    v = r.get("value")
    if isinstance(v, float):
        v = f"{v:.2%}" if k.get("format") == "percent" else f"{v:,.2f}"
    elif isinstance(v, int):
        v = f"{v:,}"
    text = f"{r['label']} ({v})" if r.get("label") else str(v)
    if r.get("change_pct") is not None:
        text += f", {r['change_pct']:+.1f}% vs previous"
    return text


# ---------------------------------------------------------------------------
# Plans
# ---------------------------------------------------------------------------
def llm_plan(project: Dict[str, Any], columns: List[Dict[str, Any]], row_count: int,
             kpis: List[Dict[str, Any]]) -> Dict[str, Any]:
    plan = call_llm_json(
        "dashboard_plan.jinja",
        context_variables={
            "project_name": project["name"],
            "domain": project["domain"],
            "row_count": row_count,
            "columns": [{**c, "stats": _column_stats(c)} for c in columns],
            "kpis": [{"id": k["id"], "title": k["title"], "display": _display(k)} for k in kpis],
        },
    )
    if not isinstance(plan, dict) or not isinstance(plan.get("charts"), list):
        raise ValueError("LLM plan is not in the expected format")
    return plan


def rules_plan(columns: List[Dict[str, Any]], kpis: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Deterministic dashboard — used when the LLM is unavailable or fails."""
    measures, groupers, t = _measures(columns), _groupers(columns), _time_col(columns)
    m1 = measures[0] if measures else None
    m2 = measures[1] if len(measures) > 1 else None
    agg1 = _total_agg(m1) if m1 else "count"
    y1 = m1["name"] if m1 else None
    cats = [g for g in groupers if g["semantic"] == "category" and g.get("distinct_count", 99) <= 15]
    labels = [g for g in groupers if g["semantic"] == "label"]
    geos = [c for c in columns if c.get("semantic") == "geo" and c.get("geo_type") in ("country", "state", "city")]

    # KPI picks: headline totals, change, best period, top performers
    by_kind: Dict[str, List[Dict[str, Any]]] = {}
    for k in kpis:
        by_kind.setdefault(k["kind"], []).append(k)
    order = ["total", "count", "latest_change", "best_period", "top_item", "top_item", "distinct", "average"]
    picks, used = [], set()
    for kind in order:
        for k in by_kind.get(kind, []):
            if k["id"] not in used:
                picks.append({"id": k["id"]})
                used.add(k["id"])
                break
    charts: List[Dict[str, Any]] = []
    if t is not None:
        charts.append({"type": "line", "x": t["name"], "y": y1, "agg": agg1,
                       "title": f"{m1['original_name'] if m1 else 'Records'} over time"})
        if cats and m1:
            charts.append({"type": "line", "x": t["name"], "y": y1, "agg": agg1, "series": cats[0]["name"],
                           "title": f"{m1['original_name']} over time by {cats[0]['original_name']}"})
        if t["dtype"] == "datetime":
            charts.append({"type": "bar", "x": t["name"], "x_part": "hour", "agg": "count", "title": "Records by hour of day"})
    for c in cats[:2]:
        charts.append({"type": "bar", "x": c["name"], "y": y1, "agg": agg1,
                       "title": f"{m1['original_name'] if m1 else 'Records'} by {c['original_name']}"})
    if labels:
        charts.append({"type": "horizontal_bar", "x": labels[0]["name"], "y": y1, "agg": agg1, "limit": 10,
                       "title": f"Top 10 {labels[0]['original_name']}"})
    small = [c for c in cats if 2 <= c.get("distinct_count", 0) <= 6]
    if small:
        charts.append({"type": "pie", "x": small[0]["name"], "y": y1, "agg": agg1,
                       "title": f"Share by {small[0]['original_name']}"})
    if geos:
        charts.append({"type": "map", "x": geos[0]["name"], "y": y1, "agg": agg1,
                       "title": f"{m1['original_name'] if m1 else 'Records'} by {geos[0]['original_name']}"})
    if m1:
        charts.append({"type": "histogram", "x": m1["name"], "title": f"Distribution of {m1['original_name']}"})
    if m1 and m2:
        charts.append({"type": "scatter", "x": m1["name"], "y": m2["name"],
                       "label": labels[0]["name"] if labels else None,
                       "title": f"{m1['original_name']} vs {m2['original_name']}"})
    if len(cats) >= 2:
        charts.append({"type": "heatmap", "x": cats[0]["name"], "series": cats[1]["name"], "y": y1, "agg": agg1,
                       "title": f"{cats[0]['original_name']} × {cats[1]['original_name']}"})
    if labels or groupers:
        g = (labels or groupers)[0]
        charts.append({"type": "table", "x": g["name"], "y": y1, "agg": agg1, "limit": 10,
                       "title": f"{g['original_name']} ranking"})
    return {"kpis": picks, "charts": charts}


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------
_GRAIN_WORDS = {"day": "daily", "week": "weekly", "month": "monthly", "quarter": "quarterly", "year": "yearly"}
_GRAIN_RE = re.compile(r"\b(daily|weekly|monthly|quarterly|yearly|annual)\b", re.I)


def _fix_grain_words(w: Dict[str, Any], columns: List[Dict[str, Any]]) -> None:
    """The AI may call a chart "daily" when its points are months. Say what the chart really shows."""
    x = next((c for c in columns if c["name"] == w.get("x")), None)
    if not x or not is_time(x) or w.get("x_part"):
        return
    right = _GRAIN_WORDS[time_grain(x)]
    headers = " ".join(str(c.get("original_name")) for c in columns).lower()

    def swap(m: re.Match) -> str:
        word = m.group(0)
        if word.lower() in headers:  # part of a column's name, e.g. "Daily Active Users"
            return word
        return right.capitalize() if word[0].isupper() else right

    for key in ("title", "description"):
        if w.get(key):
            w[key] = _GRAIN_RE.sub(swap, w[key])


def _weak_chart(w: Dict[str, Any], rows: List[List[Any]], shown: List[Tuple[Dict[str, Any], Dict[str, Any]]]) -> Optional[str]:
    """
    Why a breakdown isn't worth showing, or None. Otherwise remembers it in `shown`.
      - one value is nearly everything (a 99% "Closed" donut)
      - it repeats a breakdown by another column (city vs borough)
    """
    if w["type"] not in ("bar", "horizontal_bar", "pie", "table") or w.get("series") or w["agg"] not in ("count", "sum"):
        return None
    values = {str(r[0]).strip().lower(): r[1] for r in rows if isinstance(r[1], (int, float))}
    total = sum(values.values())
    if total <= 0 or min(values.values()) < 0:
        return None
    if w["type"] != "table" and max(values.values()) > 0.95 * total:
        return "one value makes up almost everything"
    for other, seen in shown:
        if (other["x"], other.get("x_part")) == (w["x"], w.get("x_part")) or (other["agg"], other.get("y")) != (w["agg"], w.get("y")):
            continue
        same = sum(v for k, v in values.items() if k in seen and abs(v - seen[k]) <= 0.02 * max(v, seen[k]))
        if same > 0.5 * total:
            return f"nearly the same as {other['title']}"
    shown.append((w, values))
    return None


def refresh_dashboard(project_id, progress: Optional[ProgressFn] = None) -> None:
    """New rows, same dashboard: recompute every widget's data and keep the user's design."""
    with get_session() as s:
        project = s.get(Project, project_id)
        schema, columns, spec = project.schema_name, project.dataset.columns, project.dashboard.spec
    if progress:
        progress(20, "Refreshing the dashboard")
    render_dashboard(schema, spec, columns=columns, timeout_ms=BUILD_TIMEOUT_MS)
    with get_session() as s:
        project = s.get(Project, project_id)
        if project is not None:
            project.status = "ready"


def _chart_key(w: Dict[str, Any]) -> Tuple:
    return (w["type"], w.get("x"), w.get("x_part"), w.get("y"), w.get("agg"), w.get("series"))


def _materialise(schema: str, plan: Dict[str, Any], columns: List[Dict[str, Any]],
                 kpis: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[str]]:
    """Turn a plan into validated KPI + chart widgets. Returns (kpis, charts, problems)."""
    problems: List[str] = []
    by_id = {k["id"]: k for k in kpis}

    kpi_widgets: List[Dict[str, Any]] = []
    for pick in plan.get("kpis") or []:
        k = by_id.get(str(pick.get("id")))
        if not k or any(w["source_id"] == k["id"] for w in kpi_widgets):
            continue
        kpi_widgets.append({
            "type": "kpi", "source_id": k["id"], "kind": k["kind"],
            "title": (pick.get("title") or k["title"])[:60],
            "subtitle": (pick.get("subtitle") or "")[:80] or None,
            "sql": k["sql"], "format": k["format"],
        })
        if len(kpi_widgets) >= MAX_KPIS:
            break

    charts: List[Dict[str, Any]] = []
    seen, shown = set(), []
    for spec in plan.get("charts") or []:
        if not isinstance(spec, dict):
            continue
        clean = {k: spec.get(k) for k in ("type", "title", "description", "x", "x_part", "y", "agg", "series", "limit", "label")}
        clean["title"] = (clean.get("title") or "Untitled chart")[:80]
        try:
            w = compile_widget(clean, columns)
        except WidgetError as e:
            problems.append(f"{clean.get('title')}: {e}")
            continue
        if _chart_key(w) in seen:
            continue
        try:
            data = run_widget(schema, w, BUILD_TIMEOUT_MS)
        except Exception as e:
            problems.append(f"{w['title']}: query failed ({e})")
            continue
        min_rows = 2 if w["type"] in ("bar", "horizontal_bar", "pie", "line", "area", "histogram") else 1
        if len(data["rows"]) < min_rows:
            problems.append(f"{w['title']}: not enough data")
            continue
        if weak := _weak_chart(w, data["rows"], shown):
            problems.append(f"{w['title']}: {weak}")
            continue
        _fix_grain_words(w, columns)
        seen.add(_chart_key(w))
        charts.append(w)
        if len(charts) >= MAX_CHARTS:
            break
    return kpi_widgets, charts, problems


TREND_TYPES = ("line", "area")
CHART_H = 3  # grid rows per chart (~300px) so a whole dashboard fits on about one screen


def layout_widgets(widgets: List[Dict[str, Any]]) -> None:
    """
    Pack widgets into a compact one-screen "bento" dashboard on a 12-column grid
    (sets x, y, w, h and re-orders the list in place so small screens read the same way):

        row 0   KPI strip – every KPI side by side
        then    hero trend (8 cols) + a chart (4 cols)
                remaining charts three per row (4 cols each)
                map (4 cols) and table (8 cols) at the end
        any row left part-empty is stretched so there are no holes.
    """
    kpis = [w for w in widgets if w["type"] == "kpi"]
    charts = [w for w in widgets if w["type"] != "kpi"]
    hero = next((w for w in charts if w["type"] in TREND_TYPES), None)
    maps = [w for w in charts if w["type"] == "map"]
    tables = [w for w in charts if w["type"] == "table"]
    pool = [w for w in charts if w is not hero and w["type"] not in ("map", "table")]

    ordered: List[Dict[str, Any]] = []
    y = 0
    if kpis:  # the UI lays KPIs out as an even strip; these widths are for other consumers
        width = max(1, GRID_COLUMNS // len(kpis))
        for i, w in enumerate(kpis):
            w["layout"] = {"x": min(i * width, GRID_COLUMNS - 1), "y": 0, "w": width, "h": 1}
            ordered.append(w)
        y = 1

    rows: List[List[Tuple[Dict[str, Any], int]]] = []
    for w in ([hero] if hero else []) + pool + maps + tables:
        width = 8 if w is hero or w["type"] == "table" else 4
        row = next((r for r in rows if sum(c for _, c in r) + width <= GRID_COLUMNS), None)
        if row is None:
            rows.append([(w, width)])
        else:
            row.append((w, width))

    # a lone 4-wide chart after a row of three → two rows of two instead of one stretched chart
    if len(rows) >= 2 and len(rows[-1]) == 1 and rows[-1][0][1] == 4 and [c for _, c in rows[-2]] == [4, 4, 4]:
        rows[-1].insert(0, rows[-2].pop())

    for row in rows:
        widths = [c for _, c in row]
        spare = GRID_COLUMNS - sum(widths)
        if spare:
            if len(set(widths)) == 1:
                widths = [GRID_COLUMNS // len(row)] * len(row)
            else:
                widths[widths.index(max(widths))] += spare
        x = 0
        for (w, _), width in zip(row, widths):
            w["layout"] = {"x": x, "y": y, "w": width, "h": CHART_H}
            ordered.append(w)
            x += width
        y += CHART_H
    widgets[:] = ordered


def generate_dashboard(project_id, progress: Optional[ProgressFn] = None) -> Dict[str, Any]:
    """Build and save the dashboard for a project. Returns the saved spec."""
    report = progress or (lambda pct, step: None)

    with get_session() as s:
        project = s.get(Project, project_id)
        if not project or not project.dataset:
            raise ValueError("Project has no uploaded data")
        schema = project.schema_name
        row_count = project.dataset.row_count
        # data uploaded before a rule existed gets it on the next build
        columns = [refine_semantic(c, row_count) for c in project.dataset.columns]
        if columns != project.dataset.columns:
            project.dataset.columns = columns
        meta = {"name": project.name, "domain": project.domain}
        project.status = "processing"

    report(10, "Computing key stats")
    kpis = evaluate_candidates(schema, build_kpi_candidates(columns, row_count))

    report(35, "Designing dashboard with AI")
    source = "llm"
    try:
        plan = llm_plan(meta, columns, row_count, kpis)
    except Exception as e:
        logger.warning(f"LLM plan failed, using rules: {e}")
        plan, source = rules_plan(columns, kpis), "rules"

    report(65, "Building charts")
    kpi_widgets, charts, problems = _materialise(schema, plan, columns, kpis)

    # Top up from the rules plan if the LLM gave too little that worked
    if source == "llm" and (len(kpi_widgets) < MIN_KPIS or len(charts) < MIN_CHARTS):
        extra_k, extra_c, _ = _materialise(schema, rules_plan(columns, kpis), columns, kpis)
        have_k = {w["source_id"] for w in kpi_widgets}
        kpi_widgets += [w for w in extra_k if w["source_id"] not in have_k][: max(0, MIN_KPIS - len(kpi_widgets))]
        have_c = {_chart_key(w) for w in charts}
        charts += [w for w in extra_c if _chart_key(w) not in have_c][: max(0, MIN_CHARTS - len(charts))]
        source = "llm+rules"
    if not kpi_widgets:  # always show at least the record count
        kpi_widgets = [{"type": "kpi", "source_id": k["id"], "kind": k["kind"], "title": k["title"],
                        "subtitle": None, "sql": k["sql"], "format": k["format"]} for k in kpis[:1]]

    widgets = kpi_widgets + charts
    for i, w in enumerate(widgets, 1):
        w["id"] = f"w{i}"
    layout_widgets(widgets)

    spec = {
        "version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "generated_by": source,
        "widgets": widgets,
        "skipped": problems[:20],
    }

    report(90, "Saving dashboard")
    with get_session() as s:
        project = s.get(Project, project_id)
        if project is None:  # deleted while we were building
            logger.info(f"Project {project_id} was deleted during generation; dashboard discarded")
            return spec
        if project.dashboard:
            theme = (project.dashboard.spec or {}).get("theme")
            if theme:  # keep the user's colour theme across regenerations
                spec["theme"] = theme
            project.dashboard.spec = spec
        else:
            project.dashboard = Dashboard(spec=spec)
        project.status = "ready"

    logger.info(f"Dashboard for {project_id}: {len(kpi_widgets)} KPIs, {len(charts)} charts ({source})")
    report(100, "Done")
    return spec


# ---------------------------------------------------------------------------
# Render (spec + live data)
# ---------------------------------------------------------------------------
def _attach_scale(out: Dict[str, Any], w: Dict[str, Any], columns: List[Dict[str, Any]]) -> None:
    """Tell the UI when stored numbers are in thousands/millions/billions (e.g. "Box Office (M)")."""
    by_name = {c["name"]: c for c in columns}
    if w["type"] == "kpi":
        if w.get("format") == "percent" or w.get("kind") in ("count", "distinct", "most_common", "time_range"):
            return
        measures = [c for c in columns if c.get("semantic") == "measure"]
        col = by_name.get(w.get("measure")) or next(
            (c for c in measures if quote_ident(c["name"]) in (w.get("sql") or "")), None)
        if (scale := unit_scale(col)) > 1:
            out["scale"] = scale
        return
    enc = out.get("encoding")
    if not isinstance(enc, dict):
        return
    enc = out["encoding"] = dict(enc)
    if w["type"] == "scatter":
        x_scale, y_scale = unit_scale(by_name.get(w.get("x"))), unit_scale(by_name.get(w.get("y")))
    elif w["type"] == "histogram":
        x_scale, y_scale = unit_scale(by_name.get(w.get("x"))), 1
    else:
        x_scale = 1
        y_scale = 1 if w.get("agg") in ("count", "count_distinct") else unit_scale(by_name.get(w.get("y")))
    if x_scale > 1:
        enc["x_scale"] = x_scale
    if y_scale > 1:
        enc["scale"] = y_scale


def render_widget(schema: str, w: Dict[str, Any], include_sql: bool = False,
                  columns: Optional[List[Dict[str, Any]]] = None, timeout_ms: Optional[int] = None) -> Dict[str, Any]:
    hidden = ("source_id",) if include_sql else ("sql", "source_id")
    out = {k: v for k, v in w.items() if k not in hidden}
    try:
        if w["type"] == "kpi":
            out["data"] = run_kpi(schema, w, timeout_ms)
        else:
            out["data"] = run_widget(schema, w, timeout_ms)
    except Exception as e:
        logger.warning(f"Widget {w.get('id')} failed: {e}")
        out["data"], out["error"] = None, "Could not load this widget"
    if columns:
        try:
            from pipelines.dashboard.editor import compatible_types
            data = out.get("data")
            out["alt_types"] = compatible_types(w, columns, data.get("columns") if isinstance(data, dict) else None)
        except Exception as e:
            logger.warning(f"Type options for {w.get('id')} failed: {e}")
        try:
            _attach_scale(out, w, columns)
        except Exception as e:  # never break a widget over a display hint
            logger.warning(f"Scale hint for {w.get('id')} failed: {e}")
    return out


def render_dashboard(schema: str, spec: Dict[str, Any], include_sql: bool = False,
                     columns: Optional[List[Dict[str, Any]]] = None,
                     timeout_ms: Optional[int] = None) -> List[Dict[str, Any]]:
    """Attach the data to every widget, from the summary table or by running its query (in parallel)."""
    # Re-arrange on every read so dashboards saved with an older layout still look right
    from pipelines.dashboard.editor import arrange  # editor imports this module

    widgets = [{**w, "layout": dict(w.get("layout") or {})} for w in spec.get("widgets", [])]
    arrange({**spec, "widgets": widgets})
    with ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(lambda w: render_widget(schema, w, include_sql, columns, timeout_ms), widgets))
