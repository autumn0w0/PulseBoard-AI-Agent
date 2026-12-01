"""
Dashboard generator.

    dataset profile ─► KPI candidates (computed) ─┐
                                                  ├─► plan (Gemini, JSON) ─► compile + run each widget
    rules fallback (no LLM needed) ───────────────┘      drop anything broken/empty ─► layout ─► save

The plan only says WHAT to show; widgets.py writes the SQL. If the LLM call
fails or returns junk, a rule-based plan is used, so a dashboard is always made.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from helpers.database.pg_models import Dashboard, Project
from helpers.database.postgres import get_session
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
from pipelines.dashboard.widgets import WidgetError, compile_widget, run_widget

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
def _chart_key(w: Dict[str, Any]) -> Tuple:
    return (w["type"], w.get("x"), w.get("y"), w.get("agg"), w.get("series"))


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
    seen = set()
    for spec in plan.get("charts") or []:
        if not isinstance(spec, dict):
            continue
        clean = {k: spec.get(k) for k in ("type", "title", "description", "x", "y", "agg", "series", "limit", "label")}
        clean["title"] = (clean.get("title") or "Untitled chart")[:80]
        try:
            w = compile_widget(clean, columns)
        except WidgetError as e:
            problems.append(f"{clean.get('title')}: {e}")
            continue
        if _chart_key(w) in seen:
            continue
        try:
            data = run_widget(schema, w)
        except Exception as e:
            problems.append(f"{w['title']}: query failed ({e})")
            continue
        min_rows = 2 if w["type"] in ("bar", "horizontal_bar", "pie", "line", "area", "histogram") else 1
        if len(data["rows"]) < min_rows:
            problems.append(f"{w['title']}: not enough data")
            continue
        seen.add(_chart_key(w))
        charts.append(w)
        if len(charts) >= MAX_CHARTS:
            break
    return kpi_widgets, charts, problems


def layout_widgets(widgets: List[Dict[str, Any]]) -> None:
    """Flow widgets into a 12-column grid (x, y, w, h), in order."""
    x = y = row_h = 0
    for w in widgets:
        lay = w.setdefault("layout", {"w": 3, "h": 1} if w["type"] == "kpi" else {"w": 6, "h": 4})
        width = min(lay.get("w", 6), GRID_COLUMNS)
        if x + width > GRID_COLUMNS:
            x, y, row_h = 0, y + row_h, 0
        lay.update(x=x, y=y, w=width)
        x += width
        row_h = max(row_h, lay.get("h", 4))


def generate_dashboard(project_id, progress: Optional[ProgressFn] = None) -> Dict[str, Any]:
    """Build and save the dashboard for a project. Returns the saved spec."""
    report = progress or (lambda pct, step: None)

    with get_session() as s:
        project = s.get(Project, project_id)
        if not project or not project.dataset:
            raise ValueError("Project has no uploaded data")
        schema = project.schema_name
        columns = project.dataset.columns
        row_count = project.dataset.row_count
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
def render_widget(schema: str, w: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: v for k, v in w.items() if k not in ("sql", "source_id")}
    try:
        if w["type"] == "kpi":
            out["data"] = run_kpi(schema, w)
        else:
            out["data"] = run_widget(schema, w)
    except Exception as e:
        logger.warning(f"Widget {w.get('id')} failed: {e}")
        out["data"], out["error"] = None, "Could not load this widget"
    return out


def render_dashboard(schema: str, spec: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Run every widget's query (in parallel) and attach the data."""
    widgets = spec.get("widgets", [])
    with ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(lambda w: render_widget(schema, w), widgets))
