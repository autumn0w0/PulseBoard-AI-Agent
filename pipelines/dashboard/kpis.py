"""
KPI stat cards.

Builds a list of candidate stats from the column profile (no LLM), computes
each one, and lets the generator (LLM or rules) pick the most interesting.

Every KPI query returns one row with:
    value        the number (or text) to show big
    label        optional — the "who/what/when" (e.g. "Avatar", "2024-03")
    previous     optional — previous period's value, for a % change badge
"""
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

from helpers.database.postgres import quote_ident
from helpers.logger import get_logger
from pipelines.dashboard.summaries import BUILD_TIMEOUT_MS, summarized_query
from pipelines.dashboard.widgets import (
    agg_expr,
    is_numeric,
    time_expr,
    time_grain,
    time_label_expr,
    value_format,
)

logger = get_logger(__name__)

MAX_MEASURES = 4
MAX_GROUPERS = 4


# Which numbers matter most for a headline (lower = more important)
_MEASURE_PRIORITY = [
    ("revenue", "sales", "profit", "income", "gross", "box_office", "earnings", "margin"),
    ("watch", "views", "plays", "streams", "orders", "quantity", "units", "visits", "clicks", "count", "users"),
    ("amount", "total", "value", "price", "spend", "salary", "rating", "score"),
    ("cost", "budget", "fee", "expense", "discount", "tax"),
]


def _measure_rank(c: Dict[str, Any]) -> tuple:
    name = c["name"]
    tier = next((i for i, words in enumerate(_MEASURE_PRIORITY) if any(w in name for w in words)),
                len(_MEASURE_PRIORITY) - 0.5)
    return (tier, c.get("unit_hint") != "currency", c.get("null_count", 0))


def _measures(columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    ms = [c for c in columns if is_numeric(c) and c.get("semantic") == "measure"]
    ms.sort(key=_measure_rank)
    return ms[:MAX_MEASURES]


def _groupers(columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    gs = [c for c in columns if c.get("semantic") in ("label", "category", "geo")
          and c.get("geo_type") not in ("latitude", "longitude", "postal_code", "address", "coordinate")
          and c.get("distinct_count", 0) > 1]
    # named things (movie title, customer) first, then categories with a sensible number of values
    gs.sort(key=lambda c: (c.get("semantic") != "label", abs(c.get("distinct_count", 0) - 8)))
    return gs[:MAX_GROUPERS]


def _time_col(columns: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    ts = [c for c in columns if c.get("semantic") == "time" and c.get("distinct_count", 0) > 1]
    ts.sort(key=lambda c: (c["dtype"] == "integer", c.get("null_count", 0)))
    return ts[0] if ts else None


def _kpi_grain(t: Dict[str, Any]) -> str:
    g = time_grain(t)
    return {"week": "month"}.get(g, g)


def _total_agg(m: Dict[str, Any]) -> str:
    # summing percentages / ratings is meaningless → average them
    return "avg" if m.get("unit_hint") == "percent" or "rating" in m["name"] or "score" in m["name"] else "sum"


def build_kpi_candidates(columns: List[Dict[str, Any]], row_count: int) -> List[Dict[str, Any]]:
    """All sensible stat cards for this dataset, each with its SQL."""
    cands: List[Dict[str, Any]] = []

    def add(kind: str, title: str, sql: str, fmt: str = "number", **extra):
        cands.append({"id": f"k{len(cands) + 1}", "type": "kpi", "kind": kind, "title": title,
                      "sql": sql, "format": fmt, **extra})

    measures, groupers, t = _measures(columns), _groupers(columns), _time_col(columns)

    add("count", "Total records", "SELECT COUNT(*) AS value FROM data")

    for m in measures:
        q, agg = quote_ident(m["name"]), _total_agg(m)
        name = m["original_name"]
        if agg == "sum":
            add("total", f"Total {name}", f"SELECT {agg_expr('sum', m)} AS value FROM data",
                value_format(m, "sum"), measure=m["name"])
        add("average", f"Average {name}", f"SELECT {agg_expr('avg', m)} AS value FROM data",
            value_format(m, "avg"), measure=m["name"])

    for g in groupers:
        gq, gname = quote_ident(g["name"]), g["original_name"]
        add("distinct", f"Number of {gname}", f"SELECT COUNT(DISTINCT {gq}) AS value FROM data", grouper=g["name"])
        add("most_common", f"Most common {gname}",
            f"SELECT {gq}::text AS label, COUNT(*) AS value FROM data WHERE {gq} IS NOT NULL "
            f"GROUP BY 1 ORDER BY 2 DESC LIMIT 1", grouper=g["name"], value_suffix="records")
        for m in measures[:2]:
            agg = _total_agg(m)
            a = agg_expr(agg, m)
            word = "Highest average" if agg == "avg" else "Top"
            add("top_item", f"{word} {gname} by {m['original_name']}",
                f"SELECT {gq}::text AS label, {a} AS value FROM data WHERE {gq} IS NOT NULL AND {quote_ident(m['name'])} IS NOT NULL "
                f"GROUP BY 1 ORDER BY 2 DESC NULLS LAST LIMIT 1", value_format(m, agg),
                grouper=g["name"], measure=m["name"])
            add("bottom_item", f"Lowest {gname} by {m['original_name']}",
                f"SELECT {gq}::text AS label, {a} AS value FROM data WHERE {gq} IS NOT NULL AND {quote_ident(m['name'])} IS NOT NULL "
                f"GROUP BY 1 ORDER BY 2 ASC NULLS LAST LIMIT 1", value_format(m, agg),
                grouper=g["name"], measure=m["name"])

    if t is not None:
        grain = _kpi_grain(t)
        te, tq, tl = time_expr(t, grain), quote_ident(t["name"]), time_label_expr(t, grain)
        add("time_range", f"{t['original_name']} range",
            f"SELECT MIN({tq})::text || ' → ' || MAX({tq})::text AS value FROM data", "text", time=t["name"])
        for m in measures[:2] or [None]:  # nothing to add up → count the records
            agg = _total_agg(m) if m else "count"
            a = agg_expr(agg, m)
            mname = m["name"] if m else None
            add("best_period", f"Best {grain} for {m['original_name']}" if m else f"{grain.capitalize()} with the most records",
                f"SELECT {tl} AS label, {a} AS value FROM data WHERE {tq} IS NOT NULL "
                f"GROUP BY {te} ORDER BY 2 DESC NULLS LAST LIMIT 1", value_format(m, agg),
                time=t["name"], measure=mname, grain=grain)
            add("latest_change", f"{m['original_name'] if m else 'Number of records'} — latest {grain}",
                f"WITH p AS (SELECT {te} AS period, {tl} AS label, {a} AS v FROM data WHERE {tq} IS NOT NULL GROUP BY 1, 2), "
                f"r AS (SELECT label, v, row_number() OVER (ORDER BY period DESC) AS rn FROM p) "
                f"SELECT MAX(label) FILTER (WHERE rn = 1) AS label, MAX(v) FILTER (WHERE rn = 1) AS value, "
                f"MAX(v) FILTER (WHERE rn = 2) AS previous FROM r",
                value_format(m, agg), time=t["name"], measure=mname, grain=grain)
    return cands


def run_kpi(schema: str, kpi: Dict[str, Any], timeout_ms: Optional[int] = None) -> Dict[str, Any]:
    """Execute a KPI → {"value", "label", "previous", "change_pct"}."""
    res = summarized_query(schema, kpi["sql"], max_rows=1, timeout_ms=timeout_ms)
    if not res["rows"]:
        return {"value": None}
    row = dict(zip(res["columns"], res["rows"][0]))
    out = {"value": row.get("value"), "label": row.get("label"), "previous": row.get("previous")}
    prev, val = out["previous"], out["value"]
    if isinstance(prev, (int, float)) and isinstance(val, (int, float)) and prev:
        out["change_pct"] = round((val - prev) / abs(prev) * 100, 1)
    return out


def evaluate_candidates(schema: str, cands: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Run every candidate (a few at a time); keep the ones that return a value."""
    def run(c: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        try:
            r = run_kpi(schema, c, BUILD_TIMEOUT_MS)
        except Exception as e:
            logger.warning(f"KPI {c['id']} ({c['title']}) failed: {e}")
            return None
        return None if r.get("value") is None else {**c, "result": r}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return [c for c in pool.map(run, cands) if c]
