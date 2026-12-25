"""
Widget specs → safe SQL → data.

A widget is a small JSON spec (what to show). The SQL is always written HERE
from the spec, using only column names that exist in the dataset profile —
the LLM never writes dashboard SQL, so a dashboard can't contain broken or
unsafe queries.

Chart widget spec:
    {
      "id": "w3", "type": "bar", "title": "Sales by region", "description": "...",
      "x": "region",            # category / time / geo / number column (per type)
      "y": "sales",             # measure column (null when agg == "count")
      "agg": "sum",             # sum | avg | count | count_distinct | min | max
      "x_part": null,           # group a time column by "hour" (of day) or "weekday" instead of by period
      "series": null,           # optional second category (grouped bar / multi-line)
      "limit": 10,
      "sql": "...",             # filled in by compile_widget()
      "encoding": {...},        # how the frontend should draw it
      "layout": {"w": 6, "h": 4}
    }

KPI widget spec (built in kpis.py):
    {"id": "k1", "type": "kpi", "title": "...", "sql": "...", "format": "currency"}
"""
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional

from helpers.database.postgres import quote_ident
from pipelines.dashboard.summaries import summarized_query

CHART_TYPES = {"bar", "horizontal_bar", "line", "area", "pie", "scatter",
               "histogram", "heatmap", "map", "table"}
AGGS = {"sum", "avg", "count", "count_distinct", "min", "max"}

GROUPABLE = {"category", "label", "geo", "time"}      # semantics usable as x / series
NUMERIC_DTYPES = {"integer", "float"}

DEFAULT_LAYOUT = {
    "kpi": {"w": 3, "h": 1},
    "table": {"w": 12, "h": 4},
    "map": {"w": 12, "h": 5},
    "line": {"w": 12, "h": 4},
    "area": {"w": 12, "h": 4},
}


_SCALE_WORDS = {"k": 1_000, "thousand": 1_000, "thousands": 1_000,
                "m": 1_000_000, "mn": 1_000_000, "mm": 1_000_000, "mil": 1_000_000, "mio": 1_000_000,
                "million": 1_000_000, "millions": 1_000_000,
                "b": 1_000_000_000, "bn": 1_000_000_000, "billion": 1_000_000_000, "billions": 1_000_000_000}
_LONG_SCALE_WORDS = ("thousands", "million", "millions", "billion", "billions")


def unit_scale(col: Optional[Dict[str, Any]]) -> int:
    """
    How many units one stored value stands for: 1_000_000 for "Box Office (M)",
    "box_office_m" (money column), "revenue_millions"; 1 when there's no such hint.
    Single-letter suffixes only count on money columns ("distance_m" is metres).
    """
    if not col or col.get("unit_hint") == "percent":
        return 1
    orig = str(col.get("original_name") or "").lower()
    m = re.search(r"[(\[]\s*[$€£₹]?\s*([a-z]+)\s*[)\]]", orig)  # "(M)", "($M)", "[bn]"
    if m and m.group(1) in _SCALE_WORDS:
        return _SCALE_WORDS[m.group(1)]
    tokens = [t for t in re.split(r"[^a-z]+", f"{col.get('name', '')} {orig}".lower()) if t]
    for t in tokens:
        if t in _LONG_SCALE_WORDS or t.startswith("in_") and t[3:] in _LONG_SCALE_WORDS:
            return _SCALE_WORDS[t]
    name_tokens = [t for t in re.split(r"[^a-z]+", str(col.get("name", "")).lower()) if t]
    if col.get("unit_hint") == "currency" and len(name_tokens) > 1 and name_tokens[-1] in _SCALE_WORDS:
        return _SCALE_WORDS[name_tokens[-1]]
    return 1


class WidgetError(ValueError):
    """Spec can't be turned into a valid query."""


# ---------------------------------------------------------------------------
# Profile helpers
# ---------------------------------------------------------------------------
def index_columns(columns: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    return {c["name"]: c for c in columns}


def _col(cols: Dict[str, Dict[str, Any]], name: Optional[str], what: str) -> Dict[str, Any]:
    if not name or name not in cols:
        raise WidgetError(f"Unknown {what} column: {name!r}")
    return cols[name]


def is_numeric(col: Dict[str, Any]) -> bool:
    return col["dtype"] in NUMERIC_DTYPES


def is_time(col: Dict[str, Any]) -> bool:
    return col.get("semantic") == "time"


def is_summable(col: Dict[str, Any]) -> bool:
    """False for numbers where a total or average means nothing: ids and coordinates."""
    return col.get("semantic") != "id" and col.get("geo_type") not in ("latitude", "longitude", "coordinate")


def value_format(col: Optional[Dict[str, Any]], agg: str) -> str:
    """number | currency | percent — used by the frontend + Excel."""
    if agg in ("count", "count_distinct") or col is None:
        return "number"
    return col.get("unit_hint") or "number"


def time_grain(col: Dict[str, Any]) -> str:
    """Pick day / week / month / quarter / year from the column's date range."""
    if col["dtype"] == "integer":       # e.g. a "year" column
        return "year"
    try:
        start = datetime.fromisoformat(str(col["min"])[:19])
        end = datetime.fromisoformat(str(col["max"])[:19])
    except (KeyError, TypeError, ValueError):
        return "month"
    days = (end - start).days
    if days <= 62:
        return "day"
    if days <= 180:
        return "week"
    if days <= 365 * 4:
        return "month"
    if days <= 365 * 10:
        return "quarter"
    return "year"


def time_expr(col: Dict[str, Any], grain: Optional[str] = None) -> str:
    q = quote_ident(col["name"])
    if col["dtype"] == "integer":
        return q
    return f"date_trunc('{grain or time_grain(col)}', {q})::date"


def time_label_expr(col: Dict[str, Any], grain: str) -> str:
    """Human label for a period: 'Oct 2024', '2024 Q3', '2024', '2024-10-05'."""
    if col["dtype"] == "integer":
        return f"{quote_ident(col['name'])}::text"
    e = time_expr(col, grain)
    fmt = {"day": "YYYY-MM-DD", "week": "\"Week of\" YYYY-MM-DD", "month": "Mon YYYY",
           "quarter": "YYYY \"Q\"Q", "year": "YYYY"}[grain]
    return f"to_char({e}, '{fmt}')"


TIME_PARTS = {"hour": ("Hour of day", "to_char({q}, 'HH24:00')", "EXTRACT(hour FROM {q})"),
              "weekday": ("Day of week", "to_char({q}, 'Dy')", "EXTRACT(isodow FROM {q})")}


def _time_part(spec: Dict[str, Any], x: Dict[str, Any]) -> Optional[str]:
    part = spec.get("x_part")
    if not part:
        return None
    if part not in TIME_PARTS:
        raise WidgetError(f"Unknown x_part: {part!r}")
    if x["dtype"] != "datetime" and not (part == "weekday" and x["dtype"] == "date"):
        raise WidgetError(f"{x['name']} has no {part}")
    return part


def agg_expr(agg: str, y: Optional[Dict[str, Any]]) -> str:
    if agg not in AGGS:
        raise WidgetError(f"Unknown aggregation: {agg!r}")
    if agg == "count":
        return "COUNT(*)"
    if y is None:
        raise WidgetError(f"Aggregation {agg} needs a column")
    q = quote_ident(y["name"])
    if agg == "count_distinct":
        return f"COUNT(DISTINCT {q})"
    if not is_numeric(y):
        if agg in ("min", "max"):
            return f"{agg.upper()}({q})"
        raise WidgetError(f"{agg} needs a numeric column, {y['name']} is {y['dtype']}")
    sql = {"sum": "SUM", "avg": "AVG", "min": "MIN", "max": "MAX"}[agg]
    expr = f"{sql}({q})"
    return f"ROUND({expr}::numeric, 2)" if agg == "avg" or y["dtype"] == "float" else expr


def _x_expr(x: Dict[str, Any]) -> str:
    return time_expr(x) if is_time(x) else quote_ident(x["name"])


def _limit(spec: Dict[str, Any], default: int, maximum: int) -> int:
    try:
        n = int(spec.get("limit") or default)
    except (TypeError, ValueError):
        n = default
    return max(1, min(n, maximum))


# ---------------------------------------------------------------------------
# Compiler
# ---------------------------------------------------------------------------
def compile_widget(spec: Dict[str, Any], columns: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Validate a chart spec against the dataset and attach sql + encoding + layout."""
    cols = index_columns(columns)
    wtype = spec.get("type")
    if wtype not in CHART_TYPES:
        raise WidgetError(f"Unknown chart type: {wtype!r}")
    agg = (spec.get("agg") or ("count" if not spec.get("y") else "sum")).lower()
    y = cols.get(spec.get("y")) if spec.get("y") else None
    if spec.get("y") and y is None:
        raise WidgetError(f"Unknown y column: {spec.get('y')!r}")
    if agg != "count" and y is None:
        raise WidgetError("A measure column (y) is required unless agg is count")
    if y is not None and agg in ("sum", "avg") and not is_summable(y):
        raise WidgetError(f"{y['name']} is an identifier or coordinate, it can't be added up or averaged")
    if spec.get("x_part") and wtype not in ("bar", "horizontal_bar", "pie"):
        raise WidgetError(f"{wtype} charts can't group by {spec['x_part']}")
    out = {k: v for k, v in spec.items() if k not in ("sql", "encoding")}
    out["agg"] = agg
    value_name = "value"
    fmt = value_format(y, agg)

    if wtype in ("bar", "horizontal_bar", "pie"):
        x = _col(cols, spec.get("x"), "x")
        if x.get("semantic") not in GROUPABLE and x["dtype"] != "boolean":
            raise WidgetError(f"{x['name']} can't be used as categories")
        series = cols.get(spec.get("series")) if spec.get("series") else None
        if spec.get("series") and series is None:
            raise WidgetError(f"Unknown series column: {spec.get('series')!r}")
        part = _time_part(spec, x)
        if wtype == "pie" or part:
            series = None
        if series is not None:
            if series.get("semantic") not in GROUPABLE - {"time"} or series["name"] == x["name"]:
                raise WidgetError(f"{series['name']} can't be used as a series")
            n = _limit(spec, 10, 25)
            xs, ss, a = _x_expr(x), quote_ident(series["name"]), agg_expr(agg, y)
            sql = (
                f"WITH top_x AS (SELECT {xs} AS k FROM data WHERE {quote_ident(x['name'])} IS NOT NULL "
                f"GROUP BY 1 ORDER BY {a} DESC NULLS LAST LIMIT {n}), "
                f"top_s AS (SELECT {ss} AS k FROM data WHERE {ss} IS NOT NULL "
                f"GROUP BY 1 ORDER BY {a} DESC NULLS LAST LIMIT 5) "
                f"SELECT {xs} AS label, {ss} AS series, {a} AS {value_name} FROM data "
                f"WHERE {xs} IN (SELECT k FROM top_x) AND {ss} IN (SELECT k FROM top_s) "
                f"GROUP BY 1, 2 ORDER BY 1, 2"
            )
            out["series"] = series["name"]
        elif part:
            q = quote_ident(x["name"])
            _, label, order = TIME_PARTS[part]
            n = 24
            sql = (f"SELECT {label.format(q=q)} AS label, {agg_expr(agg, y)} AS {value_name} FROM data "
                   f"WHERE {q} IS NOT NULL GROUP BY {label.format(q=q)}, {order.format(q=q)} ORDER BY {order.format(q=q)}")
            out["series"] = None
        else:
            n = _limit(spec, 8 if wtype == "pie" else 10, 50)
            fetch = 50 if wtype == "pie" else n   # pie: rest is folded into "Other"
            if is_time(x):                        # time on a bar chart: show every period
                fetch = n = 120
            order = "1" if is_time(x) else f"2 DESC NULLS LAST"
            sql = (f"SELECT {_x_expr(x)} AS label, {agg_expr(agg, y)} AS {value_name} FROM data "
                   f"WHERE {quote_ident(x['name'])} IS NOT NULL GROUP BY 1 ORDER BY {order} LIMIT {fetch}")
            out["series"] = None
        out["limit"] = n
        encoding = {"x": "label", "y": value_name, "series": "series" if series is not None else None,
                    "x_type": "time" if is_time(x) and not part else "category", "format": fmt,
                    "x_label": TIME_PARTS[part][0] if part else x["original_name"], "y_label": _y_label(y, agg)}

    elif wtype in ("line", "area"):
        x = _col(cols, spec.get("x"), "x")
        if not is_time(x):
            raise WidgetError(f"{wtype} charts need a time column, {x['name']} isn't one")
        series = cols.get(spec.get("series")) if spec.get("series") else None
        xs, a = time_expr(x), agg_expr(agg, y)
        if series is not None and series.get("semantic") in ("category", "geo") and series["name"] != x["name"]:
            ss = quote_ident(series["name"])
            sql = (f"WITH top_s AS (SELECT {ss} AS k FROM data WHERE {ss} IS NOT NULL "
                   f"GROUP BY 1 ORDER BY {a} DESC NULLS LAST LIMIT 5) "
                   f"SELECT {xs} AS period, {ss} AS series, {a} AS {value_name} FROM data "
                   f"WHERE {quote_ident(x['name'])} IS NOT NULL AND {ss} IN (SELECT k FROM top_s) "
                   f"GROUP BY 1, 2 ORDER BY 1, 2")
            out["series"] = series["name"]
        else:
            sql = (f"SELECT {xs} AS period, {a} AS {value_name} FROM data "
                   f"WHERE {quote_ident(x['name'])} IS NOT NULL GROUP BY 1 ORDER BY 1")
            out["series"] = None
        encoding = {"x": "period", "y": value_name, "series": "series" if out["series"] else None,
                    "x_type": "time", "time_grain": time_grain(x), "format": fmt,
                    "x_label": x["original_name"], "y_label": _y_label(y, agg)}

    elif wtype == "scatter":
        x = _col(cols, spec.get("x"), "x")
        yy = _col(cols, spec.get("y"), "y")
        if not (is_numeric(x) and is_numeric(yy)) or x["name"] == yy["name"]:
            raise WidgetError("scatter needs two different numeric columns")
        if "id" in (x.get("semantic"), yy.get("semantic")):
            raise WidgetError("identifiers can't be plotted as numbers")
        label = cols.get(spec.get("label")) if spec.get("label") else None
        label_sql = f", {quote_ident(label['name'])} AS label" if label else ""
        sql = (f"SELECT {quote_ident(x['name'])} AS x, {quote_ident(yy['name'])} AS y{label_sql} FROM data "
               f"WHERE {quote_ident(x['name'])} IS NOT NULL AND {quote_ident(yy['name'])} IS NOT NULL "
               f"ORDER BY random() LIMIT 1000")
        out.update(agg="none", series=None)
        encoding = {"x": "x", "y": "y", "label": "label" if label else None, "x_type": "number",
                    "x_label": x["original_name"], "y_label": yy["original_name"],
                    "format": yy.get("unit_hint") or "number"}

    elif wtype == "histogram":
        x = _col(cols, spec.get("x") or spec.get("y"), "x")
        if not is_numeric(x):
            raise WidgetError("histogram needs a numeric column")
        if not is_summable(x):
            raise WidgetError(f"{x['name']} is an identifier or coordinate")
        bins = _limit(spec, 20, 50)
        q = quote_ident(x["name"])
        sql = (f"WITH r AS (SELECT MIN({q})::float8 AS lo, MAX({q})::float8 AS hi FROM data), "
               f"b AS (SELECT LEAST(width_bucket({q}::float8, r.lo, r.hi + 1e-9, {bins}), {bins}) AS bucket "
               f"FROM data, r WHERE {q} IS NOT NULL) "
               f"SELECT ROUND((r.lo + (bucket - 1) * (r.hi - r.lo) / {bins})::numeric, 2) AS bin_start, "
               f"ROUND((r.lo + bucket * (r.hi - r.lo) / {bins})::numeric, 2) AS bin_end, COUNT(*) AS {value_name} "
               f"FROM b, r GROUP BY bucket, r.lo, r.hi ORDER BY bucket")
        out.update(x=x["name"], y=None, agg="count", series=None, limit=bins)
        encoding = {"x": "bin_start", "x_end": "bin_end", "y": value_name, "x_type": "number",
                    "format": "number", "x_label": x["original_name"], "y_label": "Count"}

    elif wtype == "heatmap":
        x = _col(cols, spec.get("x"), "x")
        series = _col(cols, spec.get("series"), "series (rows)")
        for c in (x, series):
            if c.get("semantic") not in GROUPABLE:
                raise WidgetError(f"{c['name']} can't be used in a heatmap")
        if x["name"] == series["name"]:
            raise WidgetError("heatmap needs two different columns")
        xs, ss, a = _x_expr(x), _x_expr(series), agg_expr(agg, y)
        sql = (f"WITH tx AS (SELECT {xs} AS k FROM data GROUP BY 1 ORDER BY {a} DESC NULLS LAST LIMIT 12), "
               f"ts AS (SELECT {ss} AS k FROM data GROUP BY 1 ORDER BY {a} DESC NULLS LAST LIMIT 12) "
               f"SELECT {xs} AS x, {ss} AS y, {a} AS {value_name} FROM data "
               f"WHERE {xs} IN (SELECT k FROM tx) AND {ss} IN (SELECT k FROM ts) GROUP BY 1, 2 ORDER BY 1, 2")
        out["series"] = series["name"]
        encoding = {"x": "x", "y": "y", "value": value_name, "format": fmt,
                    "x_label": x["original_name"], "y_label": series["original_name"]}

    elif wtype == "map":
        x = _col(cols, spec.get("x"), "location")
        geo = x.get("geo_type")
        if x.get("semantic") != "geo":
            raise WidgetError(f"{x['name']} isn't a location column")
        if geo == "coordinate":
            raise WidgetError(f"{x['name']} isn't a latitude or longitude")
        if geo in ("latitude", "longitude"):
            lat = next((c for c in columns if c.get("geo_type") == "latitude"), None)
            lon = next((c for c in columns if c.get("geo_type") == "longitude"), None)
            if not (lat and lon):
                raise WidgetError("point map needs both latitude and longitude")
            val = f", {quote_ident(y['name'])} AS {value_name}" if y is not None and is_numeric(y) else ""
            sql = (f"SELECT {quote_ident(lat['name'])} AS lat, {quote_ident(lon['name'])} AS lon{val} FROM data "
                   f"WHERE {quote_ident(lat['name'])} IS NOT NULL AND {quote_ident(lon['name'])} IS NOT NULL LIMIT 2000")
            encoding = {"map_type": "points", "lat": "lat", "lon": "lon",
                        "value": value_name if val else None, "format": fmt}
            out["x"] = lat["name"]
        else:
            sql = (f"SELECT {quote_ident(x['name'])} AS location, {agg_expr(agg, y)} AS {value_name} FROM data "
                   f"WHERE {quote_ident(x['name'])} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC NULLS LAST LIMIT 300")
            encoding = {"map_type": "choropleth", "location": "location", "location_type": geo,
                        "value": value_name, "format": fmt, "value_label": _y_label(y, agg)}
        out["series"] = None

    else:  # table: top N of a label/category by a measure, plus other measures
        x = _col(cols, spec.get("x"), "x")
        if x.get("semantic") not in GROUPABLE:
            raise WidgetError(f"{x['name']} can't be used as table rows")
        n = _limit(spec, 10, 100)
        extra = [c for c in columns if is_numeric(c) and c.get("semantic") == "measure"
                 and c["name"] != (y["name"] if y else None)][:3]
        extra_sql = "".join(
            f", {agg_expr('avg' if c.get('unit_hint') == 'percent' else 'sum', c)} AS {quote_ident(c['name'])}"
            for c in extra)
        sql = (f"SELECT {_x_expr(x)} AS {quote_ident(x['name'])}, {agg_expr(agg, y)} AS {value_name}{extra_sql} "
               f"FROM data WHERE {quote_ident(x['name'])} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC NULLS LAST LIMIT {n}")
        out.update(limit=n, series=None)
        encoding = {"columns": [x["name"], value_name] + [c["name"] for c in extra],
                    "column_labels": [x["original_name"], _y_label(y, agg)] + [c["original_name"] for c in extra],
                    "format": fmt}

    out["sql"] = sql
    out["encoding"] = encoding
    out.setdefault("layout", dict(DEFAULT_LAYOUT.get(wtype, {"w": 6, "h": 4})))
    return out


def _y_label(y: Optional[Dict[str, Any]], agg: str) -> str:
    if agg == "count":
        return "Count"
    name = y["original_name"] if y else ""
    return {"sum": f"Total {name}", "avg": f"Average {name}", "count_distinct": f"Unique {name}",
            "min": f"Min {name}", "max": f"Max {name}"}.get(agg, name)


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------
def to_json_value(v: Any) -> Any:
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() and abs(v) < 2**53 else float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return v


def run_widget(schema: str, widget: Dict[str, Any], timeout_ms: Optional[int] = None) -> Dict[str, Any]:
    """Run a widget's SQL and return {"columns", "rows"} ready for the frontend."""
    result = summarized_query(schema, widget["sql"], max_rows=5000, timeout_ms=timeout_ms)
    columns, rows = result["columns"], result["rows"]

    if widget.get("type") == "pie":
        n = widget.get("limit") or 8
        if len(rows) > n:
            other = sum((r[1] or 0) for r in rows[n - 1:])
            rows = rows[: n - 1] + [["Other", round(other, 2) if isinstance(other, float) else other]]
    return {"columns": columns, "rows": rows}
