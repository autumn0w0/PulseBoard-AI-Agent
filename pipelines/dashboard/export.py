"""
Dashboard → Excel workbook.

    Summary   project info + every KPI card
    1 sheet per chart   the chart's data as a table (+ a native Excel chart for bar/line/area/pie)
    Data      the uploaded data (first 100,000 rows)
"""
import io
import re
from datetime import datetime, timezone
from typing import Any, Dict, List

from openpyxl import Workbook
from openpyxl.chart import AreaChart, BarChart, LineChart, PieChart, Reference
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from helpers.database.postgres import run_readonly_query
from pipelines.dashboard.widgets import to_json_value

RAW_DATA_LIMIT = 100_000
HEADER_FILL = PatternFill("solid", fgColor="1F2937")
HEADER_FONT = Font(bold=True, color="FFFFFF")
TITLE_FONT = Font(bold=True, size=14)
NUMBER_FORMATS = {"currency": "#,##0.00", "percent": "0.0%", "number": "#,##0.##"}


def _sheet_name(title: str, used: set) -> str:
    base = re.sub(r"[\[\]:*?/\\]", "", title).strip()[:28] or "Chart"
    name, n = base, 1
    while name.lower() in used:
        n += 1
        name = f"{base[:25]} ({n})"
    used.add(name.lower())
    return name


def _header(ws, row: int, values: List[str]) -> None:
    for i, v in enumerate(values, 1):
        cell = ws.cell(row=row, column=i, value=v)
        cell.fill, cell.font = HEADER_FILL, HEADER_FONT


def _autosize(ws, max_width: int = 50) -> None:
    for col in ws.columns:
        width = max((len(str(c.value)) for c in col if c.value is not None), default=8)
        ws.column_dimensions[get_column_letter(col[0].column)].width = min(max(10, width + 2), max_width)


def _excel_value(v: Any) -> Any:
    if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}(T.*)?", v):
        try:
            return datetime.fromisoformat(v[:19])
        except ValueError:
            return v
    return v


def _pivot_series(rows: List[List[Any]]) -> (List[str], List[List[Any]]):
    """[(label, series, value)] → header + wide rows, one column per series."""
    series = []
    table: Dict[Any, Dict[Any, Any]] = {}
    for label, s, v in rows:
        if s not in series:
            series.append(s)
        table.setdefault(label, {})[s] = v
    return [str(s) for s in series], [[lbl] + [vals.get(s) for s in series] for lbl, vals in table.items()]


def _write_chart_sheet(ws, w: Dict[str, Any]) -> None:
    enc, data = w.get("encoding", {}), w.get("data") or {"columns": [], "rows": []}
    ws["A1"], ws["A1"].font = w.get("title"), TITLE_FONT
    if w.get("description"):
        ws["A2"] = w["description"]
    start = 4

    cols, rows = data["columns"], data["rows"]
    if enc.get("series") and len(cols) == 3 and w["type"] != "heatmap":
        series_names, rows = _pivot_series(rows)
        header = [enc.get("x_label") or cols[0]] + series_names
    elif w["type"] == "table":
        header = enc.get("column_labels") or cols
    elif w["type"] == "heatmap":
        header = [enc.get("x_label") or "x", enc.get("y_label") or "y", "Value"]
    else:
        nice = {"label": enc.get("x_label"), "period": enc.get("x_label"), "value": enc.get("y_label") or "Value",
                "location": "Location", "bin_start": "From", "bin_end": "To", "x": enc.get("x_label"),
                "y": enc.get("y_label")}
        header = [nice.get(c) or c for c in cols]

    _header(ws, start, header)
    fmt = NUMBER_FORMATS.get(enc.get("format", "number"), NUMBER_FORMATS["number"])
    for r_i, row in enumerate(rows, start + 1):
        for c_i, v in enumerate(row, 1):
            cell = ws.cell(row=r_i, column=c_i, value=_excel_value(v))
            if isinstance(v, (int, float)) and c_i > 1:
                cell.number_format = fmt
            elif isinstance(cell.value, datetime):
                cell.number_format = "yyyy-mm-dd"
    _autosize(ws)

    # Native Excel chart for the simple types
    n_rows, n_cols = len(rows), len(header)
    if n_rows < 1 or w["type"] not in ("bar", "horizontal_bar", "line", "area", "pie"):
        return
    chart = {"bar": BarChart, "horizontal_bar": BarChart, "line": LineChart,
             "area": AreaChart, "pie": PieChart}[w["type"]]()
    if w["type"] == "horizontal_bar":
        chart.type = "bar"
    chart.title = w.get("title")
    last_col = 2 if w["type"] == "pie" else n_cols
    values = Reference(ws, min_col=2, max_col=last_col, min_row=start, max_row=start + n_rows)
    cats = Reference(ws, min_col=1, min_row=start + 1, max_row=start + n_rows)
    chart.add_data(values, titles_from_data=True)
    chart.set_categories(cats)
    chart.height, chart.width = 9, 18
    ws.add_chart(chart, f"{get_column_letter(n_cols + 2)}{start}")


def build_workbook(project: Dict[str, Any], dataset: Dict[str, Any], widgets: List[Dict[str, Any]]) -> bytes:
    """widgets = rendered widgets (with data). Returns .xlsx bytes."""
    wb = Workbook()
    used: set = set()

    # Summary
    ws = wb.active
    ws.title = _sheet_name("Summary", used)
    ws["A1"], ws["A1"].font = project["name"], TITLE_FONT
    ws["A2"] = f"Domain: {project['domain']}  ·  Source file: {dataset['filename']}  ·  Rows: {dataset['row_count']:,}"
    ws["A3"] = f"Exported {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC by PulseBoard"
    _header(ws, 5, ["Metric", "Value", "Detail", "Change vs previous"])
    r = 6
    for w in (w for w in widgets if w["type"] == "kpi"):
        d = w.get("data") or {}
        ws.cell(row=r, column=1, value=w["title"])
        v = ws.cell(row=r, column=2, value=d.get("value"))
        if isinstance(d.get("value"), (int, float)):
            v.number_format = NUMBER_FORMATS.get(w.get("format"), NUMBER_FORMATS["number"])
        ws.cell(row=r, column=3, value=d.get("label") or w.get("subtitle"))
        if d.get("change_pct") is not None:
            ws.cell(row=r, column=4, value=d["change_pct"] / 100).number_format = "+0.0%;-0.0%"
        r += 1
    r += 1
    ws.cell(row=r, column=1, value="Charts").font = Font(bold=True)
    for w in (w for w in widgets if w["type"] != "kpi"):
        r += 1
        ws.cell(row=r, column=1, value=w["title"])
        ws.cell(row=r, column=3, value=w.get("description"))
    _autosize(ws, 60)

    # One sheet per chart
    for w in (w for w in widgets if w["type"] != "kpi" and w.get("data")):
        _write_chart_sheet(wb.create_sheet(_sheet_name(w["title"], used)), w)

    # Raw data
    ws = wb.create_sheet(_sheet_name("Data", used))
    raw = run_readonly_query(project["schema_name"], "SELECT * FROM data", max_rows=RAW_DATA_LIMIT, timeout_ms=60000)
    names = {c["name"]: c["original_name"] for c in dataset["columns"]}
    _header(ws, 1, [names.get(c, c) for c in raw["columns"]])
    date_cols = [i + 1 for i, c in enumerate(raw["columns"])
                 if next((x["dtype"] for x in dataset["columns"] if x["name"] == c), "") in ("date", "datetime")]
    for row in raw["rows"]:
        ws.append([to_json_value(v) if not hasattr(v, "year") else v for v in row])
    for col in date_cols:
        letter = get_column_letter(col)
        for cell in ws[letter][1:]:
            cell.number_format = "yyyy-mm-dd"
    if raw["truncated"]:
        ws.cell(row=ws.max_row + 2, column=1, value=f"Only the first {RAW_DATA_LIMIT:,} rows are included.")
    ws.freeze_panes = "A2"
    _autosize(ws, 40)

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
