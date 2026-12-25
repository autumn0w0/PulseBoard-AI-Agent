"""
Dashboard → Excel workbook.

    Summary   project info + every KPI card
    1 sheet per chart   the chart's data as a table (+ a native Excel chart for bar/line/area/pie)
    Data      the uploaded data (first 100,000 rows)

Written row by row (openpyxl write-only mode), so memory doesn't grow with the data.
"""
import io
import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.chart import AreaChart, BarChart, LineChart, PieChart, Reference
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

from helpers.database.postgres import stream_readonly_query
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


def _cell(ws, value: Any, font: Optional[Font] = None, fill: Optional[PatternFill] = None,
          number_format: Optional[str] = None) -> WriteOnlyCell:
    cell = WriteOnlyCell(ws, value=_clean(value))
    if font:
        cell.font = font
    if fill:
        cell.fill = fill
    if number_format:
        cell.number_format = number_format
    return cell


def _header(ws, values: List[Any]) -> List[WriteOnlyCell]:
    return [_cell(ws, v, HEADER_FONT, HEADER_FILL) for v in values]


def _set_widths(ws, rows: Iterable[List[Any]], max_width: int = 50) -> None:
    """Column widths have to be set before the first row is written."""
    widths: Dict[int, int] = {}
    for row in rows:
        for i, v in enumerate(row, 1):
            if v is not None:
                widths[i] = max(widths.get(i, 8), len(str(v)))
    for i, w in widths.items():
        ws.column_dimensions[get_column_letter(i)].width = min(max(10, w + 2), max_width)


def _clean(v: Any) -> Any:
    """Excel files can't hold control characters."""
    return ILLEGAL_CHARACTERS_RE.sub("", v) if isinstance(v, str) else v


def _excel_value(v: Any) -> Any:
    if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}(T.*)?", v):
        try:
            return datetime.fromisoformat(v[:19])
        except ValueError:
            return v
    return v


def _pivot_series(rows: List[List[Any]]) -> Tuple[List[str], List[List[Any]]]:
    """[(label, series, value)] → header + wide rows, one column per series."""
    series = []
    table: Dict[Any, Dict[Any, Any]] = {}
    for label, s, v in rows:
        if s not in series:
            series.append(s)
        table.setdefault(label, {})[s] = v
    return [str(s) for s in series], [[lbl] + [vals.get(s) for s in series] for lbl, vals in table.items()]


def _write_summary(ws, project: Dict[str, Any], dataset: Dict[str, Any], widgets: List[Dict[str, Any]]) -> None:
    header = ["Metric", "Value", "Detail", "Change vs previous"]
    kpis = []
    for w in (w for w in widgets if w["type"] == "kpi"):
        d = w.get("data") or {}
        change = d.get("change_pct")
        kpis.append([w["title"], d.get("value"), d.get("label") or w.get("subtitle"),
                     None if change is None else change / 100, w.get("format")])
    charts = [[w["title"], None, w.get("description")] for w in widgets if w["type"] != "kpi"]
    _set_widths(ws, [header] + [k[:4] for k in kpis] + charts, 60)

    ws.append([_cell(ws, project["name"], TITLE_FONT)])
    ws.append([_clean(f"Domain: {project['domain']}  ·  Source file: {dataset['filename']}  ·  Rows: {dataset['row_count']:,}")])
    ws.append([f"Exported {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC by PulseBoard"])
    ws.append([])
    ws.append(_header(ws, header))
    for title, value, detail, change, fmt in kpis:
        number = NUMBER_FORMATS.get(fmt, NUMBER_FORMATS["number"]) if isinstance(value, (int, float)) else None
        ws.append([_clean(title), _cell(ws, value, number_format=number), _clean(detail),
                   None if change is None else _cell(ws, change, number_format="+0.0%;-0.0%")])
    ws.append([])
    ws.append([_cell(ws, "Charts", Font(bold=True))])
    for row in charts:
        ws.append([_clean(v) for v in row])


def _write_chart_sheet(ws, w: Dict[str, Any]) -> None:
    enc, data = w.get("encoding", {}), w.get("data") or {"columns": [], "rows": []}
    start = 4  # header row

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

    _set_widths(ws, [[w.get("title")], header] + rows)
    ws.append([_cell(ws, w.get("title"), TITLE_FONT)])
    ws.append([_clean(w.get("description"))])
    ws.append([])
    ws.append(_header(ws, header))
    fmt = NUMBER_FORMATS.get(enc.get("format", "number"), NUMBER_FORMATS["number"])
    for row in rows:
        out = []
        for i, v in enumerate(row):
            value = _excel_value(v)
            if isinstance(v, (int, float)) and i > 0:
                out.append(_cell(ws, value, number_format=fmt))
            elif isinstance(value, datetime):
                out.append(_cell(ws, value, number_format="yyyy-mm-dd"))
            else:
                out.append(_clean(value))
        ws.append(out)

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


def _write_data(ws, schema: str, dataset: Dict[str, Any]) -> None:
    batches = stream_readonly_query(schema, "SELECT * FROM data", max_rows=RAW_DATA_LIMIT, timeout_ms=60000)
    columns, first = next(batches)
    names = {c["name"]: c["original_name"] for c in dataset["columns"]}
    header = [names.get(c, c) for c in columns]
    ws.freeze_panes = "A2"
    _set_widths(ws, [header] + first[:200], 40)
    ws.append(_header(ws, header))
    written = 0
    while first:
        for row in first:
            ws.append([v if hasattr(v, "year") else _clean(to_json_value(v)) for v in row])
        written += len(first)
        _, first = next(batches, (None, []))
    if written < dataset["row_count"]:
        ws.append([])
        ws.append([f"Only the first {RAW_DATA_LIMIT:,} rows are included."])


def build_workbook(project: Dict[str, Any], dataset: Dict[str, Any], widgets: List[Dict[str, Any]]) -> bytes:
    """widgets = rendered widgets (with data). Returns .xlsx bytes."""
    wb = Workbook(write_only=True)
    used: set = set()
    _write_summary(wb.create_sheet(_sheet_name("Summary", used)), project, dataset, widgets)
    for w in (w for w in widgets if w["type"] != "kpi" and w.get("data")):
        _write_chart_sheet(wb.create_sheet(_sheet_name(w["title"], used)), w)
    _write_data(wb.create_sheet(_sheet_name("Data", used)), project["schema_name"], dataset)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
