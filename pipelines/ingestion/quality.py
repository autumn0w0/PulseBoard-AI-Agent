"""
Data quality report: what a user should know about their file before trusting the charts.

Built from the stored column profile, so it costs no queries and also works for data that
was uploaded before this report existed (duplicates are only known for newer loads).
"""
from typing import Any, Dict, List, Optional

MOSTLY_EMPTY = 0.5     # share of empty cells
SOME_EMPTY = 0.05
PLACEHOLDER_SHARE = 0.05
_PLACEHOLDERS = {"unspecified", "unknown", "not specified", "not available", "not applicable", "undefined",
                 "missing", "tbd", "to be determined", "n.a.", "not provided", "no data"}


def _entry(col: Dict[str, Any], count: int, total: int, **extra: Any) -> Dict[str, Any]:
    return {"name": col["name"], "original_name": col["original_name"], "count": count,
            "share": round(count / total, 4) if total else 0, **extra}


def _placeholder(col: Dict[str, Any]) -> Dict[str, Any]:
    """{"count", "examples"} of values like "Unspecified" among the column's most common values."""
    hits = [t for t in col.get("top_values") or [] if str(t["value"]).strip().lower() in _PLACEHOLDERS]
    return {"count": sum(t["count"] for t in hits), "examples": [t["value"] for t in hits]}


def build_report(columns: List[Dict[str, Any]], row_count: int, raw_rows: Optional[int] = None,
                 duplicate_rows: Optional[int] = None) -> Dict[str, Any]:
    """
    {"summary": {...}, "issues": [{kind, severity, columns: [{name, count, share, examples?}], count?}]}
    severity: warning = can make a chart or total wrong; info = good to know.
    """
    found: Dict[str, List[Dict[str, Any]]] = {k: [] for k in ("invalid", "placeholder", "mostly_empty", "some_empty", "constant")}
    for c in columns:
        empty = c.get("null_count", 0)
        filled = row_count - empty
        if c.get("invalid_count"):
            found["invalid"].append(_entry(c, c["invalid_count"], row_count, dtype=c["dtype"],
                                           examples=c.get("invalid_samples") or []))
        p = _placeholder(c)
        if empty >= MOSTLY_EMPTY * row_count:
            found["mostly_empty"].append(_entry(c, empty, row_count))
        elif p["count"] >= PLACEHOLDER_SHARE * row_count:
            found["placeholder"].append(_entry(c, p["count"], row_count, examples=p["examples"]))
        elif c.get("distinct_count") == 1 and filled > 1:
            value = (c.get("sample_values") or [None])[0]
            found["constant"].append(_entry(c, filled, row_count, examples=[value]))
        elif empty >= SOME_EMPTY * row_count:
            found["some_empty"].append(_entry(c, empty, row_count))

    issues: List[Dict[str, Any]] = []

    def add(kind: str, severity: str, count: Optional[int] = None) -> None:
        cols = sorted(found.get(kind, []), key=lambda e: -e["count"])
        if cols or count:
            issues.append({"kind": kind, "severity": severity, "count": count, "columns": cols})

    blank_rows = raw_rows - row_count if raw_rows is not None else None
    add("invalid", "warning")
    add("duplicate_rows", "warning", duplicate_rows)
    add("placeholder", "warning")
    add("mostly_empty", "info")
    add("some_empty", "info")
    add("constant", "info")
    add("blank_rows", "info", blank_rows)

    cells = row_count * len(columns)
    return {
        "summary": {
            "row_count": row_count, "column_count": len(columns),
            "filled_share": round(1 - sum(c.get("null_count", 0) for c in columns) / cells, 4) if cells else None,
            "invalid_values": sum(c.get("invalid_count") or 0 for c in columns),
            "duplicate_rows": duplicate_rows, "blank_rows": blank_rows,
        },
        "issues": issues,
    }
