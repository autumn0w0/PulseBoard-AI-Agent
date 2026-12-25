"""
Ingestion: uploaded file → typed Postgres table + column profile.

    file bytes ──► DataFrame ──► clean column names ──► detect & convert types
                                                         │
               project schema p_xxx.data  ◄── COPY ──────┘
               datasets.columns (profile) ◄── profile ───┘

The profile is what the dashboard generator and the analyst bot read to
understand the data (no LLM needed for this step).

This module opens the whole file in memory and handles Excel and JSON. CSV and
TSV, which can be much bigger, go through bulk.py; both share the column naming,
the column meanings and the Postgres load defined here.
"""
import io
import re
import unicodedata
import warnings
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import text

from helpers.database.postgres import (
    READONLY_ROLE,
    get_engine,
    quote_ident,
    validate_schema_name,
)
from helpers.logger import get_logger
from pipelines.dashboard.summaries import SUMMARY_COLUMNS

logger = get_logger(__name__)

MAX_COLUMNS = 300
DATA_TABLE = "data"

SUPPORTED_EXTENSIONS = {".csv": "csv", ".tsv": "tsv", ".xlsx": "excel", ".xls": "excel", ".json": "json"}

PG_TYPES = {
    "integer": "BIGINT",
    "float": "DOUBLE PRECISION",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "text": "TEXT",
}

_TRUE = {"true", "yes", "y", "t", "1"}
_FALSE = {"false", "no", "n", "f", "0"}
_NULL_STRINGS = {"", "na", "n/a", "nan", "null", "none", "-", "--", "?", "#n/a"}

_GEO_HINTS = {
    "country": "country", "nation": "country", "state": "state", "province": "state",
"city": "city", "town": "city", "zip": "postal_code",
    "postcode": "postal_code", "postal_code": "postal_code", "pincode": "postal_code",
    "lat": "latitude", "latitude": "latitude", "lon": "longitude", "lng": "longitude",
    "long": "longitude", "longitude": "longitude", "address": "address",
}
_MONEY_HINTS = ("price", "revenue", "sales", "profit", "cost", "amount", "income",
                "salary", "budget", "gross", "spend", "fee", "total", "value",
                "box_office", "earnings", "payment", "expense", "margin", "balance", "usd", "inr", "eur")


# integer columns with these words are amounts, even with few distinct values
_MEASURE_HINTS = {"quantity", "qty", "units", "count", "num", "number", "items", "orders",
                  "age", "runtime", "duration", "minutes", "hours", "days", "seconds",
                  "views", "clicks", "visits", "stock", "inventory", "pages", "weight", "size"}


class IngestionError(ValueError):
    """User-facing problem with the uploaded file."""


# ---------------------------------------------------------------------------
# 1. Read file
# ---------------------------------------------------------------------------
def detect_file_type(filename: str) -> str:
    ext = "." + filename.lower().rsplit(".", 1)[-1] if "." in filename else ""
    ftype = SUPPORTED_EXTENSIONS.get(ext)
    if not ftype:
        raise IngestionError(
            f"Unsupported file type '{ext or filename}'. Use CSV, TSV, Excel (.xlsx/.xls) or JSON."
        )
    return ftype


def read_file(contents: bytes, filename: str) -> pd.DataFrame:
    if not contents:
        raise IngestionError("The file is empty.")

    ftype = detect_file_type(filename)
    buf = io.BytesIO(contents)
    try:
        if ftype in ("csv", "tsv"):
            sep = "\t" if ftype == "tsv" else None  # None → sniff , ; | etc.
            # dtype=str: we do our own type detection; keeps leading zeros, IDs, etc.
            df = None
            for enc in ("utf-8-sig", "latin-1"):
                try:
                    buf.seek(0)
                    df = pd.read_csv(buf, sep=sep, engine="python", dtype=str,
                                     keep_default_na=False, encoding=enc)
                    break
                except UnicodeDecodeError:
                    continue
            if df is None:
                raise IngestionError("Could not decode the CSV file (tried UTF-8 and Latin-1).")
        elif ftype == "excel":
            # First non-empty sheet
            sheets = pd.read_excel(buf, sheet_name=None, dtype=object)
            df = next((s for s in sheets.values() if not s.dropna(how="all").empty), None)
            if df is None:
                raise IngestionError("The Excel file has no data.")
        else:  # json
            raw = pd.read_json(buf)
            df = pd.json_normalize(raw.to_dict("records")) if isinstance(raw, pd.DataFrame) else raw
    except IngestionError:
        raise
    except Exception as e:
        raise IngestionError(f"Could not read the file: {e}") from e

    raw_rows = len(df)
    df = df.dropna(how="all").dropna(axis=1, how="all")
    if df.empty:
        raise IngestionError("No data rows found in the file.")
    if df.shape[1] > MAX_COLUMNS:
        raise IngestionError(f"Too many columns ({df.shape[1]}); the limit is {MAX_COLUMNS}.")
    df = df.reset_index(drop=True)
    df.attrs["raw_rows"] = raw_rows
    return df


def spreadsheet_to_tsv(path: Path, target: Path) -> None:
    """Excel / JSON → the text form bulk.py reads, for combining it with data that's already there."""
    df = read_file(path.read_bytes(), path.name)
    df.to_csv(target, sep="\t", index=False)


# ---------------------------------------------------------------------------
# 2. Column names → safe snake_case Postgres identifiers
# ---------------------------------------------------------------------------
def clean_column_names(names: List[Any]) -> List[str]:
    cleaned, seen = [], {}
    for i, raw in enumerate(names):
        name = str(raw) if raw is not None else ""
        name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
        name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)  # camelCase → camel_Case
        name = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
        if not name or name.startswith("unnamed"):
            name = f"column_{i + 1}"
        if name[0].isdigit():
            name = f"c_{name}"
        name = name[:55]
        base, n = name, seen.get(name, 0)
        while name in seen:
            n += 1
            name = f"{base}_{n}"
        seen[base] = n
        seen[name] = 0
        cleaned.append(name)
    return cleaned


# ---------------------------------------------------------------------------
# 3. Type detection + conversion
# ---------------------------------------------------------------------------
def _normalize_nulls(s: pd.Series) -> pd.Series:
    # Works for both object dtype and pandas' newer string dtype
    if pd.api.types.is_object_dtype(s) or pd.api.types.is_string_dtype(s):
        s = s.astype(object)
        def norm(v: Any) -> Any:
            if isinstance(v, str):
                v = v.strip()
                return None if v.lower() in _NULL_STRINGS else v
            return None if pd.api.types.is_scalar(v) and pd.isna(v) else v

        # build an object column by hand: .map() would turn None back into NaN, stored as the text "nan"
        return pd.Series([norm(v) for v in s], index=s.index, dtype=object, name=s.name)
    return s


def _try_numeric(s: pd.Series) -> Tuple[pd.Series, bool, bool]:
    """Parse numbers like '1,234.50', '$99', '12%', '(45)'. Returns (series, ok, was_percent)."""
    txt = s.dropna().astype(str)
    if txt.empty:
        return s, False, False
    is_pct = bool(txt.str.contains("%", regex=False).mean() > 0.9)
    cleaned = (
        s.astype(str)
        .str.replace(r"^\((.*)\)$", r"-\1", regex=True)         # (45) → -45
        .str.replace(r"[\s,$€£₹¥%]", "", regex=True)
        .where(s.notna(), None)
    )
    num = pd.to_numeric(cleaned, errors="coerce")
    ok = bool(num.notna().sum() >= 0.95 * s.notna().sum())
    if ok and is_pct:
        num = num / 100.0
    return num, ok, is_pct


def _try_datetime(s: pd.Series) -> Tuple[pd.Series, bool]:
    txt = s.dropna().astype(str)
    if txt.empty or not txt.str.contains(r"\d").mean() > 0.9:
        return s, False
    # Plain numbers aren't dates (years like 2021 are handled as integers)
    if txt.str.fullmatch(r"-?\d+(\.\d+)?").mean() > 0.5:
        return s, False
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        parsed = pd.to_datetime(s, errors="coerce", format="mixed")
        if parsed.notna().sum() < 0.95 * s.notna().sum():
            parsed_dayfirst = pd.to_datetime(s, errors="coerce", format="mixed", dayfirst=True)
            if parsed_dayfirst.notna().sum() > parsed.notna().sum():
                parsed = parsed_dayfirst
    ok = bool(parsed.notna().sum() >= 0.95 * s.notna().sum())
    if ok and getattr(parsed.dt, "tz", None) is not None:
        parsed = parsed.dt.tz_convert("UTC").dt.tz_localize(None)
    return parsed, ok


def _invalid(original: pd.Series, parsed: pd.Series) -> Dict[str, Any]:
    """Values that were there but couldn't be read as the column's type (stored as NULL)."""
    bad = original[original.notna() & parsed.isna()].astype(str)
    if bad.empty:
        return {}
    return {"invalid_count": len(bad), "invalid_samples": [v[:80] for v in bad.value_counts().index[:5]]}


def convert_column(s: pd.Series) -> Tuple[pd.Series, str, Dict[str, Any]]:
    """Detect a column's type and convert it. Returns (series, dtype, extra_info)."""
    s = _normalize_nulls(s)
    info: Dict[str, Any] = {}
    non_null = s.dropna()
    if non_null.empty:
        return s.astype(object), "text", info

    # Already-typed columns (Excel/JSON)
    if pd.api.types.is_bool_dtype(s):
        return s.astype("boolean"), "boolean", info
    if pd.api.types.is_datetime64_any_dtype(s):
        dt = pd.to_datetime(s)
        if getattr(dt.dt, "tz", None) is not None:
            dt = dt.dt.tz_convert("UTC").dt.tz_localize(None)
        is_date = (dt.dropna().dt.normalize() == dt.dropna()).all()
        return dt, "date" if is_date else "datetime", info

    # Booleans
    lowered = non_null.astype(str).str.lower().str.strip()
    if lowered.isin(_TRUE | _FALSE).all() and lowered.nunique() <= 2 and \
            not lowered.isin({"0", "1"}).all():
        return s.map(lambda v: None if v is None else str(v).strip().lower() in _TRUE).astype("boolean"), "boolean", info

    # Numbers
    num, ok, is_pct = _try_numeric(s)
    if ok:
        info["is_percent"] = is_pct
        nn = num.dropna()
        # Keep leading-zero codes (zip codes, phone numbers) as text
        has_leading_zero = non_null.astype(str).str.match(r"^0\d").any()
        if has_leading_zero:
            return non_null.astype(str).reindex(s.index), "text", info
        info.update(_invalid(s, num))
        if (nn == nn.round()).all() and nn.abs().max() < 9e15:
            return num.round().astype("Int64"), "integer", info
        return num.astype(float), "float", info

    # Dates
    dt, ok = _try_datetime(s)
    if ok:
        info.update(_invalid(s, dt))
        nn = dt.dropna()
        is_date = (nn.dt.normalize() == nn).all()
        return dt, "date" if is_date else "datetime", info

    return s.map(lambda v: None if v is None else str(v)), "text", info


# ---------------------------------------------------------------------------
# 4. Semantic role (what the column MEANS) — used for charts/KPIs/bot
# ---------------------------------------------------------------------------
def detect_semantic(name: str, dtype: str, s: pd.Series, row_count: int,
                    is_percent: bool = False) -> Dict[str, Any]:
    stats: Dict[str, Any] = {"distinct": int(s.nunique(dropna=True)), "avg_len": 0.0, "code_share": 0.0}
    txt = s.dropna().astype(str)
    if dtype == "text" and len(txt):
        stats["avg_len"] = txt.str.len().mean()
        stats["code_share"] = (txt.str.contains(r"\d") & ~txt.str.contains(" ")).mean()
    return detect_semantic_from_stats(name, dtype, stats, row_count, is_percent)


def detect_semantic_from_stats(name: str, dtype: str, stats: Dict[str, Any], row_count: int,
                               is_percent: bool = False) -> Dict[str, Any]:
    """
    stats: distinct   – number of different values
           avg_len    – average text length
           code_share – share of values that look like codes (a digit, no spaces)
    """
    tokens = set(name.split("_"))
    distinct, avg_len = stats["distinct"], stats["avg_len"]
    out: Dict[str, Any] = {}

    geo = next((_GEO_HINTS[t] for t in tokens if t in _GEO_HINTS), None)
    if geo and dtype in ("text", "float") and not (geo in ("latitude", "longitude") and dtype == "text"):
        return {"semantic": "geo", "geo_type": geo}

    if dtype in ("date", "datetime"):
        return {"semantic": "time"}

    is_id_name = name == "id" or name.endswith("_id") or bool(tokens & {"uuid", "sku"})
    if not is_id_name and dtype == "text" and row_count > 20 and distinct == row_count:
        # every value unique: codes like "ORD-00012" are ids, names like "The Dark Knight" are labels
        is_id_name = stats["code_share"] > 0.8 and avg_len < 40
    if is_id_name:
        return {"semantic": "id"}

    if dtype == "boolean":
        return {"semantic": "category"}

    if dtype in ("integer", "float"):
        if dtype == "integer" and tokens & {"year", "yr"}:
            return {"semantic": "time", "time_grain": "year"}
        if dtype == "integer" and distinct <= 12 and row_count >= 50 and \
                not any(h in name for h in _MONEY_HINTS) and not tokens & _MEASURE_HINTS:
            return {"semantic": "category"}  # e.g. rating 1-5, quarter 1-4
        out["semantic"] = "measure"
        if is_percent or tokens & {"pct", "percent", "percentage", "rate"}:
            out["unit_hint"] = "percent"
        elif any(h in name for h in _MONEY_HINTS):
            out["unit_hint"] = "currency"
        return out

    # text
    if distinct <= max(50, int(0.05 * row_count)) and avg_len < 60:
        return {"semantic": "category"}
    if avg_len >= 60:
        return {"semantic": "free_text"}
    return {"semantic": "label"}  # high-cardinality names (movie title, customer name)


def refine_semantic(col: Dict[str, Any], row_count: int) -> Dict[str, Any]:
    """
    Numbers that must never be added up: identifiers ("unique_key", row numbers) and map
    coordinates. Works on a finished column profile, so it can also update stored ones.
    """
    if col.get("semantic") != "measure":
        return col
    tokens = col["name"].split("_")
    if set(tokens) & {"coordinate", "coordinates", "coord", "coords"}:
        role = {"semantic": "geo", "geo_type": "coordinate"}
    elif col["dtype"] == "integer" and _is_identifier(col, tokens[-1], row_count - col.get("null_count", 0)):
        role = {"semantic": "id"}
    else:
        return col
    return {**{k: v for k, v in col.items() if k != "unit_hint"}, **role}


def _is_identifier(col: Dict[str, Any], last_word: str, filled: int) -> bool:
    if last_word in ("key", "code", "ref"):
        return True
    if col.get("distinct_count") != filled or filled <= 20:
        return False
    # every value is different: a number by name, or a gap-free run such as 1, 2, 3 …
    return last_word in ("no", "nr", "number") or col["max"] - col["min"] + 1 == filled


def _json_safe(v: Any) -> Any:
    if v is None or (isinstance(v, float) and (np.isnan(v) or np.isinf(v))):
        return None
    if isinstance(v, (pd.Timestamp,)):
        return v.isoformat()
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    if v is pd.NA or v is pd.NaT:
        return None
    return v


def _deep_json_safe(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _deep_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_deep_json_safe(v) for v in obj]
    return _json_safe(obj)


def profile_column(name: str, original: str, dtype: str, s: pd.Series,
                   row_count: int, extra: Dict[str, Any]) -> Dict[str, Any]:
    non_null = s.dropna()
    prof: Dict[str, Any] = {
        "name": name,
        "original_name": str(original),
        "dtype": dtype,
        "pg_type": PG_TYPES[dtype],
        "null_count": int(row_count - len(non_null)),
        "distinct_count": int(non_null.nunique()),
        **{k: v for k, v in extra.items() if v},
        **detect_semantic(name, dtype, s, row_count, bool(extra.get("is_percent"))),
    }
    if dtype in ("integer", "float") and len(non_null):
        prof.update(min=_json_safe(non_null.min()), max=_json_safe(non_null.max()),
                    mean=_json_safe(round(float(non_null.mean()), 4)),
                    sum=_json_safe(round(float(non_null.sum()), 4)))
    elif dtype in ("date", "datetime") and len(non_null):
        prof.update(min=_json_safe(non_null.min()), max=_json_safe(non_null.max()))
    if prof["semantic"] in ("category", "geo", "label") or dtype == "boolean":
        top = non_null.astype(str).value_counts().head(10)
        prof["top_values"] = [{"value": k, "count": int(v)} for k, v in top.items()]
    samples = non_null.drop_duplicates().head(5)
    if dtype == "date":
        samples = samples.dt.strftime("%Y-%m-%d")
    prof["sample_values"] = [_json_safe(v) for v in samples.tolist()]
    if dtype == "date" and len(non_null):
        prof["min"], prof["max"] = (str(prof["min"])[:10], str(prof["max"])[:10])
    return refine_semantic(_deep_json_safe(prof), row_count)


def prepare_dataframe(df: pd.DataFrame) -> Tuple[pd.DataFrame, List[Dict[str, Any]]]:
    """Clean names, convert types and build the column profile."""
    originals = list(df.columns)
    df.columns = clean_column_names(originals)
    row_count = len(df)
    out, profile = {}, []
    for name, original in zip(df.columns, originals):
        series, dtype, extra = convert_column(df[name])
        out[name] = series
        profile.append(profile_column(name, original, dtype, series, row_count, extra))
    return pd.DataFrame(out), profile


# ---------------------------------------------------------------------------
# 5. Write to Postgres (schema per project, COPY for speed)
# ---------------------------------------------------------------------------
def _to_copy_value(v: Any, dtype: str) -> Any:
    if v is None or v is pd.NA or v is pd.NaT or (isinstance(v, float) and np.isnan(v)):
        return None
    if dtype == "date":
        return v.date() if hasattr(v, "date") else v
    if dtype == "datetime":
        return v.to_pydatetime() if hasattr(v, "to_pydatetime") else v
    if dtype == "integer":
        return int(v)
    if dtype == "float":
        return float(v)
    if dtype == "boolean":
        return bool(v)
    return str(v)


def load_table(schema: str, profile: List[Dict[str, Any]], feed: Callable[[Any], None],
               copy_options: str = "") -> None:
    """
    Fill <schema>.data. `feed` gets the psycopg COPY object and writes all rows to it.

    Rows go into a new table that replaces the old one at the end, in one transaction:
    queries keep working on the old data during a long load, and a failed load changes nothing.
    """
    validate_schema_name(schema)
    cols_sql = ", ".join(f"{quote_ident(c['name'])} {c['pg_type']}" for c in profile)
    col_list = ", ".join(quote_ident(c["name"]) for c in profile)
    options = f" WITH ({copy_options})" if copy_options else ""
    new = f"{schema}.{DATA_TABLE}_new"

    raw = get_engine().raw_connection()  # psycopg3 connection → fast COPY
    try:
        with raw.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cur.execute(f"DROP TABLE IF EXISTS {new}")
            cur.execute(f"CREATE TABLE {new} ({cols_sql})")
            with cur.copy(f"COPY {new} ({col_list}) FROM STDIN{options}") as copy:
                feed(copy)
            cur.execute(f"ANALYZE {new}")
            cur.execute(f"DROP TABLE IF EXISTS {schema}.{DATA_TABLE}")
            cur.execute(f"DROP TABLE IF EXISTS {schema}.summary")  # results computed from the old rows
            cur.execute(f"CREATE TABLE {schema}.summary ({SUMMARY_COLUMNS})")
            cur.execute(f"ALTER TABLE {new} RENAME TO {DATA_TABLE}")
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {READONLY_ROLE}")
            cur.execute(f"GRANT SELECT ON {schema}.{DATA_TABLE} TO {READONLY_ROLE}")
        raw.commit()
    except BaseException:
        raw.rollback()
        raise
    finally:
        raw.close()


def write_table(schema: str, df: pd.DataFrame, profile: List[Dict[str, Any]]) -> int:
    """(Re)create <schema>.data from a DataFrame. Returns rows written."""
    dtypes = [c["dtype"] for c in profile]

    def feed(copy) -> None:
        for row in df.itertuples(index=False, name=None):
            copy.write_row([_to_copy_value(v, t) for v, t in zip(row, dtypes)])

    load_table(schema, profile, feed)
    return len(df)


def drop_project_schema(schema: str) -> None:
    validate_schema_name(schema)
    with get_engine().begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def ingest_file(schema: str, contents: bytes, filename: str) -> Dict[str, Any]:
    """
    Full in-memory ingestion. Returns {"row_count", "raw_rows", "duplicate_rows", "columns" (profile)}.
    Raises IngestionError for problems the user should see.
    """
    df = read_file(contents, filename)
    raw_rows = df.attrs["raw_rows"]
    df, profile = prepare_dataframe(df)
    rows = write_table(schema, df, profile)
    logger.info(f"Ingested {rows} rows x {len(profile)} cols into {schema}.{DATA_TABLE}")
    return {"row_count": rows, "raw_rows": raw_rows, "duplicate_rows": int(df.duplicated().sum()), "columns": profile}
