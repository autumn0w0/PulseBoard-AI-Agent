"""
CSV / TSV ingestion for files of any size.

DuckDB does the work from disk, inside a fixed memory budget, so the file never
has to fit in memory:

    upload.csv ──► raw.parquet ──► detect types ──► clean.parquet ──► profile
                   (all text,      (sample, then     (typed)    └───► COPY into
                    kept)           check every row)                  p_xxx.data

Adding or updating rows (Merge) combines the raw copies of the old and new file and runs
the same steps on the result, so types, counts and quality checks are right for all rows.

Column names, the meaning of each column and the Postgres table are shared with
the in-memory path in ingest.py.
"""
import codecs
import csv
import io
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import duckdb

from helpers.logger import get_logger
from pipelines.ingestion.ingest import (
    _FALSE,
    _NULL_STRINGS,
    _TRUE,
    MAX_COLUMNS,
    PG_TYPES,
    IngestionError,
    _deep_json_safe,
    clean_column_names,
    detect_semantic_from_stats,
    load_table,
    refine_semantic,
    spreadsheet_to_tsv,
)

logger = get_logger(__name__)
ProgressFn = Callable[[int, str], None]

MEMORY_LIMIT = os.getenv("INGEST_MEMORY_LIMIT", "1GB")
SAMPLE_ROWS = 20_000
MIN_VALID = 0.95  # share of values that must parse for a column to become a number / date
DELIMITERS = (",", ";", "\t", "|")

DUCK_TYPES = {"integer": "BIGINT", "float": "DOUBLE", "boolean": "BOOLEAN",
              "date": "DATE", "datetime": "TIMESTAMP", "text": "VARCHAR"}

# ---------------------------------------------------------------------------
# Date formats. Two-digit years come first: %Y would read "20" as the year 20.
# ---------------------------------------------------------------------------
_TIMES = ("", " %H:%M", " %H:%M:%S", " %H:%M:%S.%f", " %I:%M %p", " %I:%M:%S %p")
_MONTH_FIRST = [f"%m{s}%d{s}{y}" for y in ("%y", "%Y") for s in "/-."]
_DAY_FIRST = [f"%d{s}%m{s}{y}" for y in ("%y", "%Y") for s in "/-."]
_NAMED = ["%d-%b-%y", "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y",
          "%b %d %Y", "%B %d %Y", "%a %b %d %Y", "%A, %B %d, %Y", "%b %Y", "%B %Y", "%b-%y", "%b-%Y",
          "%Y.%m.%d", "%Y-%m", "%Y/%m"]


def _with_times(formats: List[str]) -> List[str]:
    return [f + t for t in _TIMES for f in formats]


# ---------------------------------------------------------------------------
# SQL helpers
# ---------------------------------------------------------------------------
def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _in(values) -> str:
    return "(" + ", ".join(_lit(v) for v in sorted(values)) + ")"


def _write_in_order(con: duckdb.DuckDBPyConnection, copy_sql: str) -> None:
    """
    Run a COPY … TO that keeps the file's row order. With several threads DuckDB sometimes
    writes blocks out of order, and sorting big files needs far more memory than one thread.
    """
    con.execute("SET threads = 1")
    try:
        con.execute(copy_sql)
    finally:
        con.execute("RESET threads")


_WS = "' ' || chr(9) || chr(10) || chr(13) || chr(160)"  # space, tab, newlines, non-breaking space


def _norm(col: str) -> str:
    """Trimmed text, with "", "N/A", "null", "-" … as NULL (Postgres can't store NUL characters)."""
    t = f"trim(replace({_ident(col)}, chr(0), ''), {_WS})"
    return f"CASE WHEN lower({t}) IN {_in(_NULL_STRINGS)} THEN NULL ELSE {t} END"


def _number(v: str) -> str:
    """'1,234.50', '$99', '12%', '(45)' → DOUBLE, or NULL when it isn't a number."""
    c = (rf"regexp_replace(regexp_replace({v}, '^\((.*)\)$', '-\1'), "
         rf"'[\s,$€£₹¥%]', '', 'g')")
    n = (rf"CASE WHEN regexp_full_match({c}, '[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?') "
         rf"THEN TRY_CAST({c} AS DOUBLE) END")
    return f"(CASE WHEN isfinite({n}) THEN {n} END)"


def _sane(ts: str) -> str:
    return f"CASE WHEN year({ts}) BETWEEN 1000 AND 9999 THEN {ts} END"


def _iso_date(v: str) -> str:
    # through TIMESTAMPTZ so that offsets are applied (session time zone is UTC)
    guarded = f"CASE WHEN regexp_matches({v}, '^\\d{{4}}[-/]') THEN {v} END"
    return _sane(f"CAST(TRY_CAST({guarded} AS TIMESTAMPTZ) AS TIMESTAMP)")


def _date(v: str, iso: bool, formats: List[str]) -> str:
    parts = [_iso_date(v)] if iso else []
    if formats:
        parts.append(_sane(f"try_strptime({v}, [{', '.join(_lit(f) for f in formats)}])"))
    return f"COALESCE({', '.join(parts)})" if parts else "CAST(NULL AS TIMESTAMP)"


# ---------------------------------------------------------------------------
# 1. Look at the file: encoding, delimiter, header
# ---------------------------------------------------------------------------
def detect_encoding(path: Path) -> str:
    """utf-8 if the whole file is valid UTF-8, otherwise latin-1."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    with open(path, "rb") as f:
        try:
            while chunk := f.read(8 * 1024 * 1024):
                decoder.decode(chunk)
            decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            return "latin-1"
    return "utf-8"


def _detect_delimiter(text: str) -> str:
    best, best_score = ",", 0.0
    for d in DELIMITERS:
        rows = [r for r in csv.reader(io.StringIO(text, newline=""), delimiter=d) if r][:200]
        if not rows or len(rows[0]) < 2:
            continue
        width = len(rows[0])
        # how many rows agree with the header matters more than how many columns there are
        score = (sum(len(r) == width for r in rows) / len(rows)) ** 2 * min(width, 5)
        if score > best_score:
            best, best_score = d, score
    return best


def read_header(path: Path, file_type: str, encoding: str) -> Tuple[str, List[str], int]:
    """Returns (delimiter, column names as written in the file, blank lines before the header)."""
    codec = "utf-8-sig" if encoding == "utf-8" else encoding
    with open(path, encoding=codec, newline="") as f:
        text = f.read(256 * 1024)
        if f.read(1) and "\n" in text:
            text = text[: text.rindex("\n") + 1]  # don't judge a row that was cut in half
    skip = 0
    lines = text.splitlines(keepends=True)
    while skip < len(lines) and not lines[skip].strip():
        skip += 1
    body = "".join(lines[skip:])
    if not body.strip():
        raise IngestionError("The file is empty.")
    delimiter = "\t" if file_type == "tsv" else _detect_delimiter(body)
    header = next(csv.reader(io.StringIO(body, newline=""), delimiter=delimiter))
    if len(header) > MAX_COLUMNS:
        raise IngestionError(f"Too many columns ({len(header)}); the limit is {MAX_COLUMNS}.")
    return delimiter, header, skip


# ---------------------------------------------------------------------------
# 2. Raw layer: the file as received, in Parquet
# ---------------------------------------------------------------------------
def _csv_error(e: Exception) -> IngestionError:
    msg = str(e)
    line = re.search(r"Line: (\d+)", msg)
    where = f" on line {int(line.group(1)):,}" if line else ""
    cols = re.search(r"Expected Number of Columns: (\d+) Found: (\d+)", msg)
    if cols:
        return IngestionError(f"Could not read the file: expected {cols.group(1)} columns{where} "
                              f"but found {cols.group(2)}.")
    return IngestionError(f"Could not read the file: there is a formatting problem{where}, "
                          "often a missing or extra quote.")


def csv_to_raw(con: duckdb.DuckDBPyConnection, path: Path, raw: Path, names: List[str],
               delimiter: str, encoding: str, skip: int) -> None:
    columns = ", ".join(f"{_lit(n)}: 'VARCHAR'" for n in names)
    base = (f"auto_detect=false, header=true, delim={_lit(delimiter)}, quote='\"', escape='\"', "
            f"skip={skip}, encoding={_lit(encoding)}, columns={{{columns}}}")
    # strict and parallel first; then allow short rows; then allow stray quotes
    attempts = ["", ", null_padding=true, parallel=false",
                ", null_padding=true, parallel=false, strict_mode=false"]
    for i, extra in enumerate(attempts):
        try:
            _write_in_order(con, f"COPY (SELECT * FROM read_csv({_lit(str(path))}, {base}{extra})) "
                                 f"TO {_lit(str(raw))} (FORMAT parquet, COMPRESSION zstd)")
            return
        except duckdb.InvalidInputException as e:
            too_wide = re.search(r"Expected Number of Columns: (\d+) Found: (\d+)", str(e))
            if i == len(attempts) - 1 or (too_wide and int(too_wide[2]) > int(too_wide[1])):
                raise _csv_error(e) from e
            logger.info(f"CSV needs a more lenient read: {str(e).splitlines()[0]}")


def read_to_raw(con: duckdb.DuckDBPyConnection, path: Path, file_type: str, raw: Path) -> Tuple[List[str], List[str]]:
    """Any supported file → raw Parquet. Removes `path`. Returns (column names, names as written in the file)."""
    if file_type not in ("csv", "tsv"):
        tsv = path.with_suffix(".tsv")
        spreadsheet_to_tsv(path, tsv)
        path.unlink()
        path, file_type = tsv, "tsv"
    encoding = detect_encoding(path)
    delimiter, originals, skip = read_header(path, file_type, encoding)
    names = clean_column_names(originals)
    originals = [o.strip() or n for o, n in zip(originals, names)]  # columns without a title
    csv_to_raw(con, path, raw, names, delimiter, encoding, skip)
    path.unlink()  # the Parquet copy holds the same values in a fraction of the space
    return names, originals


# ---------------------------------------------------------------------------
# Combine with the rows that are already there
# ---------------------------------------------------------------------------
@dataclass
class Merge:
    """Add a file's rows to a project's data. With a key, rows with the same key are replaced."""
    raw: Path                       # raw copy of the current data
    columns: List[Dict[str, Any]]   # its column profile
    row_count: int
    key: Optional[str] = None


def _key(col: str) -> str:
    # Excel turns 1001 into 1001.0
    return rf"regexp_replace({_norm(col)}, '^(-?\d+)\.0+$', '\1')"


def _title_list(titles: List[str]) -> str:
    return ", ".join(titles[:5]) + (f" and {len(titles) - 5} more" if len(titles) > 5 else "")


def merge_raw(con: duckdb.DuckDBPyConnection, merge: Merge, base: Path, new: Path, names: List[str],
              originals: List[str], out: Path) -> Tuple[List[str], List[str], Dict[str, int]]:
    """Write old + new rows to `out`. Returns (names, originals, {"replaced", "rows_updated"})."""
    titles = {c["name"]: c["original_name"] for c in merge.columns}
    missing = [n for n in titles if n not in names]
    extra = [n for n in names if n not in titles]
    if len(missing) > len(titles) / 2:
        raise IngestionError("This file doesn't match the current data: it's missing "
                             f"{len(missing)} of {len(titles)} columns ({_title_list([titles[n] for n in missing])}).")
    if merge.key and missing:  # replacing a row would wipe these values
        raise IngestionError(f"To update rows, the file needs every column. Missing: {_title_list([titles[n] for n in missing])}.")
    if len(titles) + len(extra) > MAX_COLUMNS:
        raise IngestionError(f"Too many columns ({len(titles) + len(extra)}); the limit is {MAX_COLUMNS}.")

    everything = list(titles) + extra
    con.execute(f"CREATE OR REPLACE TEMP VIEW old_rows AS SELECT * FROM read_parquet({_lit(str(base))})")
    con.execute(f"CREATE OR REPLACE TEMP VIEW new_rows AS SELECT * FROM read_parquet({_lit(str(new))}, file_row_number=true)")
    keep_old = keep_new = ""
    stats = {"replaced": 0, "rows_updated": 0}
    if merge.key:
        k = _key(merge.key)
        # the last row wins when a key appears more than once in the file
        con.execute(f"CREATE OR REPLACE TEMP TABLE new_keys AS SELECT {k} AS k, MAX(file_row_number) AS pos "
                    f"FROM new_rows WHERE {k} IS NOT NULL GROUP BY 1")
        if not con.execute("SELECT COUNT(*) FROM new_keys").fetchone()[0]:
            raise IngestionError(f"\"{titles[merge.key]}\" is empty in this file, so rows can't be matched.")
        stats["replaced"], stats["rows_updated"] = con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT k) FROM (SELECT {k} AS k FROM old_rows) JOIN new_keys USING (k)").fetchone()
        keep_old = f"WHERE {k} IS NULL OR {k} NOT IN (SELECT k FROM new_keys)"
        keep_new = f"WHERE {k} IS NULL OR file_row_number IN (SELECT pos FROM new_keys)"

    def pick(have) -> str:
        return ", ".join(_ident(n) if n in have else f"NULL::VARCHAR AS {_ident(n)}" for n in everything)

    _write_in_order(con, f"COPY (SELECT {pick(titles)} FROM old_rows {keep_old} UNION ALL "
                         f"SELECT {pick(names)} FROM new_rows {keep_new}) "
                         f"TO {_lit(str(out))} (FORMAT parquet, COMPRESSION zstd)")
    by_name = dict(zip(names, originals))
    return everything, [titles.get(n) or by_name[n] for n in everything], stats


def check_types_kept(con: duckdb.DuckDBPyConnection, merge: Merge, types: Dict[str, Dict[str, Any]]) -> None:
    """Refuse a file that would turn a number or date column into text: every chart on it would break."""
    for c in merge.columns:
        if c.get("semantic") not in ("measure", "time") or types[c["name"]]["dtype"] != "text" or c["dtype"] == "text":
            continue
        example = ""
        if c["dtype"] in ("integer", "float"):
            bad = con.execute(f"SELECT v FROM (SELECT {_norm(c['name'])} AS v FROM new_rows) "
                              f"WHERE v IS NOT NULL AND {_number('v')} IS NULL LIMIT 1").fetchone()
            example = f' such as "{bad[0][:40]}"' if bad else ""
        kind = "numbers" if c["dtype"] in ("integer", "float") else "dates"
        raise IngestionError(f"\"{c['original_name']}\" holds {kind}, but too many values in this file aren't{example}. "
                             "Fix the file, or replace all data instead.")


# ---------------------------------------------------------------------------
# 3. Type detection: guess from a sample, then check the guess on every row
# ---------------------------------------------------------------------------
def _guess(con: duckdb.DuckDBPyConnection, col: str) -> Dict[str, Any]:
    con.execute(f"CREATE OR REPLACE TEMP TABLE v AS SELECT * FROM (SELECT {_norm(col)} AS v FROM sample) WHERE v IS NOT NULL")
    if con.execute("SELECT COUNT(*) FROM v").fetchone()[0] < 100:  # mostly empty: look further
        con.execute(f"CREATE OR REPLACE TEMP TABLE v AS SELECT * FROM (SELECT {_norm(col)} AS v FROM raw) "
                    f"WHERE v IS NOT NULL LIMIT 2000")
    n, bools, kinds, only01, nums, digits, plain = con.execute(f"""
        SELECT COUNT(*), COUNT(*) FILTER (lower(v) IN {_in(_TRUE | _FALSE)}), COUNT(DISTINCT lower(v)),
               COALESCE(bool_and(v IN ('0', '1')), false), COUNT({_number('v')}),
               AVG(regexp_matches(v, '\\d')::INT), AVG(regexp_full_match(v, '-?\\d+(\\.\\d+)?')::INT)
        FROM v""").fetchone()
    if not n:
        return {"kind": "text"}
    if bools == n and kinds <= 2 and not only01:
        return {"kind": "boolean"}
    if nums >= 0.9 * n:
        return {"kind": "number"}
    if digits > 0.9 and plain <= 0.5:
        con.execute("CREATE OR REPLACE TEMP TABLE d AS SELECT DISTINCT v FROM v LIMIT 2000")
        month, day, named = (_with_times(f) for f in (_MONTH_FIRST, _DAY_FIRST, _NAMED))
        formats = month + day + named
        hits = con.execute("SELECT COUNT(*), " + f"COUNT({_iso_date('v')}), " +
                           ", ".join(f"COUNT({_sane(f'try_strptime(v, {_lit(f)})')})" for f in formats) +
                           " FROM d").fetchone()
        used = {f for f, h in zip(formats, hits[2:]) if h}
        guess = {"kind": "date", "iso": hits[1] > 0,
                 "month_first": [f for f in formats if f in used and f not in day],
                 "day_first": [f for f in formats if f in used and f not in month]}
        ok = max(con.execute("SELECT " + ", ".join(
            f"COUNT({_date('v', guess['iso'], guess[k])})" for k in ("month_first", "day_first")) + " FROM d").fetchone())
        if ok >= 0.9 * hits[0]:
            return guess
    return {"kind": "text"}


def detect_types(con: duckdb.DuckDBPyConnection, names: List[str]) -> Tuple[int, Dict[str, Dict[str, Any]]]:
    """Returns (row_count, {column: {dtype, sql, is_percent?, invalid_count?}})."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE sample AS SELECT * FROM raw USING SAMPLE reservoir({SAMPLE_ROWS} ROWS) REPEATABLE (42)")
    guesses = {c: _guess(con, c) for c in names}

    # One pass over all rows. Rows where every column is empty are dropped.
    aggs, where_used = ["COUNT(*)"], {}
    for i, c in enumerate(names):
        g, v = guesses[c], f"n{i}"
        if g["kind"] == "boolean":
            exprs = [f"COUNT(*) FILTER (lower({v}) IN {_in(_TRUE | _FALSE)})", f"approx_count_distinct(lower({v}))"]
        elif g["kind"] == "number":
            x = f"x{i}"
            exprs = [f"COUNT({x})", f"COUNT(*) FILTER (contains({v}, '%'))",
                     f"COALESCE(bool_or(regexp_matches({v}, '^0\\d')), false)",
                     f"COALESCE(bool_and({x} = round({x})), true)",
                     f"COALESCE(bool_and({x} / 100.0 = round({x} / 100.0)), true)", f"MAX(abs({x}))"]
        elif g["kind"] == "date":
            exprs = [f"COUNT({_date(v, g['iso'], g[k])})" for k in ("month_first", "day_first")]
        else:
            exprs = []
        where_used[c] = (len(aggs), len(exprs) + 1)
        aggs += [f"COUNT({v})"] + exprs
    norm = ", ".join(f"{_norm(c)} AS n{i}" for i, c in enumerate(names))
    numbers = "".join(f", {_number(f'n{i}')} AS x{i}" for i, c in enumerate(names) if guesses[c]["kind"] == "number")
    row = con.execute(f"SELECT {', '.join(aggs)} FROM (SELECT *{numbers} FROM (SELECT {norm} FROM raw) "
                      f"WHERE COALESCE({', '.join(f'n{i}' for i in range(len(names)))}) IS NOT NULL)").fetchone()

    out: Dict[str, Dict[str, Any]] = {}
    for i, c in enumerate(names):
        g, v = guesses[c], f"n{i}"
        start, size = where_used[c]
        filled, *s = row[start:start + size]
        info: Dict[str, Any] = {"dtype": "text", "sql": v}
        if filled and g["kind"] == "boolean" and s[0] == filled and s[1] <= 2:
            info = {"dtype": "boolean", "sql": f"lower({v}) IN {_in(_TRUE)}"}
        elif filled and g["kind"] == "number" and s[0] >= MIN_VALID * filled:
            ok, pct, zero_codes, whole, whole_pct, biggest = s
            is_pct = pct > 0.9 * filled
            if not zero_codes:  # zip codes and phone numbers with leading zeros stay text
                x = f"({_number(v)} / 100.0)" if is_pct else _number(v)
                if (whole_pct if is_pct else whole) and biggest < 9e15:
                    info = {"dtype": "integer", "sql": f"CAST(round({x}) AS BIGINT)"}
                else:
                    info = {"dtype": "float", "sql": x}
                info["invalid_count"] = filled - ok
            info["is_percent"] = is_pct
        elif filled and g["kind"] == "date" and max(s) >= MIN_VALID * filled:
            # one order for the whole column: whichever reads more of the values (US order on a tie)
            order = "month_first" if s[0] >= s[1] else "day_first"
            info = {"dtype": "datetime", "sql": _date(v, g["iso"], g[order]), "invalid_count": filled - max(s)}
        out[c] = info
    return row[0], out


def write_clean(con: duckdb.DuckDBPyConnection, names: List[str], types: Dict[str, Dict[str, Any]], clean: Path) -> None:
    norm = ", ".join(f"{_norm(c)} AS n{i}" for i, c in enumerate(names))
    cols = ", ".join(f"CAST({types[c]['sql']} AS {DUCK_TYPES[types[c]['dtype']]}) AS {_ident(c)}" for c in names)
    _write_in_order(con, f"COPY (SELECT {cols} FROM (SELECT {norm} FROM raw) "
                         f"WHERE COALESCE({', '.join(f'n{i}' for i in range(len(names)))}) IS NOT NULL) "
                         f"TO {_lit(str(clean))} (FORMAT parquet, COMPRESSION zstd)")
    con.execute(f"CREATE OR REPLACE TEMP VIEW clean AS SELECT * FROM read_parquet({_lit(str(clean))})")
    # timestamps that are all at midnight are plain dates
    stamps = [c for c in names if types[c]["dtype"] == "datetime"]
    if stamps:
        midnight = con.execute("SELECT " + ", ".join(
            f"COALESCE(bool_and({_ident(c)} = date_trunc('day', {_ident(c)})), false)" for c in stamps) + " FROM clean").fetchone()
        for c, is_date in zip(stamps, midnight):
            if is_date:
                types[c]["dtype"] = "date"


def invalid_samples(con: duckdb.DuckDBPyConnection, names: List[str], types: Dict[str, Dict[str, Any]]) -> None:
    """Keep the most common values that couldn't be read, to show the user."""
    for i, c in enumerate(names):
        if types[c].get("invalid_count"):
            rows = con.execute(f"SELECT n{i} FROM (SELECT {_norm(c)} AS n{i} FROM raw) WHERE n{i} IS NOT NULL "
                               f"AND ({types[c]['sql']}) IS NULL GROUP BY 1 ORDER BY COUNT(*) DESC, 1 LIMIT 5").fetchall()
            types[c]["invalid_samples"] = [r[0][:80] for r in rows]


# ---------------------------------------------------------------------------
# 4. Column profile (same shape as ingest.profile_column)
# ---------------------------------------------------------------------------
def profile_column(con: duckdb.DuckDBPyConnection, name: str, original: str, info: Dict[str, Any],
                   row_count: int) -> Dict[str, Any]:
    dtype, q = info["dtype"], _ident(name)
    con.execute(f"CREATE OR REPLACE TEMP TABLE g AS SELECT {q} AS v, COUNT(*) AS n FROM clean WHERE {q} IS NOT NULL GROUP BY 1")
    distinct, filled = con.execute("SELECT COUNT(*), COALESCE(SUM(n), 0)::BIGINT FROM g").fetchone()
    stats: Dict[str, Any] = {"distinct": distinct, "avg_len": 0.0, "code_share": 0.0}
    if dtype == "text" and distinct:
        stats["avg_len"], stats["code_share"] = con.execute(
            "SELECT SUM(length(v) * n) / SUM(n), AVG((regexp_matches(v, '\\d') AND NOT contains(v, ' '))::INT) FROM g").fetchone()

    is_percent = bool(info.get("is_percent"))
    prof: Dict[str, Any] = {
        "name": name, "original_name": original, "dtype": dtype, "pg_type": PG_TYPES[dtype],
        "null_count": row_count - filled, "distinct_count": distinct,
        **({"is_percent": True} if is_percent else {}),
        # values that were there but couldn't be read as this type (stored as NULL)
        **({k: info[k] for k in ("invalid_count", "invalid_samples")} if info.get("invalid_count") else {}),
        **detect_semantic_from_stats(name, dtype, stats, row_count, is_percent),
    }
    if filled and dtype in ("integer", "float"):
        lo, hi, total = con.execute("SELECT MIN(v), MAX(v), SUM(v * n::DOUBLE) FROM g").fetchone()
        prof.update(min=lo, max=hi, mean=round(total / filled, 4), sum=round(total, 4))
    elif filled and dtype in ("date", "datetime"):
        lo, hi = con.execute("SELECT MIN(v), MAX(v) FROM g").fetchone()
        prof.update(min=lo.isoformat(), max=hi.isoformat())
        if dtype == "date":
            prof.update(min=prof["min"][:10], max=prof["max"][:10])
    top = con.execute("SELECT v, n FROM g ORDER BY n DESC, v LIMIT 10").fetchall()
    if prof["semantic"] in ("category", "geo", "label") or dtype == "boolean":
        prof["top_values"] = [{"value": str(v), "count": n} for v, n in top]
    first = con.execute(f"SELECT {q} FROM clean WHERE {q} IS NOT NULL LIMIT 1000").fetchall()
    samples = list(dict.fromkeys([r[0] for r in first] + [v for v, _ in top]))[:5]
    if dtype in ("date", "datetime"):
        samples = [v.isoformat()[:10] if dtype == "date" else v.isoformat() for v in samples]
    prof["sample_values"] = samples
    return refine_semantic(_deep_json_safe(prof), row_count)


# ---------------------------------------------------------------------------
# 5. Load into Postgres
# ---------------------------------------------------------------------------
def copy_to_postgres(con: duckdb.DuckDBPyConnection, schema: str, profile: List[Dict[str, Any]],
                     work: Path, on_progress: Callable[[float], None]) -> None:
    """Stream the clean data into <schema>.data as CSV."""
    path = work / "load.csv"
    cols = ", ".join(f"CAST({_ident(c['name'])} AS DATE) AS {_ident(c['name'])}" if c["dtype"] == "date"
                     else _ident(c["name"]) for c in profile)
    # quoting text keeps "" and "\." apart from NULL and end-of-data
    text_cols = [_ident(c["name"]) for c in profile if c["dtype"] == "text"]
    quote = f", FORCE_QUOTE ({', '.join(text_cols)})" if text_cols else ""
    _write_in_order(con, f"COPY (SELECT {cols} FROM clean) TO {_lit(str(path))} (FORMAT csv, HEADER false{quote})")
    size = path.stat().st_size or 1

    def feed(copy) -> None:
        sent, reported = 0, 0.0
        with open(path, "rb") as f:
            while chunk := f.read(1024 * 1024):
                copy.write(chunk)
                sent += len(chunk)
                if sent / size - reported >= 0.05:
                    reported = sent / size
                    on_progress(reported)  # also stops the load if the project was deleted

    load_table(schema, profile, feed, "FORMAT csv")
    path.unlink()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def ingest_delimited(schema: str, path: Path, file_type: str,
                     progress: Optional[ProgressFn] = None, merge: Optional[Merge] = None) -> Dict[str, Any]:
    """
    Ingest a CSV / TSV file from disk, or any supported file when it's merged into current data
    (then "rows_added" and "rows_updated" are returned too). Returns {"row_count", "raw_rows", "duplicate_rows", "columns",
    "raw"} where raw is the Parquet copy of the original values. Raises IngestionError for problems the user should see.
    """
    report = progress or (lambda pct, step: None)
    work = path.parent
    raw, clean = work / "raw.parquet", work / "clean.parquet"

    report(2, "Reading the file")
    con = duckdb.connect(config={"memory_limit": MEMORY_LIMIT, "temp_directory": str(work / "tmp"),
                                 "autoinstall_known_extensions": False})
    try:
        con.execute("SET TimeZone = 'UTC'")
        merged: Dict[str, int] = {}
        if merge:
            new, base = work / "new.parquet", merge.raw
            names, originals = read_to_raw(con, path, file_type, new)
            report(12, "Combining with the current data")
            if base.suffix != ".parquet":  # the current data came from Excel / JSON
                copy, base = work / f"base{merge.raw.suffix}", work / "base.parquet"
                shutil.copy(merge.raw, copy)
                read_to_raw(con, copy, "spreadsheet", base)
            names, originals, merged = merge_raw(con, merge, base, new, names, originals, raw)
        else:
            names, originals = read_to_raw(con, path, file_type, raw)
        con.execute(f"CREATE TEMP VIEW raw AS SELECT * FROM read_parquet({_lit(str(raw))})")

        report(25, "Detecting column types")
        row_count, types = detect_types(con, names)
        if not row_count:
            raise IngestionError("No data rows found in the file.")
        if merge:
            check_types_kept(con, merge, types)

        report(40, "Cleaning the data")
        write_clean(con, names, types, clean)
        invalid_samples(con, names, types)
        raw_rows = con.execute("SELECT COUNT(*) FROM raw").fetchone()[0]
        unique_rows = con.execute(f"SELECT COUNT(*) FROM (SELECT hash({', '.join(map(_ident, names))}) AS h "
                                  "FROM clean GROUP BY h)").fetchone()[0]

        profile = []
        for i, (name, original) in enumerate(zip(names, originals)):
            if i % 5 == 0:
                report(50 + 20 * i // len(names), "Profiling columns")
            profile.append(profile_column(con, name, original, types[name], row_count))

        report(70, "Loading into the database")
        copy_to_postgres(con, schema, profile, work,
                         lambda done: report(72 + int(27 * done), "Loading into the database"))
    finally:
        con.close()

    logger.info(f"Ingested {row_count} rows x {len(profile)} cols into {schema}")
    if merge:  # rows that replaced an old one count as updated, the rest as added
        merged = {"rows_updated": merged["rows_updated"],
                  "rows_added": row_count - merge.row_count + merged["replaced"] - merged["rows_updated"]}
    return {"row_count": row_count, "raw_rows": raw_rows, "duplicate_rows": row_count - unique_rows,
            "columns": profile, "raw": raw, **merged}
