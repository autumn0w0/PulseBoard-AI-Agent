"""
Copy a project's data to Google BigQuery and prove that nothing was lost.

    <schema>.data ──► Parquet ──► load job ──► <dataset>.<project>_<id>
          └──────────── the same checks run on both sides ─────┘

- Off unless BIGQUERY_PROJECT is set. Signs in with the Google account of the person running the API
  (`gcloud auth application-default login`); no key file is needed.
- Partitioned by month when the data has a date, clustered by the columns people filter on. The month
  is a number (201906) in its own column, because the free sandbox deletes date partitions older than 60 days.
- One table per project. A new copy replaces the old one. Tables PulseBoard didn't create are never touched.
"""
import os
import re
import shutil
import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import duckdb
from dotenv import load_dotenv
from sqlalchemy import text

from helpers.database.pg_models import CloudCopy, Project, utcnow
from helpers.database.postgres import get_engine, get_session, quote_ident, validate_schema_name
from helpers.jobs import JobCancelled, JobError
from helpers.logger import get_logger
from pipelines.ingestion.bulk import DUCK_TYPES, MEMORY_LIMIT, _ident, _lit
from pipelines.ingestion.storage import project_dir

load_dotenv()
logger = get_logger(__name__)
ProgressFn = Callable[[int, str], None]

GCP_PROJECT = os.getenv("BIGQUERY_PROJECT", "").strip()
DATASET = os.getenv("BIGQUERY_DATASET", "pulseboard").strip()
LOCATION = os.getenv("BIGQUERY_LOCATION", "US").strip()

# Months as numbers: 1950-01 up to 2049-12. The same for every table, so a new copy always fits the old
# layout, and under BigQuery's 10,000 partitions. Rows outside it are kept, just not partitioned.
MONTH_RANGE = (195001, 204913)
FAILED = "Copy to BigQuery failed"


class BigQueryError(Exception):
    """A problem to show the user."""


def enabled() -> bool:
    return bool(GCP_PROJECT)


# ---------------------------------------------------------------------------
# Where and how the table is stored
# ---------------------------------------------------------------------------
def table_id(name: str, schema: str) -> str:
    """Sales 2024! + p_3f9a1c0b7d2e → my-gcp-project.pulseboard.sales_2024_3f9a1c0b"""
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:60] or "project"
    return f"{GCP_PROJECT}.{DATASET}.{slug}_{validate_schema_name(schema)[2:10]}"


def _marker(project_id: uuid.UUID) -> str:
    """Table description that shows PulseBoard created the table for this project."""
    return f"Copied from PulseBoard project {project_id}"


def choose_layout(columns: List[Dict[str, Any]], row_count: int) -> Dict[str, Any]:
    """{"partition": {"column", "month_column"} | None, "cluster": [column names]}"""
    names = {c["name"] for c in columns}

    def empty(c: Dict[str, Any]) -> float:
        return c.get("null_count", 0) / row_count if row_count else 0

    dates = [c for c in columns if c["dtype"] in ("date", "datetime") and c.get("distinct_count", 0) > 1 and empty(c) < 0.5]
    partition = None
    if dates:
        date = min(dates, key=empty)
        month = f"{date['name']}_month"
        while month in names:
            month += "_"
        partition = {"column": date["name"], "month_column": month}

    def lopsided(c: Dict[str, Any]) -> bool:
        top = c.get("top_values") or []
        return bool(top) and top[0]["count"] > 0.9 * row_count

    filters = [c for c in columns if c["dtype"] in ("text", "integer") and 2 <= c.get("distinct_count", 0) <= 1000
               and (c.get("semantic") == "category" or c.get("geo_type") in ("country", "state", "city"))
               and empty(c) < 0.5 and not lopsided(c)]
    filters.sort(key=lambda c: (empty(c) > 0.01, abs(c["distinct_count"] - 20)))
    return {"partition": partition, "cluster": [c["name"] for c in filters[:2]]}


# ---------------------------------------------------------------------------
# Export
# ---------------------------------------------------------------------------
def export_parquet(schema: str, columns: List[Dict[str, Any]], layout: Dict[str, Any], work: Path) -> Path:
    """<schema>.data → typed Parquet, streamed through a CSV file so memory stays small."""
    source, target = work / "export.csv", work / "export.parquet"
    text_cols = [quote_ident(c["name"]) for c in columns if c["dtype"] == "text"]
    quote = f", FORCE_QUOTE ({', '.join(text_cols)})" if text_cols else ""  # keeps "" apart from NULL
    names = ", ".join(quote_ident(c["name"]) for c in columns)
    raw = get_engine().raw_connection()
    try:
        with raw.cursor() as cur, open(source, "wb") as out:
            cur.execute("SET TRANSACTION READ ONLY")
            with cur.copy(f"COPY (SELECT {names} FROM {validate_schema_name(schema)}.data) "
                          f"TO STDOUT (FORMAT csv{quote})") as copy:
                for chunk in copy:
                    out.write(chunk)
    finally:
        raw.rollback()
        raw.close()

    types = ", ".join(f"{_lit(c['name'])}: '{DUCK_TYPES[c['dtype']]}'" for c in columns)
    month = ""
    if layout["partition"]:
        d = _ident(layout["partition"]["column"])
        month = f", CAST(year({d}) * 100 + month({d}) AS BIGINT) AS {_ident(layout['partition']['month_column'])}"
    con = duckdb.connect(config={"memory_limit": MEMORY_LIMIT, "temp_directory": str(work / "tmp"),
                                 "autoinstall_known_extensions": False})
    try:
        con.execute("SET preserve_insertion_order = false")
        con.execute(f"COPY (SELECT *{month} FROM read_csv({_lit(str(source))}, auto_detect=false, header=false, delim=',', "
                    f"quote='\"', escape='\"', allow_quoted_nulls=false, columns={{{types}}})) "
                    f"TO {_lit(str(target))} (FORMAT parquet, COMPRESSION zstd)")
    finally:
        con.close()
    source.unlink()
    return target


# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------
def _client():
    try:
        from google.cloud import bigquery
    except ImportError as e:
        raise BigQueryError("The BigQuery library isn't installed. Run `pip install -r requirements.txt` "
                            "in PulseBoard-AI-Agent, then restart the API.") from e
    return bigquery.Client(project=GCP_PROJECT, location=LOCATION)


def _load(client, path: Path, target: str, layout: Dict[str, Any], marker: str) -> int:
    """Load the file as `target`, replacing an earlier copy. Returns the table's size in bytes."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    dataset = bigquery.Dataset(f"{GCP_PROJECT}.{DATASET}")
    dataset.location = LOCATION
    client.create_dataset(dataset, exists_ok=True)

    config = bigquery.LoadJobConfig(source_format="PARQUET", write_disposition="WRITE_TRUNCATE")
    config.destination_table_description = marker
    if layout["cluster"]:
        config.clustering_fields = layout["cluster"]
    if layout["partition"]:
        config.range_partitioning = bigquery.RangePartitioning(
            field=layout["partition"]["month_column"],
            range_=bigquery.PartitionRange(start=MONTH_RANGE[0], end=MONTH_RANGE[1], interval=1))

    try:
        old = client.get_table(target)
    except NotFound:
        old = None
    if old is not None:
        if old.description != marker:
            raise BigQueryError(f"{target} already exists and wasn't created by this project, so it was left alone.")
        old_field = old.range_partitioning.field if old.range_partitioning else None
        new_field = layout["partition"]["month_column"] if layout["partition"] else None
        if old_field != new_field or list(old.clustering_fields or []) != layout["cluster"]:
            client.delete_table(target)  # a table's layout can't be changed by loading into it

    with open(path, "rb") as f:
        client.load_table_from_file(f, target, job_config=config).result()
    return client.get_table(target).num_bytes


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------
def build_checks(columns: List[Dict[str, Any]], quote: str) -> List[Tuple[str, str]]:
    """[(what is checked, SQL expression)]: the same expressions run in PostgreSQL and BigQuery."""
    checks = [("rows", "COUNT(*)")]
    for c in columns:
        q, title = f"{quote}{c['name']}{quote}", c["name"]
        checks += [(f"{title}: filled values", f"COUNT({q})"), (f"{title}: different values", f"COUNT(DISTINCT {q})")]
        if c["dtype"] == "text":
            checks.append((f"{title}: total characters", f"SUM(LENGTH({q}))"))
        elif c["dtype"] == "integer":
            checks.append((f"{title}: sum", f"SUM(CAST({q} AS NUMERIC))"))
        elif c["dtype"] == "boolean":
            checks.append((f"{title}: true values", f"SUM(CASE WHEN {q} THEN 1 ELSE 0 END)"))
        else:
            checks += [(f"{title}: smallest", f"MIN({q})"), (f"{title}: largest", f"MAX({q})")]
    return checks


def _plain(v: Any) -> Any:
    if isinstance(v, Decimal):
        return int(v)
    if isinstance(v, datetime):  # BigQuery labels loaded times as UTC; the clock values are what we compare
        return v.replace(tzinfo=None)
    return v


def _select(checks: List[Tuple[str, str]], table: str) -> str:
    return "SELECT " + ", ".join(f"{sql} AS c{i}" for i, (_, sql) in enumerate(checks)) + f" FROM {table}"


def verify(client, schema: str, target: str, columns: List[Dict[str, Any]], size: int) -> Tuple[int, List[Dict[str, str]]]:
    """Returns (number of checks, [{check, postgres, bigquery}] for those that differ)."""
    from google.cloud import bigquery

    ours, theirs = build_checks(columns, '"'), build_checks(columns, "`")
    with get_engine().connect() as conn, conn.begin():
        conn.execute(text("SET TRANSACTION READ ONLY"))
        source = conn.exec_driver_sql(_select(ours, f"{validate_schema_name(schema)}.data")).one()
    # reads the whole table once; refuse to run if BigQuery would bill clearly more than that
    config = bigquery.QueryJobConfig(use_query_cache=False, maximum_bytes_billed=2 * size + 100_000_000)
    copy = next(iter(client.query(_select(theirs, f"`{target}`"), job_config=config).result()))
    different = [{"check": label, "postgres": str(_plain(a)), "bigquery": str(_plain(b))}
                 for (label, _), a, b in zip(ours, source, copy) if _plain(a) != _plain(b)]
    return len(ours), different


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------
def _explain(e: Exception) -> Optional[str]:
    """A useful message for the errors people run into; None for the unexpected."""
    kind, message = type(e).__name__, str(getattr(e, "message", "") or e)
    if isinstance(e, BigQueryError):
        return message
    if kind in ("DefaultCredentialsError", "RefreshError"):
        return "Not signed in to Google Cloud. Run `gcloud auth application-default login`, then try again."
    if kind in ("Forbidden", "BadRequest", "NotFound", "Conflict", "TooManyRequests"):
        if "quota" in message.lower():
            return f"A BigQuery limit was reached. The free sandbox has 10 GiB of storage in total. Google says: {message[:300]}"
        return f"BigQuery refused the request: {message[:400]}"
    return None


def copy_project(project_id: uuid.UUID, progress: ProgressFn) -> None:
    """Background job: export, load, check, and remember the result."""
    with get_session() as s:
        project = s.get(Project, project_id)
        name, schema, ds = project.name, project.schema_name, project.dataset
        columns, row_count, uploaded_at = ds.columns, ds.row_count, ds.uploaded_at
    layout, target = choose_layout(columns, row_count), table_id(name, schema)
    work = project_dir(schema) / f"incoming-{uuid.uuid4().hex[:12]}"
    work.mkdir(parents=True)
    try:
        progress(5, "Connecting to BigQuery")
        client = _client()
        progress(10, "Exporting the data")
        path = export_parquet(schema, columns, layout, work)
        progress(40, "Uploading to BigQuery")
        size = _load(client, path, target, layout, _marker(project_id))
        progress(75, "Checking every column")
        count, different = verify(client, schema, target, columns, size)
    except JobCancelled:
        raise
    except Exception as e:
        if not (message := _explain(e)):
            logger.exception(f"Copying {schema} to BigQuery failed")
            message = "Something went wrong while copying to BigQuery. The API log has the details."
        raise JobError(message, step=FAILED) from e
    finally:
        shutil.rmtree(work, ignore_errors=True)

    with get_session() as s:
        if s.get(Project, project_id) is None:
            raise JobCancelled()
        s.merge(CloudCopy(project_id=project_id, table_id=target, row_count=row_count, size_bytes=size, layout=layout,
                          checks=count, differences=different[:50], data_uploaded_at=uploaded_at, copied_at=utcnow()))
    logger.info(f"Copied {schema} to {target}: {row_count} rows, {count} checks, {len(different)} different")


def describe(session, project: Project) -> Dict[str, Any]:
    """What a copy would look like, and the last one if there is one."""
    ds = project.dataset
    copy = session.get(CloudCopy, project.id)
    titles = {c["name"]: c["original_name"] for c in ds.columns}
    layout = choose_layout(ds.columns, ds.row_count)
    size = session.execute(text("SELECT pg_relation_size(to_regclass(:t))"), {"t": f"{project.schema_name}.data"}).scalar()
    return {
        "enabled": enabled(),
        "table_id": table_id(project.name, project.schema_name) if enabled() else None,
        "location": LOCATION,
        "estimated_bytes": size,
        "partition_by": titles[layout["partition"]["column"]] if layout["partition"] else None,
        "month_column": layout["partition"]["month_column"] if layout["partition"] else None,
        "cluster_by": [titles[n] for n in layout["cluster"]],
        "copy": None if copy is None else {
            "table_id": copy.table_id, "row_count": copy.row_count, "size_bytes": copy.size_bytes,
            "checks": copy.checks, "differences": copy.differences, "copied_at": copy.copied_at.isoformat(),
            "up_to_date": copy.data_uploaded_at == ds.uploaded_at,
        },
    }
