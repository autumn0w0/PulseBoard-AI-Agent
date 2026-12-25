"""
Summary layer: each dashboard query runs once per version of the data.

    raw (Parquet) ──► clean (<schema>.data) ──► summaries (<schema>.summary) ──► dashboard

Results are computed while the dashboard is being built or refreshed in the background and
then read back when it is opened, so opening it doesn't scan the data again. Every load
creates a new `data` table and an empty `summary` table in one transaction, so a dashboard
can't show results from older data. Ask AI always queries `data` directly.
"""
import hashlib
import json
from typing import Any, Dict, List, Optional

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from helpers.database.postgres import (
    DEFAULT_MAX_ROWS,
    DEFAULT_STATEMENT_TIMEOUT_MS,
    get_engine,
    run_readonly_query,
    validate_schema_name,
)
from helpers.logger import get_logger

logger = get_logger(__name__)

# Background builds may take longer than a person waiting for a page
BUILD_TIMEOUT_MS = max(60_000, DEFAULT_STATEMENT_TIMEOUT_MS)

SUMMARY_COLUMNS = "version oid, key text, result jsonb NOT NULL, computed_at timestamptz DEFAULT now(), PRIMARY KEY (version, key)"


def _data_version(schema: str) -> Optional[int]:
    """Every load creates a new table, so the table's id identifies the version of the data."""
    with get_engine().connect() as conn:
        return conn.execute(text("SELECT to_regclass(:t)::oid"), {"t": f"{schema}.data"}).scalar()


def _stored(schema: str, version: int, keys: List[str]) -> Dict[str, Dict[str, Any]]:
    try:
        with get_engine().connect() as conn:
            rows = conn.execute(text(f"SELECT key, result FROM {schema}.summary WHERE version = :v AND key = ANY(:k)"),
                                {"v": version, "k": keys}).all()
        return dict(rows)
    except SQLAlchemyError:  # no summary table yet (data loaded before this existed)
        return {}


def _store(schema: str, version: int, key: str, result: Dict[str, Any]) -> None:
    try:
        payload = json.dumps(result, allow_nan=False)
        with get_engine().begin() as conn:
            conn.execute(text(f"CREATE TABLE IF NOT EXISTS {schema}.summary ({SUMMARY_COLUMNS})"))
            conn.execute(text(f"INSERT INTO {schema}.summary (version, key, result) VALUES (:v, :k, CAST(:r AS jsonb)) "
                              "ON CONFLICT DO NOTHING"), {"v": version, "k": key, "r": payload})
    except (SQLAlchemyError, ValueError, TypeError) as e:  # only costs a repeat of the query
        logger.warning(f"Could not store a summary in {schema}: {str(e).splitlines()[0]}")


def summarized_query(schema: str, sql: str, max_rows: int = DEFAULT_MAX_ROWS,
                     timeout_ms: Optional[int] = None) -> Dict[str, Any]:
    """Like run_readonly_query, with JSON-ready values, answered from the summary table when possible."""
    from pipelines.dashboard.widgets import to_json_value  # widgets imports this module

    validate_schema_name(schema)
    key = hashlib.sha256(f"{max_rows}\n{sql}".encode()).hexdigest()
    version = _data_version(schema)  # read before the query: a load in between only leaves an unused row
    if version is not None and (hit := _stored(schema, version, [key]).get(key)):
        return hit
    result = run_readonly_query(schema, sql, max_rows=max_rows, timeout_ms=timeout_ms or DEFAULT_STATEMENT_TIMEOUT_MS)
    result["rows"] = [[to_json_value(v) for v in r] for r in result["rows"]]
    if version is not None:
        _store(schema, version, key, result)
    return result
