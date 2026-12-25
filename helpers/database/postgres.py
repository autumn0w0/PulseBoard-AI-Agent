"""
PostgreSQL connection layer for PulseBoard.

- One SQLAlchemy engine per process (DATABASE_URL in .env).
- `get_session()`      → ORM session for app tables (users, projects, ...).
- `run_readonly_query()` → run SQL against ONE project's data, as a read-only
  role, with search_path locked to that project's schema and a time limit.
  Charts, KPI cards and the analyst bot all go through this.
"""
import os
import re
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional, Tuple

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

load_dotenv()

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg://pulseboard:pulseboard@localhost:5434/pulseboard"
)

# Role used for every query that touches user data (created by migration 0001)
READONLY_ROLE = "pulseboard_reader"
DEFAULT_STATEMENT_TIMEOUT_MS = int(os.getenv("QUERY_TIMEOUT_MS", "10000"))
DEFAULT_MAX_ROWS = 5000

_SCHEMA_RE = re.compile(r"^p_[a-f0-9]{12}$")

_engine: Optional[Engine] = None
_SessionLocal: Optional[sessionmaker] = None


def get_engine() -> Engine:
    global _engine, _SessionLocal
    if _engine is None:
        _engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=5, max_overflow=10)
        _SessionLocal = sessionmaker(bind=_engine, expire_on_commit=False)
    return _engine


@contextmanager
def get_session() -> Iterator[Session]:
    """Transactional ORM session: commits on success, rolls back on error."""
    get_engine()
    session = _SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def quote_ident(name: str) -> str:
    """Quote a Postgres identifier (column/table name)."""
    return '"' + name.replace('"', '""') + '"'


def validate_schema_name(schema: str) -> str:
    """Project schemas are always p_<12 hex chars>; reject anything else."""
    if not _SCHEMA_RE.match(schema or ""):
        raise ValueError(f"Invalid project schema name: {schema!r}")
    return schema


@contextmanager
def _readonly_connection(schema: str, timeout_ms: int) -> Iterator[Any]:
    """
    A connection that can only read one project's data:
      - read-only transaction + read-only role (no INSERT/UPDATE/DROP possible)
      - search_path = project schema only, so `FROM data` means this project
      - statement_timeout so a bad query can't hang the server
    """
    validate_schema_name(schema)
    with get_engine().connect() as conn:
        with conn.begin():
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text(f"SET LOCAL ROLE {READONLY_ROLE}"))
            conn.execute(text(f"SET LOCAL search_path TO {schema}"))
            conn.execute(text(f"SET LOCAL statement_timeout = {int(timeout_ms)}"))
            # big tables: always scan from the first row, so "the first N rows" means that
            conn.execute(text("SET LOCAL synchronize_seqscans = off"))
            yield conn


def _limited(sql: str, rows: int) -> str:
    """Limit in the database: the driver would otherwise load the whole result into memory."""
    return f"SELECT * FROM (\n{sql.strip().rstrip(';')}\n) AS q LIMIT {int(rows)}"


def stream_readonly_query(schema: str, sql: str, max_rows: int, timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS,
                          batch: int = 5000) -> Iterator[Tuple[List[str], List[Any]]]:
    """Like run_readonly_query for big results: yields (columns, rows) in batches, at least once."""
    with _readonly_connection(schema, timeout_ms) as conn:
        result = conn.execution_options(stream_results=True, max_row_buffer=batch).execute(text(_limited(sql, max_rows)))
        columns = list(result.keys())
        rows = result.fetchmany(batch)
        yield columns, rows
        while rows := result.fetchmany(batch):
            yield columns, rows


def run_readonly_query(
    schema: str,
    sql: str,
    params: Optional[Dict[str, Any]] = None,
    max_rows: int = DEFAULT_MAX_ROWS,
    timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS,
) -> Dict[str, Any]:
    """
    Run a SELECT against one project's data safely (see _readonly_connection).

    Returns: {"columns": [...], "rows": [[...], ...], "truncated": bool}
    """
    with _readonly_connection(schema, timeout_ms) as conn:
        result = conn.execute(text(_limited(sql, max_rows + 1)), params or {})
        columns = list(result.keys())
        rows = result.fetchall()
    truncated = len(rows) > max_rows
    return {
        "columns": columns,
        "rows": [list(r) for r in rows[:max_rows]],
        "truncated": truncated,
    }
