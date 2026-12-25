"""
Load history: one `data_loads` row per upload, successful or not.

Shows where a project's data came from, what happened to it on the way in, and how
its columns changed from one file to the next.
"""
import uuid
from typing import Any, Dict, List, Optional

from sqlalchemy import select, update
from sqlalchemy.exc import ProgrammingError

from helpers.database.pg_models import DataLoad, utcnow
from helpers.database.postgres import get_session
from helpers.logger import get_logger

logger = get_logger(__name__)


def start_load(project_id: uuid.UUID, filename: str, file_size: int, mode: str) -> Optional[uuid.UUID]:
    """Record that a load started. None if the table is missing: an upload still works before the migration."""
    load_id = uuid.uuid4()
    try:
        with get_session() as s:
            s.add(DataLoad(id=load_id, project_id=project_id, filename=filename, file_size=file_size,
                           mode=mode, status="running", started_at=utcnow()))
    except ProgrammingError:
        logger.error("Load history is off: the data_loads table is missing or out of date. Run `alembic upgrade head`.")
        return None
    return load_id


def finish_load(session, load_id: Optional[uuid.UUID], result: Dict[str, Any]) -> None:
    """Mark as loaded, in the same transaction that makes the new data the project's data."""
    if load_id:
        session.execute(update(DataLoad).where(DataLoad.id == load_id).values(
            status="loaded", finished_at=utcnow(), raw_rows=result["raw_rows"], row_count=result["row_count"],
            duplicate_rows=result["duplicate_rows"], rows_added=result.get("rows_added"),
            rows_updated=result.get("rows_updated"),
            columns=[{k: c[k] for k in ("name", "original_name", "dtype")} for c in result["columns"]]))


def fail_load(load_id: Optional[uuid.UUID], error: str) -> None:
    if load_id:
        with get_session() as s:
            s.execute(update(DataLoad).where(DataLoad.id == load_id).values(
                status="failed", finished_at=utcnow(), error=error[:2000]))


def fail_interrupted_loads() -> None:
    """Call when the API starts: a load still marked as running was cut off by the restart."""
    with get_session() as s:
        s.execute(update(DataLoad).where(DataLoad.status == "running").values(
            status="failed", finished_at=utcnow(), error="The server restarted while this was running."))


def latest_loaded(session, project_id: uuid.UUID) -> Optional[DataLoad]:
    """The load the project's current data came from."""
    return session.scalar(select(DataLoad).where(DataLoad.project_id == project_id, DataLoad.status == "loaded")
                          .order_by(DataLoad.started_at.desc()).limit(1))


def column_changes(before: List[Dict[str, Any]], after: List[Dict[str, Any]]) -> Dict[str, List[str]]:
    old, new = ({c["name"]: c for c in cols} for cols in (before, after))
    return {
        "added": [c["original_name"] for n, c in new.items() if n not in old],
        "removed": [c["original_name"] for n, c in old.items() if n not in new],
        "retyped": [f"{c['original_name']}: {old[n]['dtype']} → {c['dtype']}" for n, c in new.items()
                    if n in old and old[n]["dtype"] != c["dtype"]],
    }


def list_loads(session, project_id: uuid.UUID, limit: int = 50) -> List[Dict[str, Any]]:
    """Newest first. `changes` compares the columns with the previous successful load."""
    loads = session.scalars(select(DataLoad).where(DataLoad.project_id == project_id)
                            .order_by(DataLoad.started_at.desc()).limit(limit + 1)).all()
    current = set()  # the loads the data is made of: back to the last one that replaced everything
    for x in (x for x in loads if x.status == "loaded"):
        current.add(x.id)
        if x.mode == "replace":
            break
    out: List[Dict[str, Any]] = []
    previous = None
    for load in reversed(loads):  # oldest first, so each one knows what came before it
        changes = None
        if load.status == "loaded":
            if previous is not None:
                changes = column_changes(previous.columns, load.columns)
                changes = changes if any(changes.values()) else None
            previous = load
        out.append({
            "id": str(load.id), "filename": load.filename, "file_size": load.file_size, "status": load.status,
            "current": load.id in current, "mode": load.mode,
            "rows_added": load.rows_added, "rows_updated": load.rows_updated, "row_count": load.row_count,
            "column_count": len(load.columns) if load.columns is not None else None,
            "error": load.error, "changes": changes, "started_at": load.started_at.isoformat(),
            "seconds": round((load.finished_at - load.started_at).total_seconds(), 1) if load.finished_at else None,
        })
    return out[::-1][:limit]
