"""
Background job for an upload: file on disk → Postgres table → dashboard.

The project's current data and dashboard stay in place until the new file has
loaded, so a file that can't be read never costs the user what they had.
"""
import re
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

from helpers.database.pg_models import ChatMessage, Dataset, Project
from helpers.database.postgres import get_session
from helpers.jobs import JobCancelled, JobError
from helpers.logger import get_logger
from pipelines.dashboard.generator import generate_dashboard, refresh_dashboard
from pipelines.ingestion.bulk import Merge, ingest_delimited
from pipelines.ingestion.history import fail_load, finish_load, start_load
from pipelines.ingestion.ingest import IngestionError, detect_file_type, drop_project_schema, ingest_file
from pipelines.ingestion.storage import current_raw, delete_project_files, keep_raw

logger = get_logger(__name__)
LOAD_SHARE = 70  # % of the progress bar for loading; the rest is the dashboard


def run_upload(project_id: uuid.UUID, schema: str, path: Path, filename: str, build_dashboard: bool,
               progress: Callable[[int, str], None], mode: str = "replace", key: Optional[str] = None) -> None:
    """mode: replace (all data), append (add rows) or upsert (add rows, replacing those with the same `key`)."""
    share = LOAD_SHARE if build_dashboard else 100
    load_id = start_load(project_id, filename, path.stat().st_size, mode)
    try:
        try:
            has_dashboard = _load(project_id, schema, path, filename, load_id, mode, key,
                                  lambda pct, step: progress(pct * share // 100, step))
        except JobCancelled:
            raise
        except IngestionError as e:
            fail_load(load_id, str(e))
            raise JobError(str(e), step="Upload failed", restore_status=True) from e
        except Exception as e:
            logger.exception(f"Loading {filename} into {schema} failed")
            fail_load(load_id, "Something went wrong while loading the file.")
            raise JobError("Something went wrong while loading the file. Your previous data, if any, wasn't changed.",
                           step="Upload failed", restore_status=True) from e
    finally:
        shutil.rmtree(path.parent, ignore_errors=True)

    if build_dashboard:
        # more rows of the same data: keep the dashboard the user has, with new numbers
        build = refresh_dashboard if mode != "replace" and has_dashboard else generate_dashboard
        build(project_id, lambda pct, step: progress(share + pct * (100 - share) // 100, step))


def _load(project_id: uuid.UUID, schema: str, path: Path, filename: str, load_id: Optional[uuid.UUID],
          mode: str, key: Optional[str], progress: Callable[[int, str], None]) -> bool:
    """Load the file and make it the project's data. Returns whether the project has a dashboard."""
    file_type = detect_file_type(filename)
    if mode != "replace":
        merge = _merge(project_id, schema, key)
        result = ingest_delimited(schema, path, file_type, progress, merge)
        raw = result["raw"]
    elif file_type in ("csv", "tsv"):
        result = ingest_delimited(schema, path, file_type, progress)
        raw = result["raw"]
    else:
        progress(5, "Reading the file")
        result = ingest_file(schema, path.read_bytes(), filename)
        raw = path

    has_dashboard = False
    with get_session() as s:
        project = s.get(Project, project_id)
        if project is not None:
            has_dashboard = project.dashboard is not None
            if project.dataset:
                if mode != "replace":
                    filename = _combined_name(project.dataset.filename)
                s.delete(project.dataset)
                s.flush()
            project.dataset = Dataset(filename=filename, row_count=result["row_count"], columns=result["columns"])
            project.last_used_at = datetime.now(timezone.utc)
            project.status = "uploaded"
            finish_load(s, load_id, result)
            if mode == "replace":  # old answers (and their SQL) were about the previous file
                s.query(ChatMessage).filter(ChatMessage.project_id == project_id).delete()
    if project is None:  # deleted while loading
        drop_project_schema(schema)
        delete_project_files(schema)
        raise JobCancelled()
    keep_raw(schema, raw)
    return has_dashboard


def _merge(project_id: uuid.UUID, schema: str, key: Optional[str]) -> Merge:
    with get_session() as s:
        dataset = s.get(Project, project_id).dataset
        return Merge(raw=current_raw(schema), columns=dataset.columns, row_count=dataset.row_count, key=key)


def _combined_name(name: str) -> str:
    """orders.csv → orders.csv + 1 more → orders.csv + 2 more"""
    m = re.fullmatch(r"(.*) \+ (\d+) more", name)
    base, n = (m[1], int(m[2])) if m else (name, 0)
    return f"{base[:230]} + {n + 1} more"
