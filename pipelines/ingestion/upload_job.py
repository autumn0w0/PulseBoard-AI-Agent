"""
Background job for an upload: file on disk → Postgres table → dashboard.

The project's current data and dashboard stay in place until the new file has
loaded, so a file that can't be read never costs the user what they had.
"""
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from helpers.database.pg_models import ChatMessage, Dataset, Project
from helpers.database.postgres import get_session
from helpers.jobs import JobCancelled, JobError
from helpers.logger import get_logger
from pipelines.dashboard.generator import generate_dashboard
from pipelines.ingestion.bulk import ingest_delimited
from pipelines.ingestion.ingest import IngestionError, detect_file_type, drop_project_schema, ingest_file
from pipelines.ingestion.storage import delete_project_files, keep_raw

logger = get_logger(__name__)
LOAD_SHARE = 70  # % of the progress bar for loading; the rest is the dashboard


def run_upload(project_id: uuid.UUID, schema: str, path: Path, filename: str, build_dashboard: bool,
               progress: Callable[[int, str], None]) -> None:
    share = LOAD_SHARE if build_dashboard else 100
    try:
        try:
            _load(project_id, schema, path, filename, lambda pct, step: progress(pct * share // 100, step))
        except JobCancelled:
            raise
        except IngestionError as e:
            raise JobError(str(e), step="Upload failed", restore_status=True) from e
        except Exception as e:
            logger.exception(f"Loading {filename} into {schema} failed")
            raise JobError("Something went wrong while loading the file. Your previous data, if any, wasn't changed.",
                           step="Upload failed", restore_status=True) from e
    finally:
        shutil.rmtree(path.parent, ignore_errors=True)

    if build_dashboard:
        generate_dashboard(project_id, lambda pct, step: progress(share + pct * (100 - share) // 100, step))


def _load(project_id: uuid.UUID, schema: str, path: Path, filename: str,
          progress: Callable[[int, str], None]) -> None:
    file_type = detect_file_type(filename)
    if file_type in ("csv", "tsv"):
        result = ingest_delimited(schema, path, file_type, progress)
        raw = result["raw"]
    else:
        progress(5, "Reading the file")
        result = ingest_file(schema, path.read_bytes(), filename)
        raw = path

    with get_session() as s:
        project = s.get(Project, project_id)
        if project is not None:
            if project.dataset:
                s.delete(project.dataset)
                s.flush()
            project.dataset = Dataset(filename=filename, row_count=result["row_count"], columns=result["columns"])
            project.last_used_at = datetime.now(timezone.utc)
            project.status = "uploaded"
            # old answers (and their SQL) were about the previous file
            s.query(ChatMessage).filter(ChatMessage.project_id == project_id).delete()
    if project is None:  # deleted while loading
        drop_project_schema(schema)
        delete_project_files(schema)
        raise JobCancelled()
    keep_raw(schema, raw)
