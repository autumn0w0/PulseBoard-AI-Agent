"""
Files on disk for uploads.

    storage/<project schema>/
        raw.parquet          the current upload exactly as received, every value as text (CSV / TSV)
        raw.xlsx, raw.json   … or the original file (Excel / JSON)
        incoming-<id>/       work folder of an upload in progress, removed when the job ends
"""
import os
import shutil
import uuid
from pathlib import Path
from typing import BinaryIO

from dotenv import load_dotenv

from helpers.database.postgres import validate_schema_name
from helpers.logger import get_logger
from pipelines.ingestion.ingest import IngestionError, detect_file_type

load_dotenv()
logger = get_logger(__name__)

MB = 1024 * 1024
CHUNK = 4 * MB
STORAGE_DIR = Path(os.getenv("STORAGE_DIR") or Path(__file__).resolve().parents[2] / "storage")
# CSV / TSV go through DuckDB, which works from disk
MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "2048"))
# Excel / JSON have to be opened in memory, so they get a smaller limit
MAX_SPREADSHEET_MB = int(os.getenv("MAX_SPREADSHEET_MB", "50"))


def max_mb_for(filename: str) -> int:
    limit = MAX_UPLOAD_MB if detect_file_type(filename) in ("csv", "tsv") else MAX_SPREADSHEET_MB
    return min(limit, MAX_UPLOAD_MB)


def project_dir(schema: str) -> Path:
    return STORAGE_DIR / validate_schema_name(schema)


def check_upload(filename: str, size: int | None) -> None:
    """Reject what we already know can't work, before copying anything."""
    limit = max_mb_for(filename)  # also rejects unsupported file types
    if size == 0:
        raise IngestionError("The file is empty.")
    if size and size > limit * MB:
        hint = " Save it as CSV to upload a bigger file." if limit < MAX_UPLOAD_MB else ""
        raise IngestionError(f"File is larger than {limit:,} MB.{hint}")
    STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    # room for the upload plus the working copies made from it
    if size and shutil.disk_usage(STORAGE_DIR).free < 3 * size:
        raise IngestionError("The server doesn't have enough free disk space for this file.")


def save_upload(schema: str, stream: BinaryIO, filename: str) -> Path:
    """Copy an upload to its own work folder in chunks. Returns the file's path."""
    limit = max_mb_for(filename) * MB
    work = project_dir(schema) / f"incoming-{uuid.uuid4().hex[:12]}"
    work.mkdir(parents=True)
    path = work / f"upload.{filename.rsplit('.', 1)[-1].lower()}"
    written = 0
    try:
        with open(path, "wb") as out:
            while chunk := stream.read(CHUNK):
                written += len(chunk)
                if written > limit:
                    raise IngestionError(f"File is larger than {limit // MB:,} MB.")
                out.write(chunk)
        if not written:
            raise IngestionError("The file is empty.")
    except BaseException:
        shutil.rmtree(work, ignore_errors=True)
        raise
    return path


def keep_raw(schema: str, source: Path) -> None:
    """Make `source` the project's raw copy, replacing the previous one."""
    folder = project_dir(schema)
    target = folder / f"raw{source.suffix}"
    os.replace(source, target)
    for old in folder.glob("raw.*"):
        if old != target:
            old.unlink(missing_ok=True)


def current_raw(schema: str) -> Path | None:
    """The project's raw copy. None for data uploaded before raw copies were kept."""
    return next(iter(sorted(project_dir(schema).glob("raw.*"))), None)


def delete_project_files(schema: str) -> None:
    shutil.rmtree(project_dir(schema), ignore_errors=True)


def clean_leftovers() -> None:
    """Remove work folders of uploads that were cut off by a restart."""
    for folder in STORAGE_DIR.glob("p_*/incoming-*"):
        shutil.rmtree(folder, ignore_errors=True)
