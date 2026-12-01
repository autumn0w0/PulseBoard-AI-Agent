"""
Background jobs with progress, stored in the `jobs` table so the frontend can poll
GET /api/jobs/{job_id}.

Runs in a thread pool inside the API process — fine for one server. When we need
multiple servers / restarts-safe jobs, swap the executor for a Redis queue
(the jobs table and API stay the same).
"""
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Optional

from sqlalchemy import select, update

from helpers.database.pg_models import Job, Project
from helpers.database.postgres import get_session
from helpers.logger import get_logger

logger = get_logger(__name__)

_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="pulseboard-job")

# fn(project_id, progress) where progress(pct: int, step: str)
JobFn = Callable[[uuid.UUID, Callable[[int, str], None]], Any]


def job_out(job: Job) -> Dict[str, Any]:
    return {
        "job_id": str(job.id),
        "project_id": str(job.project_id),
        "kind": job.kind,
        "status": job.status,
        "progress": job.progress,
        "step": job.step,
        "error": job.error,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "updated_at": job.updated_at.isoformat() if job.updated_at else None,
    }


def _set(job_id: uuid.UUID, **fields) -> None:
    with get_session() as s:
        s.execute(update(Job).where(Job.id == job_id).values(**fields))


def active_job(project_id: uuid.UUID, kind: str) -> Optional[Job]:
    with get_session() as s:
        return s.scalar(
            select(Job).where(Job.project_id == project_id, Job.kind == kind,
                              Job.status.in_(("queued", "running")))
        )


def start_job(project_id: uuid.UUID, kind: str, fn: JobFn) -> Dict[str, Any]:
    """Queue fn in the background. If the same kind is already running, return that job."""
    existing = active_job(project_id, kind)
    if existing:
        return job_out(existing)

    with get_session() as s:
        job = Job(project_id=project_id, kind=kind, status="queued", progress=0, step="Queued")
        s.add(job)
        s.flush()
        s.refresh(job)
        job_id, out = job.id, job_out(job)

    def progress(pct: int, step: str) -> None:
        _set(job_id, progress=max(0, min(int(pct), 100)), step=step[:120])

    def run() -> None:
        _set(job_id, status="running", step="Starting")
        try:
            fn(project_id, progress)
            _set(job_id, status="done", progress=100, step="Done")
        except Exception as e:
            with get_session() as s:
                if s.get(Project, project_id) is None:  # project deleted mid-job: nothing to report
                    logger.info(f"Job {job_id} stopped: project {project_id} was deleted")
                    return
            logger.exception(f"Job {job_id} ({kind}) failed")
            _set(job_id, status="failed", error=str(e)[:2000], step="Failed")
            with get_session() as s:
                s.execute(update(Project).where(Project.id == project_id).values(status="failed"))

    _executor.submit(run)
    return out


def get_job(job_id: uuid.UUID) -> Optional[Dict[str, Any]]:
    with get_session() as s:
        job = s.get(Job, job_id)
        return job_out(job) if job else None
