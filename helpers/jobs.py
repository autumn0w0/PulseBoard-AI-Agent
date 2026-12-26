"""
Background jobs with progress, stored in the `jobs` table so the frontend can poll
GET /api/jobs/{job_id}.

Runs in a thread pool inside the API process — fine for one server. When we need
multiple servers / restarts-safe jobs, swap the executor for a Redis queue
(the jobs table and API stay the same).
"""
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Optional

from sqlalchemy import select, update

from helpers.database.pg_models import Job, Project
from helpers.database.postgres import get_session
from helpers.logger import get_logger

logger = get_logger(__name__)

_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="pulseboard-job")

_start_lock = threading.Lock()  # "is one running?" and "start one" must happen together

# fn(project_id, progress) where progress(pct: int, step: str)
JobFn = Callable[[uuid.UUID, Callable[[int, str], None]], Any]


class JobError(Exception):
    """A failure to show the user. restore_status=True: the project is as it was before the job."""

    def __init__(self, message: str, step: str = "Failed", restore_status: bool = False):
        super().__init__(message)
        self.step = step
        self.restore_status = restore_status


class JobConflict(Exception):
    """The project already has a different job running."""


class JobCancelled(Exception):
    """The project was deleted while its job was running."""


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


def _set(job_id: uuid.UUID, **fields) -> int:
    with get_session() as s:
        return s.execute(update(Job).where(Job.id == job_id).values(**fields)).rowcount


def active_job(project_id: uuid.UUID) -> Optional[Job]:
    """The project's queued or running job, if any."""
    with get_session() as s:
        return s.scalar(
            select(Job).where(Job.project_id == project_id, Job.status.in_(("queued", "running")))
            .order_by(Job.created_at.desc()).limit(1)
        )


def start_job(project_id: uuid.UUID, kind: str, fn: JobFn, reuse: bool = True,
              changes_project: bool = True) -> Dict[str, Any]:
    """
    Queue fn in the background. One job per project at a time: if the same kind is already
    running, return that job (reuse=True); otherwise raise JobConflict.
    changes_project=False: the job only reads the project, so its status stays as it is.
    """
    with _start_lock:
        existing = active_job(project_id)
        if existing:
            if reuse and existing.kind == kind:
                return job_out(existing)
            raise JobConflict()

        with get_session() as s:
            project = s.get(Project, project_id)
            if project is None:
                raise JobCancelled()
            previous_status = project.status
            if changes_project:
                project.status = "processing"
            job = Job(project_id=project_id, kind=kind, status="queued", progress=0, step="Queued")
            s.add(job)
            s.flush()
            s.refresh(job)
            job_id, out = job.id, job_out(job)

    def progress(pct: int, step: str) -> None:
        if not _set(job_id, progress=max(0, min(int(pct), 100)), step=step[:120]):
            raise JobCancelled()  # job rows are deleted with their project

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
            expected = isinstance(e, JobError)
            if expected:
                logger.warning(f"Job {job_id} ({kind}) failed: {e}")
            else:
                logger.exception(f"Job {job_id} ({kind}) failed")
            status = previous_status if not changes_project or (expected and e.restore_status) else "failed"
            with get_session() as s:
                s.execute(update(Project).where(Project.id == project_id).values(status=status))
            _set(job_id, status="failed", error=str(e)[:2000],
                 step=e.step if expected else "Dashboard build failed")

    _executor.submit(run)
    return out


def recover_interrupted_jobs() -> None:
    """
    Call when the API starts: jobs live in the API process, so any job still marked as
    running was cut off by the restart and would block its project forever.
    """
    with get_session() as s:
        jobs = s.scalars(select(Job).where(Job.status.in_(("queued", "running")))).all()
        for job in jobs:
            job.status, job.step = "failed", "Interrupted"
            job.error = "The server restarted while this was running. Please try again."
        for project in s.scalars(select(Project).where(Project.status == "processing")).all():
            ds, dash = project.dataset, project.dashboard
            if ds is None:
                project.status = "empty"
            else:  # is the dashboard about the current data?
                project.status = "ready" if dash and dash.updated_at >= ds.uploaded_at else "failed"
        if jobs:
            logger.warning(f"Marked {len(jobs)} interrupted job(s) as failed")


def get_job(job_id: uuid.UUID) -> Optional[Dict[str, Any]]:
    with get_session() as s:
        job = s.get(Job, job_id)
        return job_out(job) if job else None
