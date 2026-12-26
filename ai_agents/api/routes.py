"""
PulseBoard API — users, projects, data upload, dashboards (Postgres).

Endpoints are plain `def` (not async) on purpose: FastAPI runs them in a
thread pool, so DB/pandas work doesn't block the event loop.

TODO(phase 4): replace user_id-in-request with JWT auth.
"""
import re
import shutil
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional

from fastapi import APIRouter, File, HTTPException, Query, Response, UploadFile
from pydantic import BaseModel, EmailStr, Field, field_validator
from sqlalchemy import select
from sqlalchemy.exc import ProgrammingError
from werkzeug.security import check_password_hash, generate_password_hash

from helpers.database.pg_models import Project, User
from helpers.jobs import JobCancelled, JobConflict, active_job, get_job, job_out, start_job
from helpers.database.postgres import get_session, run_readonly_query
from helpers.logger import get_logger
from pipelines.analyst.agent import (
    ChatError,
    add_to_dashboard,
    ask,
    clear_messages,
    list_messages,
    suggested_questions,
)
from pipelines.dashboard.editor import PALETTES, EditError, apply_ops, palette_colors
from pipelines.dashboard.export import build_workbook
from pipelines.dashboard.generator import generate_dashboard, render_dashboard
from pipelines.ingestion.history import latest_loaded, list_loads
from pipelines.ingestion.ingest import IngestionError, drop_project_schema
from pipelines.ingestion.quality import build_report
from pipelines.ingestion.storage import (
    MAX_SPREADSHEET_MB,
    MAX_UPLOAD_MB,
    check_upload,
    current_raw,
    delete_project_files,
    save_upload,
)
from pipelines.ingestion.upload_job import run_upload
from pipelines.warehouse import bigquery

logger = get_logger(__name__)
router = APIRouter(prefix="/api")


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------
class RegisterRequest(BaseModel):
    email: EmailStr
    first_name: str = Field(..., min_length=1, max_length=50)
    last_name: str = Field(..., min_length=1, max_length=50)
    password: str = Field(..., min_length=8)

    @field_validator("password")
    @classmethod
    def strong_password(cls, v: str) -> str:
        if not (re.search(r"[A-Z]", v) and re.search(r"[a-z]", v) and re.search(r"\d", v)):
            raise ValueError("Password needs an uppercase letter, a lowercase letter and a digit")
        return v

    @field_validator("first_name", "last_name")
    @classmethod
    def strip_name(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Name cannot be empty")
        return v.strip()


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class ChatRequest(BaseModel):
    question: str = Field(..., min_length=1, max_length=1000)


class DashboardEditRequest(BaseModel):
    ops: list[Dict[str, Any]] = Field(..., min_length=1, max_length=20)


class ProjectCreateRequest(BaseModel):
    user_id: uuid.UUID
    name: str = Field(..., min_length=1, max_length=100)
    domain: str = Field(..., min_length=1, max_length=50)


# ---------------------------------------------------------------------------
# Serializers
# ---------------------------------------------------------------------------
def _iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.isoformat() if dt else None


def user_out(u: User) -> Dict[str, Any]:
    return {"user_id": str(u.id), "email": u.email, "name": u.name, "created_at": _iso(u.created_at)}


def project_out(p: Project) -> Dict[str, Any]:
    ds = p.dataset
    return {
        "project_id": str(p.id),
        "user_id": str(p.user_id),
        "name": p.name,
        "domain": p.domain,
        "status": p.status,
        "created_at": _iso(p.created_at),
        "last_used_at": _iso(p.last_used_at),
        "has_dashboard": p.dashboard is not None,
        "dataset": None if ds is None else {
            "filename": ds.filename,
            "row_count": ds.row_count,
            "column_count": len(ds.columns),
            "uploaded_at": _iso(ds.uploaded_at),
        },
    }


def _get_project(session, project_id: uuid.UUID) -> Project:
    project = session.get(Project, project_id)
    if not project:
        raise HTTPException(404, "Project not found")
    return project


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------
@router.post("/users/register", tags=["Users"], status_code=201)
def register(body: RegisterRequest):
    email = body.email.lower()
    with get_session() as s:
        if s.scalar(select(User).where(User.email == email)):
            raise HTTPException(409, "User with this email already exists")
        user = User(
            email=email,
            name=f"{body.first_name} {body.last_name}",
            password_hash=generate_password_hash(body.password),
        )
        s.add(user)
        s.flush()
        s.refresh(user)
        logger.info(f"Registered user {user.id}")
        return {"status": "success", "user": user_out(user)}


@router.post("/users/login", tags=["Users"])
def login(body: LoginRequest):
    with get_session() as s:
        user = s.scalar(select(User).where(User.email == body.email.lower()))
        if not user or not check_password_hash(user.password_hash, body.password):
            raise HTTPException(401, "Invalid email or password")
        return {"status": "success", "user": user_out(user)}


@router.get("/users/{user_id}", tags=["Users"])
def get_user(user_id: uuid.UUID):
    with get_session() as s:
        user = s.get(User, user_id)
        if not user:
            raise HTTPException(404, "User not found")
        return {"status": "success", "user": user_out(user)}


@router.get("/users/{user_id}/projects", tags=["Projects"])
def list_projects(user_id: uuid.UUID, limit: Optional[int] = None):
    with get_session() as s:
        q = select(Project).where(Project.user_id == user_id).order_by(Project.last_used_at.desc())
        if limit:
            q = q.limit(limit)
        projects = s.scalars(q).all()
        return {"status": "success", "total": len(projects), "projects": [project_out(p) for p in projects]}


# ---------------------------------------------------------------------------
# Projects
# ---------------------------------------------------------------------------
@router.post("/projects", tags=["Projects"], status_code=201)
def create_project(body: ProjectCreateRequest):
    with get_session() as s:
        if not s.get(User, body.user_id):
            raise HTTPException(404, "User not found")
        project_id = uuid.uuid4()
        project = Project(
            id=project_id,
            user_id=body.user_id,
            name=body.name.strip(),
            domain=body.domain.strip().lower(),
            schema_name=f"p_{project_id.hex[:12]}",
        )
        s.add(project)
        s.flush()
        s.refresh(project)
        logger.info(f"Created project {project.id} ({project.schema_name})")
        return {"status": "success", "project": project_out(project)}


@router.get("/projects/{project_id}", tags=["Projects"])
def get_project(project_id: uuid.UUID):
    with get_session() as s:
        project = _get_project(s, project_id)
        project.last_used_at = datetime.now(timezone.utc)
        out = project_out(project)
    job = active_job(project_id)
    # lets the UI pick the progress bar up again after a page reload
    return {"status": "success", "project": {**out, "active_job": job_out(job) if job else None}}


@router.delete("/projects/{project_id}", tags=["Projects"])
def delete_project(project_id: uuid.UUID):
    with get_session() as s:
        project = _get_project(s, project_id)
        schema = project.schema_name
        s.delete(project)
    drop_project_schema(schema)
    delete_project_files(schema)
    logger.info(f"Deleted project {project_id} and schema {schema}")
    return {"status": "success", "project_id": str(project_id)}


# ---------------------------------------------------------------------------
# Data upload
# ---------------------------------------------------------------------------
BUSY = "This project is still processing. Wait for it to finish, then try again."


@router.get("/config", tags=["System"])
def get_config():
    """Limits the UI shows and checks before uploading."""
    return {"status": "success", "max_upload_mb": MAX_UPLOAD_MB,
            "max_spreadsheet_mb": min(MAX_SPREADSHEET_MB, MAX_UPLOAD_MB)}


@router.post("/projects/{project_id}/upload", tags=["Data"], status_code=202)
def upload_data(project_id: uuid.UUID, file: UploadFile = File(...),
                mode: Literal["replace", "append", "upsert"] = Query(
                    "replace", description="replace all data, append rows, or upsert: add rows and replace those with the same key"),
                key: Optional[str] = Query(None, description="upsert: name of the column that identifies a row"),
                generate_dashboard: bool = Query(True, description="Build the dashboard after loading the data")):
    """
    Upload CSV / TSV / Excel / JSON. Replaces the project's data, or adds to it (`mode`);
    adding keeps the dashboard as it is and refreshes its numbers.
    The file is saved, then loaded (types detected, stored as a real Postgres table) and turned
    into a dashboard in the background — poll `GET /api/jobs/{job_id}`. If the file can't be
    loaded the job fails with the reason and the previous data stays.
    """
    filename = (file.filename or "upload")[-255:]
    with get_session() as s:
        project = _get_project(s, project_id)
        schema = project.schema_name
        columns = [c["name"] for c in project.dataset.columns] if project.dataset else None
    if mode != "replace":
        if columns is None:
            raise HTTPException(400, "There's no data to add to yet. Upload a file first.")
        if current_raw(schema) is None:
            raise HTTPException(400, "This data was uploaded before PulseBoard kept a raw copy. "
                                     "Replace it once with the full file; after that you can add rows.")
        if mode == "upsert" and key not in columns:
            raise HTTPException(400, "Choose the column that identifies a row.")
    if active_job(project_id):
        raise HTTPException(409, BUSY)
    try:
        check_upload(filename, file.size)
        path = save_upload(schema, file.file, filename)
    except IngestionError as e:
        raise HTTPException(400, str(e))

    try:
        job = start_job(project_id, "upload" if mode == "replace" else "update", reuse=False, fn=lambda pid, progress: run_upload(
            pid, schema, path, filename, generate_dashboard, progress, mode, key if mode == "upsert" else None))
    except Exception as e:
        shutil.rmtree(path.parent, ignore_errors=True)
        if isinstance(e, JobConflict):
            raise HTTPException(409, BUSY)
        if isinstance(e, JobCancelled):
            raise HTTPException(404, "Project not found")
        raise
    return {"status": "accepted", "project_id": str(project_id), "job": job}


@router.get("/projects/{project_id}/dataset", tags=["Data"])
def get_dataset(project_id: uuid.UUID, preview_rows: int = 20):
    """Column profile + a preview of the stored table."""
    with get_session() as s:
        project = _get_project(s, project_id)
        ds = project.dataset
        if not ds:
            raise HTTPException(404, "No data uploaded for this project yet")
        info = {"filename": ds.filename, "row_count": ds.row_count,
                "uploaded_at": _iso(ds.uploaded_at), "columns": ds.columns}
        schema = project.schema_name

    preview = run_readonly_query(schema, "SELECT * FROM data LIMIT :n",
                                 {"n": max(1, min(preview_rows, 200))})
    return {"status": "success", "project_id": str(project_id), **info, "preview": preview}


@router.get("/projects/{project_id}/quality", tags=["Data"])
def get_quality(project_id: uuid.UUID):
    """Data quality report for the current data, plus the project's load history (newest first)."""
    with get_session() as s:
        ds = _get_project(s, project_id).dataset
        try:
            load = latest_loaded(s, project_id)
            loads = list_loads(s, project_id)
        except ProgrammingError:
            raise HTTPException(503, MIGRATE)
        report = build_report(ds.columns, ds.row_count, load and load.raw_rows, load and load.duplicate_rows) if ds else None
    return {"status": "success", "project_id": str(project_id), "report": report, "loads": loads}


MIGRATE = "The database needs an update: run `alembic upgrade head` in PulseBoard-AI-Agent."


@router.get("/projects/{project_id}/bigquery", tags=["BigQuery"])
def get_bigquery(project_id: uuid.UUID):
    """Where a copy in BigQuery would go and how it would be stored, plus the last copy and its checks."""
    with get_session() as s:
        project = _get_project(s, project_id)
        if not project.dataset:
            raise HTTPException(404, "No data uploaded for this project yet")
        try:
            return {"status": "success", "project_id": str(project_id), **bigquery.describe(s, project)}
        except ProgrammingError:
            raise HTTPException(503, MIGRATE)


@router.post("/projects/{project_id}/bigquery", tags=["BigQuery"], status_code=202)
def copy_to_bigquery(project_id: uuid.UUID):
    """Copy the project's data to BigQuery and compare every column, in the background. Replaces the last copy."""
    if not bigquery.enabled():
        raise HTTPException(400, "BigQuery isn't set up. Add BIGQUERY_PROJECT to .env and restart the API.")
    get_bigquery(project_id)  # 404 / 503 now rather than in the job
    try:
        return {"status": "accepted", "job": start_job(project_id, "bigquery", bigquery.copy_project, changes_project=False)}
    except JobConflict:
        raise HTTPException(409, BUSY)


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------
def generate_dashboard_job(project_id, progress):
    generate_dashboard(project_id, progress)


@router.post("/projects/{project_id}/dashboard/generate", tags=["Dashboard"], status_code=202)
def regenerate_dashboard(project_id: uuid.UUID):
    """(Re)build the dashboard in the background. Poll `GET /api/jobs/{job_id}`."""
    with get_session() as s:
        project = _get_project(s, project_id)
        if not project.dataset:
            raise HTTPException(400, "Upload data before generating a dashboard")
    try:
        return {"status": "accepted", "job": start_job(project_id, "dashboard", generate_dashboard_job)}
    except JobConflict:
        raise HTTPException(409, BUSY)


@router.get("/jobs/{job_id}", tags=["Dashboard"])
def job_status(job_id: uuid.UUID):
    """Progress of a background job: status = queued | running | done | failed, progress 0-100."""
    job = get_job(job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return {"status": "success", "job": job}


def _load_dashboard(project_id: uuid.UUID):
    with get_session() as s:
        project = _get_project(s, project_id)
        if not project.dashboard:
            raise HTTPException(404, "No dashboard yet — upload data or call /dashboard/generate")
        project.last_used_at = datetime.now(timezone.utc)
        ds = project.dataset
        return (
            {"name": project.name, "domain": project.domain, "schema_name": project.schema_name,
             "status": project.status},
            {"filename": ds.filename, "row_count": ds.row_count, "columns": ds.columns} if ds else None,
            project.dashboard.spec,
        )


@router.get("/projects/{project_id}/dashboard", tags=["Dashboard"])
def get_dashboard(project_id: uuid.UUID,
                  debug: bool = Query(False, description="Include each widget's SQL")):
    """
    The dashboard with live data for every widget.

    Widget types: kpi, bar, horizontal_bar, line, area, pie, scatter, histogram, heatmap, map, table.
    Each widget has `layout` {x, y, w, h} on a 12-column grid, `encoding` (how to draw it) and `data`
    ({columns, rows} for charts; {value, label, previous, change_pct} for KPIs).
    """
    project, dataset, spec = _load_dashboard(project_id)
    widgets = render_dashboard(project["schema_name"], spec, include_sql=debug,
                               columns=dataset["columns"] if dataset else None)
    return {
        "status": "success",
        "project_id": str(project_id),
        "project_name": project["name"],
        "generated_at": spec.get("generated_at"),
        "generated_by": spec.get("generated_by"),
        "dataset": {"filename": dataset["filename"], "row_count": dataset["row_count"]} if dataset else None,
        "widgets": widgets,
        "skipped": spec.get("skipped", []),  # charts the AI suggested that were rejected, and why
        "theme": {"palette": (spec.get("theme") or {}).get("palette") or "default", "colors": palette_colors(spec)},
        "palettes": PALETTES,
        "layout_mode": spec.get("layout_mode") or "auto",
        "can_undo": bool(spec.get("undo")),
    }


def _edit(project_id: uuid.UUID, ops):
    try:
        return apply_ops(project_id, ops)
    except EditError as e:
        raise HTTPException(404 if "not found" in str(e).lower() else 400, str(e))


@router.delete("/projects/{project_id}/dashboard/widgets/{widget_id}", tags=["Dashboard"])
def delete_widget(project_id: uuid.UUID, widget_id: str):
    """Remove one widget; the rest re-flow in the grid. Can be undone."""
    with get_session() as s:
        _get_project(s, project_id)
    result = _edit(project_id, [{"op": "remove", "widget": widget_id}])
    return {"status": "success", "deleted": widget_id, **result}


@router.post("/projects/{project_id}/dashboard/edit", tags=["Dashboard"])
def edit_dashboard(project_id: uuid.UUID, body: DashboardEditRequest):
    """
    Personalise the dashboard. `ops` are applied together (all or nothing) as one undo step:

    - `{"op": "set_type", "widget": "w3", "type": "pie"}` — see each widget's `alt_types`
    - `{"op": "set_color", "widget": "w3", "color": "#10b981" | "green" | null}`
    - `{"op": "set_palette", "palette": "ocean"}` — one of `palettes` in GET /dashboard
    - `{"op": "rename", "widget": "w3", "title": "..."}`
    - `{"op": "move", "widget": "w3", "to": "top|bottom|up|down"}` or `"before"/"after": "w1"`
    - `{"op": "resize", "widget": "w3", "width": "small|medium|large|full" or 3-12}`
    - `{"op": "remove", "widget": "w3"}`
    """
    with get_session() as s:
        _get_project(s, project_id)
    return {"status": "success", **_edit(project_id, body.ops)}


@router.post("/projects/{project_id}/dashboard/undo", tags=["Dashboard"])
def undo_dashboard(project_id: uuid.UUID):
    """Undo the last dashboard edit (up to 10 steps back)."""
    with get_session() as s:
        _get_project(s, project_id)
    return {"status": "success", **_edit(project_id, [{"op": "undo"}])}


@router.get("/projects/{project_id}/dashboard/export", tags=["Dashboard"])
def export_dashboard(project_id: uuid.UUID):
    """Download the dashboard as Excel: Summary (KPIs) + one sheet per chart + the data."""
    project, dataset, spec = _load_dashboard(project_id)
    widgets = render_dashboard(project["schema_name"], spec)
    content = build_workbook(project, dataset, widgets)
    safe = re.sub(r"[^A-Za-z0-9_-]+", "_", project["name"]).strip("_") or "dashboard"
    return Response(
        content=content,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{safe}_dashboard.xlsx"'},
    )


# ---------------------------------------------------------------------------
# Analyst chat
# ---------------------------------------------------------------------------
@router.post("/projects/{project_id}/chat", tags=["Chat"])
def chat_ask(project_id: uuid.UUID, body: ChatRequest):
    """
    Ask the AI analyst a question about the project's data.

    Returns the assistant message: `content` (answer text, **bold** for key numbers), `sql` it ran,
    `widget` (kpi / chart / table in the same shape as dashboard widgets, with `data`) and
    `follow_ups` (suggested next questions). The question and answer are saved to the history.
    """
    try:
        message = ask(project_id, body.question)
    except ChatError as e:
        raise HTTPException(404 if "not found" in str(e).lower() else 400, str(e))
    return {"status": "success", "message": message}


@router.get("/projects/{project_id}/chat", tags=["Chat"])
def chat_history(project_id: uuid.UUID, limit: int = Query(100, ge=1, le=500)):
    """Conversation so far (oldest first) + starter questions for an empty chat."""
    with get_session() as s:
        project = _get_project(s, project_id)
        columns = project.dataset.columns if project.dataset else []
    return {"status": "success", "messages": list_messages(project_id, limit),
            "suggestions": suggested_questions(columns) if columns else []}


@router.delete("/projects/{project_id}/chat", tags=["Chat"])
def chat_clear(project_id: uuid.UUID):
    """Start a new conversation (deletes the history)."""
    with get_session() as s:
        _get_project(s, project_id)
    return {"status": "success", "deleted": clear_messages(project_id)}


@router.post("/projects/{project_id}/chat/{message_id}/add-to-dashboard", tags=["Chat"])
def chat_add_to_dashboard(project_id: uuid.UUID, message_id: uuid.UUID):
    """Pin the chart / KPI / table from an answer to the dashboard (creates one if needed)."""
    try:
        result = add_to_dashboard(project_id, message_id)
    except ChatError as e:
        raise HTTPException(404 if "not found" in str(e).lower() else 400, str(e))
    return {"status": "success", **result}
