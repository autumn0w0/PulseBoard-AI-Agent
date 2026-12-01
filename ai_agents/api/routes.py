"""
PulseBoard API — users, projects, data upload (Postgres).

Endpoints are plain `def` (not async) on purpose: FastAPI runs them in a
thread pool, so DB/pandas work doesn't block the event loop.

TODO(phase 4): replace user_id-in-request with JWT auth.
"""
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import APIRouter, File, HTTPException, UploadFile
from pydantic import BaseModel, EmailStr, Field, field_validator
from sqlalchemy import select
from werkzeug.security import check_password_hash, generate_password_hash

from helpers.database.pg_models import Dataset, Project, User
from helpers.database.postgres import get_session, run_readonly_query
from helpers.logger import get_logger
from pipelines.ingestion.ingest import (
    MAX_UPLOAD_BYTES,
    IngestionError,
    drop_project_schema,
    ingest_file,
)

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
        return {"status": "success", "project": project_out(project)}


@router.delete("/projects/{project_id}", tags=["Projects"])
def delete_project(project_id: uuid.UUID):
    with get_session() as s:
        project = _get_project(s, project_id)
        schema = project.schema_name
        s.delete(project)
    drop_project_schema(schema)
    logger.info(f"Deleted project {project_id} and schema {schema}")
    return {"status": "success", "project_id": str(project_id)}


# ---------------------------------------------------------------------------
# Data upload
# ---------------------------------------------------------------------------
@router.post("/projects/{project_id}/upload", tags=["Data"])
def upload_data(project_id: uuid.UUID, file: UploadFile = File(...)):
    """
    Upload CSV / TSV / Excel / JSON. Replaces any previous data in the project.
    Detects column types, stores the data as a real Postgres table and returns
    the column profile + first rows.
    """
    contents = file.file.read(MAX_UPLOAD_BYTES + 1)
    with get_session() as s:
        project = _get_project(s, project_id)
        schema = project.schema_name

    try:
        result = ingest_file(schema, contents, file.filename or "upload")
    except IngestionError as e:
        raise HTTPException(400, str(e))

    with get_session() as s:
        project = _get_project(s, project_id)
        if project.dataset:
            s.delete(project.dataset)
            s.flush()
        project.dataset = Dataset(
            filename=file.filename or "upload",
            row_count=result["row_count"],
            columns=result["columns"],
        )
        project.status = "uploaded"
        project.last_used_at = datetime.now(timezone.utc)

    return {
        "status": "success",
        "project_id": str(project_id),
        "row_count": result["row_count"],
        "columns": result["columns"],
        "preview": result["preview"],
    }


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
