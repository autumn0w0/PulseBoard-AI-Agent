"""
PulseBoard app tables (Postgres, schema `public`).

Uploaded data does NOT live here — each project gets its own schema
(p_<12 hex>) with a `data` table. These tables hold users, projects and
everything describing that data.
"""
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import BigInteger, DateTime, ForeignKey, Integer, String, Text, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(320), unique=True, index=True)
    name: Mapped[str] = mapped_column(String(120))
    password_hash: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    projects: Mapped[List["Project"]] = relationship(back_populates="user", cascade="all, delete-orphan")


class Project(Base):
    __tablename__ = "projects"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)
    name: Mapped[str] = mapped_column(String(100))
    domain: Mapped[str] = mapped_column(String(50))
    # Postgres schema holding this project's data table, e.g. p_3f9a1c0b7d2e
    schema_name: Mapped[str] = mapped_column(String(63), unique=True)
    # empty → uploaded → processing → ready | failed
    status: Mapped[str] = mapped_column(String(20), default="empty")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    last_used_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    user: Mapped[User] = relationship(back_populates="projects")
    dataset: Mapped[Optional["Dataset"]] = relationship(
        back_populates="project", uselist=False, cascade="all, delete-orphan"
    )
    dashboard: Mapped[Optional["Dashboard"]] = relationship(
        back_populates="project", uselist=False, cascade="all, delete-orphan"
    )


class Dataset(Base):
    """The uploaded file for a project: where it lives + a profile of every column."""
    __tablename__ = "datasets"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("projects.id", ondelete="CASCADE"), unique=True
    )
    filename: Mapped[str] = mapped_column(String(255))
    table_name: Mapped[str] = mapped_column(String(63), default="data")
    row_count: Mapped[int] = mapped_column(Integer)
    # [{name, original_name, dtype, semantic, null_count, distinct_count, ...}]
    columns: Mapped[List[Dict[str, Any]]] = mapped_column(JSONB)
    uploaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    project: Mapped[Project] = relationship(back_populates="dataset")


class DataLoad(Base):
    """One upload of a file into a project, successful or not (load history)."""
    __tablename__ = "data_loads"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("projects.id", ondelete="CASCADE"), index=True
    )
    filename: Mapped[str] = mapped_column(String(255))
    file_size: Mapped[int] = mapped_column(BigInteger)
    mode: Mapped[str] = mapped_column(String(20), default="replace", server_default="replace")  # replace | append | upsert
    status: Mapped[str] = mapped_column(String(20))  # running | loaded | failed
    # append / upsert: how this file changed the data
    rows_added: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    rows_updated: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    # the project's data after this load
    raw_rows: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)  # including blank rows
    row_count: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)  # rows stored (blank ones dropped)
    duplicate_rows: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    # [{name, original_name, dtype}] — to see how columns change between loads
    columns: Mapped[Optional[List[Dict[str, Any]]]] = mapped_column(JSONB, nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)


class CloudCopy(Base):
    """The latest copy of a project's data in BigQuery."""
    __tablename__ = "cloud_copies"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    table_id: Mapped[str] = mapped_column(String(400))  # project.dataset.table
    row_count: Mapped[int] = mapped_column(BigInteger)
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    layout: Mapped[Dict[str, Any]] = mapped_column(JSONB)  # {partition, cluster}
    checks: Mapped[int] = mapped_column(Integer)
    differences: Mapped[List[Dict[str, Any]]] = mapped_column(JSONB)  # [{check, postgres, bigquery}]
    data_uploaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))  # which data was copied
    copied_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class Dashboard(Base):
    """Generated dashboard: list of widgets (KPI cards + charts), each backed by SQL."""
    __tablename__ = "dashboards"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("projects.id", ondelete="CASCADE"), unique=True
    )
    # {"widgets": [{id, type, title, sql, encoding, layout}, ...]}
    spec: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=utcnow
    )

    project: Mapped[Project] = relationship(back_populates="dashboard")


class ChatMessage(Base):
    __tablename__ = "chat_messages"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("projects.id", ondelete="CASCADE"), index=True
    )
    role: Mapped[str] = mapped_column(String(20))  # user | assistant
    content: Mapped[str] = mapped_column(Text)
    # optional SQL / table / chart the assistant produced
    payload: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSONB, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Job(Base):
    """Background job (dashboard generation etc.), polled by the frontend."""
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    project_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("projects.id", ondelete="CASCADE"), index=True
    )
    kind: Mapped[str] = mapped_column(String(40))
    status: Mapped[str] = mapped_column(String(20), default="queued")  # queued|running|done|failed
    progress: Mapped[int] = mapped_column(Integer, default=0)  # 0-100
    step: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=utcnow
    )
