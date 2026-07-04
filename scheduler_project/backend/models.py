"""
models.py — 3NF-normalized SQLAlchemy ORM models.

Tables (all primary keys are UUID strings for portability):
  organizations   → projects → queues → jobs → job_executions
                                                job_dependencies (DAG edges)
"""

import uuid
from datetime import datetime, timezone
from enum import Enum as PyEnum

import sqlalchemy as sa
from sqlalchemy.orm import relationship, Mapped, mapped_column

from database import Base


# ─────────────────────────────────────────────────────────
# Python Enum definitions (stored as VARCHAR in SQLite,
# native ENUM in PostgreSQL via SQLAlchemy dialect dispatch)
# ─────────────────────────────────────────────────────────

class QueueStatus(str, PyEnum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"


class JobStatus(str, PyEnum):
    QUEUED = "QUEUED"
    SCHEDULED = "SCHEDULED"
    CLAIMED = "CLAIMED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEAD = "DEAD"       # Dead Letter Queue terminal state


class BackoffStrategy(str, PyEnum):
    EXPONENTIAL = "EXPONENTIAL"
    LINEAR = "LINEAR"
    FIXED = "FIXED"


# ─────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────

def _gen_uuid() -> str:
    return str(uuid.uuid4())


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


# ─────────────────────────────────────────────────────────
# Organization  (top of 3NF hierarchy)
# ─────────────────────────────────────────────────────────

class Organization(Base):
    __tablename__ = "organizations"

    id: Mapped[str] = mapped_column(
        sa.String(36), primary_key=True, default=_gen_uuid
    )
    name: Mapped[str] = mapped_column(sa.String(255), nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False
    )

    projects: Mapped[list["Project"]] = relationship(
        back_populates="organization", cascade="all, delete-orphan"
    )


# ─────────────────────────────────────────────────────────
# Project
# ─────────────────────────────────────────────────────────

class Project(Base):
    __tablename__ = "projects"

    id: Mapped[str] = mapped_column(
        sa.String(36), primary_key=True, default=_gen_uuid
    )
    organization_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(sa.String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False
    )

    organization: Mapped["Organization"] = relationship(back_populates="projects")
    queues: Mapped[list["Queue"]] = relationship(
        back_populates="project", cascade="all, delete-orphan"
    )


# ─────────────────────────────────────────────────────────
# Queue   (supports sharding via shard_id)
# ─────────────────────────────────────────────────────────

class Queue(Base):
    __tablename__ = "queues"

    id: Mapped[str] = mapped_column(
        sa.String(36), primary_key=True, default=_gen_uuid
    )
    project_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("projects.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(sa.String(255), nullable=False)
    priority: Mapped[int] = mapped_column(
        sa.Integer, default=5, nullable=False, index=True
    )
    max_concurrency: Mapped[int] = mapped_column(
        sa.Integer, default=10, nullable=False
    )
    status: Mapped[str] = mapped_column(
        sa.String(20), default=QueueStatus.ACTIVE.value, nullable=False, index=True
    )
    # Queue Sharding Pattern — shard_id groups queues for parallel multi-node consumption
    shard_id: Mapped[str | None] = mapped_column(
        sa.String(100), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, onupdate=_now_utc, nullable=False
    )

    project: Mapped["Project"] = relationship(back_populates="queues")
    jobs: Mapped[list["Job"]] = relationship(
        back_populates="queue", cascade="all, delete-orphan"
    )


# ─────────────────────────────────────────────────────────
# Job
# ─────────────────────────────────────────────────────────

class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[str] = mapped_column(
        sa.String(36), primary_key=True, default=_gen_uuid
    )
    queue_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("queues.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # Idempotency: UNIQUE constraint prevents double-dispatch
    idempotency_key: Mapped[str] = mapped_column(
        sa.String(255), unique=True, nullable=False, index=True
    )
    payload: Mapped[dict] = mapped_column(sa.JSON, nullable=False, default=dict)
    # payload_hash enables upstream deduplication (rejects identical active payloads)
    payload_hash: Mapped[str | None] = mapped_column(
        sa.String(64), nullable=True, index=True
    )
    status: Mapped[str] = mapped_column(
        sa.String(20), default=JobStatus.QUEUED.value, nullable=False, index=True
    )
    retry_count: Mapped[int] = mapped_column(sa.Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(sa.Integer, default=3, nullable=False)
    backoff_strategy: Mapped[str] = mapped_column(
        sa.String(20), default=BackoffStrategy.EXPONENTIAL.value, nullable=False
    )
    # Scheduling: run_at enables future/scheduled job execution (EDF fairness)
    run_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False, index=True
    )
    # OTEL trace correlation ID injected at dispatch time
    trace_id: Mapped[str | None] = mapped_column(sa.String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(sa.Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, onupdate=_now_utc, nullable=False
    )

    queue: Mapped["Queue"] = relationship(back_populates="jobs")
    executions: Mapped[list["JobExecution"]] = relationship(
        back_populates="job", cascade="all, delete-orphan"
    )
    # DAG engine: a job can be a parent or child in dependency graphs
    parent_dependencies: Mapped[list["JobDependency"]] = relationship(
        foreign_keys="JobDependency.child_job_id",
        back_populates="child_job",
        cascade="all, delete-orphan",
    )
    child_dependencies: Mapped[list["JobDependency"]] = relationship(
        foreign_keys="JobDependency.parent_job_id",
        back_populates="parent_job",
        cascade="all, delete-orphan",
    )


# ─────────────────────────────────────────────────────────
# Job Execution  (per-attempt audit log)
# ─────────────────────────────────────────────────────────

class JobExecution(Base):
    __tablename__ = "job_executions"

    id: Mapped[str] = mapped_column(
        sa.String(36), primary_key=True, default=_gen_uuid
    )
    job_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    worker_id: Mapped[str] = mapped_column(sa.String(255), nullable=False)
    attempt: Mapped[int] = mapped_column(sa.Integer, default=1, nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True), default=_now_utc, nullable=False
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        sa.DateTime(timezone=True), nullable=True
    )
    error_message: Mapped[str | None] = mapped_column(sa.Text, nullable=True)

    job: Mapped["Job"] = relationship(back_populates="executions")


# ─────────────────────────────────────────────────────────
# Job Dependency  (DAG engine — directed acyclic graph edges)
# child executes only after parent COMPLETED successfully
# ─────────────────────────────────────────────────────────

class JobDependency(Base):
    __tablename__ = "job_dependencies"

    parent_job_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    child_job_id: Mapped[str] = mapped_column(
        sa.String(36),
        sa.ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )

    parent_job: Mapped["Job"] = relationship(
        foreign_keys=[parent_job_id], back_populates="child_dependencies"
    )
    child_job: Mapped["Job"] = relationship(
        foreign_keys=[child_job_id], back_populates="parent_dependencies"
    )
