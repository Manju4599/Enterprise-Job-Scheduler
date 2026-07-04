"""
schemas.py — Pydantic v2 request/response models for all API endpoints.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


# ─────────────────────────────────────────────────────────
# Shared Enums (mirror models.py enums for API validation)
# ─────────────────────────────────────────────────────────

class QueueStatusEnum(str, Enum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"


class JobStatusEnum(str, Enum):
    QUEUED = "QUEUED"
    SCHEDULED = "SCHEDULED"
    CLAIMED = "CLAIMED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEAD = "DEAD"


class BackoffStrategyEnum(str, Enum):
    EXPONENTIAL = "EXPONENTIAL"
    LINEAR = "LINEAR"
    FIXED = "FIXED"


# ─────────────────────────────────────────────────────────
# Request schemas
# ─────────────────────────────────────────────────────────

class CreateOrganizationRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=255, examples=["Acme Corp"])


class CreateProjectRequest(BaseModel):
    organization_id: str
    name: str = Field(..., min_length=1, max_length=255, examples=["Payments Platform"])


class CreateQueueRequest(BaseModel):
    project_id: str
    name: str = Field(..., min_length=1, max_length=255, examples=["email-notifications"])
    priority: int = Field(default=5, ge=1, le=100, description="Higher = processed first")
    max_concurrency: int = Field(default=10, ge=1, le=500, description="Bulkhead slot count")
    shard_id: Optional[str] = Field(
        default=None,
        max_length=100,
        description="Shard identifier for queue partitioning (e.g. 'shard-us-east-1')",
    )


class DispatchJobRequest(BaseModel):
    queue_id: str
    idempotency_key: str = Field(
        ..., min_length=1, max_length=255,
        description="Unique key — duplicate submits return the original job.",
        examples=["order-payment-12345"],
    )
    payload: dict[str, Any] = Field(default_factory=dict)
    max_retries: int = Field(default=3, ge=0, le=20)
    backoff_strategy: BackoffStrategyEnum = BackoffStrategyEnum.EXPONENTIAL
    run_at: Optional[datetime] = Field(
        default=None,
        description="Schedule job for future execution. None = run immediately (QUEUED).",
    )
    dependencies: list[str] = Field(
        default_factory=list,
        description="Parent job IDs that must COMPLETE before this job runs (DAG engine).",
    )


class UpdatePayloadRequest(BaseModel):
    payload: dict[str, Any] = Field(..., description="Corrected payload for DLQ replay.")


# ─────────────────────────────────────────────────────────
# Response schemas
# ─────────────────────────────────────────────────────────

class OrganizationResponse(BaseModel):
    id: str
    name: str
    created_at: datetime
    model_config = {"from_attributes": True}


class ProjectResponse(BaseModel):
    id: str
    organization_id: str
    name: str
    created_at: datetime
    model_config = {"from_attributes": True}


class QueueResponse(BaseModel):
    id: str
    project_id: str
    name: str
    priority: int
    max_concurrency: int
    status: str
    shard_id: Optional[str]
    created_at: datetime
    model_config = {"from_attributes": True}


class JobResponse(BaseModel):
    id: str
    queue_id: str
    idempotency_key: str
    payload: dict[str, Any]
    status: str
    retry_count: int
    max_retries: int
    backoff_strategy: str
    run_at: datetime
    trace_id: Optional[str]
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime
    model_config = {"from_attributes": True}


class JobExecutionResponse(BaseModel):
    id: str
    job_id: str
    worker_id: str
    attempt: int
    started_at: datetime
    finished_at: Optional[datetime]
    error_message: Optional[str]
    model_config = {"from_attributes": True}


# ── Telemetry ──────────────────────────────────────────────

class StatusCountItem(BaseModel):
    status: str
    count: int


class QueueDepthItem(BaseModel):
    queue_id: str
    queue_name: str
    depth: int
    priority: int
    status: str
    shard_id: Optional[str]


class TelemetryResponse(BaseModel):
    status_counts: list[StatusCountItem]
    queue_depths: list[QueueDepthItem]
    total_jobs: int
    throughput_last_minute: int
    p95_execution_ms: float
    active_workers: int
    cpu_percent: float
    memory_percent: float


# ── DLQ ───────────────────────────────────────────────────

class DLQEntryResponse(BaseModel):
    id: str
    queue_id: str
    idempotency_key: str
    payload: dict[str, Any]
    retry_count: int
    max_retries: int
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime
    model_config = {"from_attributes": True}


# ── AI Summary ────────────────────────────────────────────

class AISummaryResponse(BaseModel):
    job_id: str
    status: str
    error_message: Optional[str]
    summary: str
    probable_cause: str
    recommended_fix: str
    confidence: str


# ── DAG ───────────────────────────────────────────────────

class DAGNodeResponse(BaseModel):
    id: str
    status: str
    idempotency_key: str


class DAGEdgeResponse(BaseModel):
    parent_id: str
    child_id: str


class DAGResponse(BaseModel):
    job_id: str
    nodes: list[DAGNodeResponse]
    edges: list[DAGEdgeResponse]
