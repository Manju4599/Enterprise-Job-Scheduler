"""
main.py — FastAPI Gateway for the Enterprise Distributed Job Scheduler.

Endpoints:
  POST   /api/v1/organizations
  GET    /api/v1/organizations
  POST   /api/v1/projects
  POST   /api/v1/queues
  GET    /api/v1/queues
  PATCH  /api/v1/queues/{id}/pause
  PATCH  /api/v1/queues/{id}/resume
  POST   /api/v1/jobs/dispatch        ← idempotency + hash dedup + NOTIFY
  GET    /api/v1/jobs
  GET    /api/v1/jobs/{id}
  GET    /api/v1/jobs/{id}/executions
  GET    /api/v1/metrics/telemetry    ← real-time telemetry
  GET    /api/v1/dlq                  ← dead letter queue list
  POST   /api/v1/dlq/{id}/replay      ← replay dead job
  PATCH  /api/v1/dlq/{id}/payload     ← edit dead job payload
  GET    /api/v1/jobs/{id}/ai-summary ← AI root-cause analysis
  GET    /api/v1/jobs/{id}/dag        ← DAG dependency graph
"""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import psutil
import sqlalchemy as sa
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.middleware.base import BaseHTTPMiddleware

from database import get_db, init_db
from models import (
    BackoffStrategy,
    Job,
    JobDependency,
    JobExecution,
    JobStatus,
    Organization,
    Project,
    Queue,
    QueueStatus,
)
from schemas import (
    AISummaryResponse,
    CreateOrganizationRequest,
    CreateProjectRequest,
    CreateQueueRequest,
    DAGEdgeResponse,
    DAGNodeResponse,
    DAGResponse,
    DispatchJobRequest,
    DLQEntryResponse,
    JobResponse,
    OrganizationResponse,
    ProjectResponse,
    QueueDepthItem,
    QueueResponse,
    StatusCountItem,
    TelemetryResponse,
    UpdatePayloadRequest,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────
# Shared state (worker heartbeats update these)
# ─────────────────────────────────────────────────────────
_worker_state: dict[str, Any] = {
    "active_workers": 0,
    "throughput_last_minute": 0,
    "p95_execution_ms": 0.0,
}


# ─────────────────────────────────────────────────────────
# Lifespan
# ─────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("🚀 Initializing database schema …")
    await init_db()
    logger.info("✅ Database ready — all tables created.")
    yield
    logger.info("👋 API gateway shutting down.")


# ─────────────────────────────────────────────────────────
# App
# ─────────────────────────────────────────────────────────
app = FastAPI(
    title="Enterprise Distributed Job Scheduler",
    description=(
        "Production-grade multi-tenant job scheduling platform. "
        "Supports idempotency, sharding, DAG workflows, DLQ, and AI summaries."
    ),
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─────────────────────────────────────────────────────────
# OpenTelemetry-style Trace-ID middleware (console exporter)
# ─────────────────────────────────────────────────────────
class TraceIDMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        trace_id = request.headers.get("X-Trace-ID") or str(uuid.uuid4())
        request.state.trace_id = trace_id
        t0 = time.monotonic()
        response = await call_next(request)
        elapsed_ms = (time.monotonic() - t0) * 1000
        response.headers["X-Trace-ID"] = trace_id
        response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.2f}"
        logger.info(
            "[OTEL SPAN] trace=%s  %s %s → %d  (%.1fms)",
            trace_id, request.method, request.url.path, response.status_code, elapsed_ms,
        )
        return response


app.add_middleware(TraceIDMiddleware)


# ─────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────
def _now() -> datetime:
    return datetime.now(timezone.utc)


def _hash_payload(payload: dict) -> str:
    serialized = str(sorted(str(payload).encode()))
    return hashlib.sha256(serialized.encode()).hexdigest()


def _trace_id(request: Request) -> str:
    return getattr(request.state, "trace_id", str(uuid.uuid4()))


async def _pg_notify(db: AsyncSession, job_id: str) -> None:
    """Send PostgreSQL NOTIFY to wake workers immediately.
    Silently no-ops on SQLite (worker falls back to adaptive polling)."""
    try:
        await db.execute(sa.text(f"NOTIFY job_engine_channel, '{job_id}'"))
        await db.commit()
    except Exception:
        pass  # SQLite does not support NOTIFY — graceful degradation


# ═══════════════════════════════════════════════════════════
# ORGANIZATIONS
# ═══════════════════════════════════════════════════════════

@app.post(
    "/api/v1/organizations",
    response_model=OrganizationResponse,
    status_code=201,
    tags=["Organizations"],
    summary="Create organization",
)
async def create_organization(
    req: CreateOrganizationRequest, db: AsyncSession = Depends(get_db)
):
    org = Organization(id=str(uuid.uuid4()), name=req.name)
    db.add(org)
    await db.commit()
    await db.refresh(org)
    return org


@app.get(
    "/api/v1/organizations",
    response_model=list[OrganizationResponse],
    tags=["Organizations"],
)
async def list_organizations(db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        sa.select(Organization).order_by(Organization.created_at.desc())
    )
    return result.scalars().all()


# ═══════════════════════════════════════════════════════════
# PROJECTS
# ═══════════════════════════════════════════════════════════

@app.post(
    "/api/v1/projects",
    response_model=ProjectResponse,
    status_code=201,
    tags=["Projects"],
)
async def create_project(
    req: CreateProjectRequest, db: AsyncSession = Depends(get_db)
):
    if not await db.get(Organization, req.organization_id):
        raise HTTPException(404, "Organization not found")
    proj = Project(
        id=str(uuid.uuid4()),
        organization_id=req.organization_id,
        name=req.name,
    )
    db.add(proj)
    await db.commit()
    await db.refresh(proj)
    return proj


@app.get("/api/v1/projects", response_model=list[ProjectResponse], tags=["Projects"])
async def list_projects(db: AsyncSession = Depends(get_db)):
    result = await db.execute(sa.select(Project).order_by(Project.created_at.desc()))
    return result.scalars().all()


# ═══════════════════════════════════════════════════════════
# QUEUES
# ═══════════════════════════════════════════════════════════

@app.post(
    "/api/v1/queues",
    response_model=QueueResponse,
    status_code=201,
    tags=["Queues"],
    summary="Create queue with priority and shard configuration",
)
async def create_queue(
    req: CreateQueueRequest, db: AsyncSession = Depends(get_db)
):
    if not await db.get(Project, req.project_id):
        raise HTTPException(404, "Project not found")
    queue = Queue(
        id=str(uuid.uuid4()),
        project_id=req.project_id,
        name=req.name,
        priority=req.priority,
        max_concurrency=req.max_concurrency,
        status=QueueStatus.ACTIVE.value,
        shard_id=req.shard_id,
    )
    db.add(queue)
    await db.commit()
    await db.refresh(queue)
    logger.info(
        "Queue created: name=%s  priority=%d  concurrency=%d  shard=%s",
        queue.name, queue.priority, queue.max_concurrency, queue.shard_id,
    )
    return queue


@app.get("/api/v1/queues", response_model=list[QueueResponse], tags=["Queues"])
async def list_queues(db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        sa.select(Queue).order_by(Queue.priority.desc(), Queue.name)
    )
    return result.scalars().all()


@app.patch(
    "/api/v1/queues/{queue_id}/pause",
    response_model=QueueResponse,
    tags=["Queues"],
)
async def pause_queue(queue_id: str, db: AsyncSession = Depends(get_db)):
    q = await db.get(Queue, queue_id)
    if not q:
        raise HTTPException(404, "Queue not found")
    q.status = QueueStatus.PAUSED.value
    await db.commit()
    await db.refresh(q)
    return q


@app.patch(
    "/api/v1/queues/{queue_id}/resume",
    response_model=QueueResponse,
    tags=["Queues"],
)
async def resume_queue(queue_id: str, db: AsyncSession = Depends(get_db)):
    q = await db.get(Queue, queue_id)
    if not q:
        raise HTTPException(404, "Queue not found")
    q.status = QueueStatus.ACTIVE.value
    await db.commit()
    await db.refresh(q)
    return q


# ═══════════════════════════════════════════════════════════
# JOB DISPATCH
# ═══════════════════════════════════════════════════════════

@app.post(
    "/api/v1/jobs/dispatch",
    response_model=JobResponse,
    status_code=201,
    tags=["Jobs"],
    summary="Dispatch job with idempotency guarantee and NOTIFY wake-up",
)
async def dispatch_job(
    req: DispatchJobRequest,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    trace = _trace_id(request)

    # ── 1. Idempotency key collision check ──────────────────
    existing = (
        await db.execute(
            sa.select(Job).where(Job.idempotency_key == req.idempotency_key)
        )
    ).scalar_one_or_none()
    if existing:
        logger.info("[TRACE:%s] Idempotency hit: key=%s → %s", trace, req.idempotency_key, existing.id)
        return existing  # Return original (idempotent)

    # ── 2. Upstream payload deduplication (hash check) ──────
    p_hash = _hash_payload(req.payload)
    duplicate = (
        await db.execute(
            sa.select(Job).where(
                Job.payload_hash == p_hash,
                Job.queue_id == req.queue_id,
                Job.status.notin_([JobStatus.COMPLETED.value, JobStatus.DEAD.value]),
            )
        )
    ).scalar_one_or_none()
    if duplicate:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "DUPLICATE_PAYLOAD",
                "message": "An identical active payload already exists in this queue. "
                           "Use a distinct idempotency_key or wait for the existing job to finish.",
                "existing_job_id": duplicate.id,
            },
        )

    # ── 3. Queue validation ─────────────────────────────────
    queue = await db.get(Queue, req.queue_id)
    if not queue:
        raise HTTPException(404, "Queue not found")

    # ── 4. Scheduling fairness: determine initial status ────
    now = _now()
    if req.run_at and req.run_at > now:
        initial_status = JobStatus.SCHEDULED.value   # EDF — future scheduled
    else:
        initial_status = JobStatus.QUEUED.value       # FIFO / immediate

    job = Job(
        id=str(uuid.uuid4()),
        queue_id=req.queue_id,
        idempotency_key=req.idempotency_key,
        payload=req.payload,
        payload_hash=p_hash,
        status=initial_status,
        max_retries=req.max_retries,
        backoff_strategy=req.backoff_strategy.value,
        run_at=req.run_at or now,
        trace_id=trace,
        error_message=None,
    )
    db.add(job)
    await db.flush()

    # ── 5. DAG dependency edges ─────────────────────────────
    for parent_id in req.dependencies:
        db.add(JobDependency(parent_job_id=parent_id, child_job_id=job.id))

    await db.commit()
    await db.refresh(job)

    # ── 6. Wake workers via NOTIFY ──────────────────────────
    await _pg_notify(db, job.id)

    logger.info(
        "[TRACE:%s] Job dispatched: id=%s  status=%s  queue=%s  run_at=%s",
        trace, job.id, initial_status, queue.name, job.run_at.isoformat(),
    )
    return job


# ═══════════════════════════════════════════════════════════
# JOB QUERIES
# ═══════════════════════════════════════════════════════════

@app.get("/api/v1/jobs", response_model=list[JobResponse], tags=["Jobs"])
async def list_jobs(
    status: Optional[str] = None,
    queue_id: Optional[str] = None,
    limit: int = 50,
    db: AsyncSession = Depends(get_db),
):
    q = sa.select(Job).order_by(Job.created_at.desc()).limit(limit)
    if status:
        q = q.where(Job.status == status)
    if queue_id:
        q = q.where(Job.queue_id == queue_id)
    return (await db.execute(q)).scalars().all()


@app.get("/api/v1/jobs/{job_id}", response_model=JobResponse, tags=["Jobs"])
async def get_job(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await db.get(Job, job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return job


@app.get("/api/v1/jobs/{job_id}/executions", tags=["Jobs"])
async def get_executions(job_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        sa.select(JobExecution)
        .where(JobExecution.job_id == job_id)
        .order_by(JobExecution.started_at.desc())
    )
    return [
        {
            "id": e.id,
            "job_id": e.job_id,
            "worker_id": e.worker_id,
            "attempt": e.attempt,
            "started_at": e.started_at.isoformat(),
            "finished_at": e.finished_at.isoformat() if e.finished_at else None,
            "error_message": e.error_message,
        }
        for e in result.scalars().all()
    ]


# ═══════════════════════════════════════════════════════════
# METRICS / TELEMETRY
# ═══════════════════════════════════════════════════════════

@app.get(
    "/api/v1/metrics/telemetry",
    response_model=TelemetryResponse,
    tags=["Metrics"],
    summary="Real-time system telemetry: status counts, queue depths, P95, CPU/MEM",
)
async def get_telemetry(db: AsyncSession = Depends(get_db)):
    # ── Status counts (per-status job totals) ───────────────
    sc_rows = (
        await db.execute(
            sa.select(Job.status, sa.func.count(Job.id)).group_by(Job.status)
        )
    ).fetchall()
    status_counts = [StatusCountItem(status=r[0], count=r[1]) for r in sc_rows]

    # ── Queue depths (pending jobs per queue) ───────────────
    qd_rows = (
        await db.execute(
            sa.select(
                Queue.id,
                Queue.name,
                Queue.priority,
                Queue.status,
                Queue.shard_id,
                sa.func.count(Job.id).label("depth"),
            )
            .outerjoin(
                Job,
                sa.and_(
                    Job.queue_id == Queue.id,
                    Job.status.in_([JobStatus.QUEUED.value, JobStatus.SCHEDULED.value]),
                ),
            )
            .group_by(Queue.id, Queue.name, Queue.priority, Queue.status, Queue.shard_id)
            .order_by(Queue.priority.desc())
        )
    ).fetchall()
    queue_depths = [
        QueueDepthItem(
            queue_id=r[0], queue_name=r[1], priority=r[2],
            status=r[3], shard_id=r[4], depth=r[5],
        )
        for r in qd_rows
    ]

    # ── Total job count ─────────────────────────────────────
    total = (await db.execute(sa.select(sa.func.count(Job.id)))).scalar() or 0

    # ── Throughput: completions in last 60 seconds ──────────
    one_min_ago = _now() - timedelta(seconds=60)
    throughput = (
        await db.execute(
            sa.select(sa.func.count(JobExecution.id))
            .where(
                JobExecution.finished_at >= one_min_ago,
                JobExecution.error_message.is_(None),
            )
        )
    ).scalar() or 0

    # ── P95 execution time from recent executions ───────────
    exec_rows = (
        await db.execute(
            sa.select(JobExecution.started_at, JobExecution.finished_at)
            .where(JobExecution.finished_at.isnot(None))
            .order_by(JobExecution.started_at.desc())
            .limit(100)
        )
    ).fetchall()
    durations = [
        (r[1] - r[0]).total_seconds() * 1000
        for r in exec_rows
        if r[0] and r[1]
    ]
    p95 = 0.0
    if durations:
        durations.sort()
        p95 = durations[min(int(len(durations) * 0.95), len(durations) - 1)]

    return TelemetryResponse(
        status_counts=status_counts,
        queue_depths=queue_depths,
        total_jobs=total,
        throughput_last_minute=throughput + _worker_state["throughput_last_minute"],
        p95_execution_ms=p95 or _worker_state["p95_execution_ms"],
        active_workers=_worker_state["active_workers"],
        cpu_percent=psutil.cpu_percent(interval=None),
        memory_percent=psutil.virtual_memory().percent,
    )


# ═══════════════════════════════════════════════════════════
# DLQ — Dead Letter Queue Operations
# ═══════════════════════════════════════════════════════════

@app.get(
    "/api/v1/dlq",
    response_model=list[DLQEntryResponse],
    tags=["DLQ"],
    summary="List all dead-lettered jobs for inspection",
)
async def list_dlq(limit: int = 100, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        sa.select(Job)
        .where(Job.status == JobStatus.DEAD.value)
        .order_by(Job.updated_at.desc())
        .limit(limit)
    )
    return result.scalars().all()


@app.post(
    "/api/v1/dlq/{job_id}/replay",
    response_model=JobResponse,
    status_code=201,
    tags=["DLQ"],
    summary="Clone dead job back into QUEUED state for replay",
)
async def replay_dlq_job(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await db.get(Job, job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    if job.status != JobStatus.DEAD.value:
        raise HTTPException(400, f"Job must be DEAD to replay (current: {job.status})")

    new_job = Job(
        id=str(uuid.uuid4()),
        queue_id=job.queue_id,
        idempotency_key=f"{job.idempotency_key}_replay_{int(time.time())}",
        payload=job.payload,
        payload_hash=_hash_payload(job.payload),
        status=JobStatus.QUEUED.value,
        retry_count=0,
        max_retries=job.max_retries,
        backoff_strategy=job.backoff_strategy,
        run_at=_now(),
        trace_id=str(uuid.uuid4()),
        error_message=None,
    )
    db.add(new_job)
    await db.commit()
    await db.refresh(new_job)
    await _pg_notify(db, new_job.id)
    logger.info("DLQ replay: original=%s → new=%s", job_id, new_job.id)
    return new_job


@app.patch(
    "/api/v1/dlq/{job_id}/payload",
    response_model=JobResponse,
    tags=["DLQ"],
    summary="Edit corrupted payload of a dead job before replay",
)
async def update_dlq_payload(
    job_id: str, req: UpdatePayloadRequest, db: AsyncSession = Depends(get_db)
):
    job = await db.get(Job, job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    if job.status != JobStatus.DEAD.value:
        raise HTTPException(400, "Can only edit payload of DEAD jobs")
    job.payload = req.payload
    job.payload_hash = _hash_payload(req.payload)
    await db.commit()
    await db.refresh(job)
    return job


# ═══════════════════════════════════════════════════════════
# AI FAILURE SUMMARY  (intelligent pattern-matcher mock)
# ═══════════════════════════════════════════════════════════

_AI_PATTERNS = [
    {
        "keywords": ["timeout", "timed out", "connection reset", "connection refused"],
        "summary": "Network connectivity failure caused job to time out.",
        "probable_cause": "Downstream service was unreachable or response exceeded the configured timeout threshold.",
        "recommended_fix": "Increase connection timeout configuration and wrap the external call with a circuit breaker and exponential backoff.",
    },
    {
        "keywords": ["keyerror", "missing key", "null", "nonetype", "attribute error"],
        "summary": "Payload validation failure — required field is absent or null.",
        "probable_cause": "The job payload is missing a required field, causing an unhandled exception in the worker.",
        "recommended_fix": "Add strict Pydantic schema validation at dispatch time. Use the DLQ payload editor to inject the missing field, then replay.",
    },
    {
        "keywords": ["403", "401", "unauthorized", "forbidden", "permission denied"],
        "summary": "Authorization failure during job execution.",
        "probable_cause": "Worker credentials are expired or the service account lacks required IAM permissions.",
        "recommended_fix": "Rotate authentication tokens and verify service account permissions for the target resource.",
    },
    {
        "keywords": ["memory", "oom", "out of memory", "killed", "resource exhausted"],
        "summary": "Resource exhaustion caused process termination.",
        "probable_cause": "Job payload processing exceeded available memory limits.",
        "recommended_fix": "Implement streaming/chunked processing for large payloads or increase container memory limits.",
    },
    {
        "keywords": ["unique", "duplicate", "constraint", "integrity"],
        "summary": "Database constraint violation in job payload processing.",
        "probable_cause": "The job attempted to insert or update a record that violates a unique or foreign-key constraint.",
        "recommended_fix": "Implement upsert semantics (INSERT ... ON CONFLICT DO UPDATE) in the job handler logic.",
    },
]


@app.get(
    "/api/v1/jobs/{job_id}/ai-summary",
    response_model=AISummaryResponse,
    tags=["AI"],
    summary="AI-powered failure root-cause analysis and fix recommendations",
)
async def get_ai_summary(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await db.get(Job, job_id)
    if not job:
        raise HTTPException(404, "Job not found")

    error_text = (job.error_message or "").lower()
    matched = None
    confidence = "LOW"

    for pattern in _AI_PATTERNS:
        if any(kw in error_text for kw in pattern["keywords"]):
            matched = pattern
            confidence = "HIGH"
            break

    if not matched:
        matched = {
            "summary": "Unknown failure type — requires manual investigation.",
            "probable_cause": (
                f"Job exhausted {job.retry_count}/{job.max_retries} retries. "
                f"Last error: {job.error_message or 'No error message recorded.'}"
            ),
            "recommended_fix": (
                "Review worker logs for the full stack trace. "
                "Check the /api/v1/jobs/{id}/executions endpoint for per-attempt error details. "
                "Use the DLQ payload editor to adjust and replay if the payload is corrupted."
            ),
        }
        confidence = "MEDIUM"

    return AISummaryResponse(
        job_id=job_id,
        status=job.status,
        error_message=job.error_message,
        summary=matched["summary"],
        probable_cause=matched["probable_cause"],
        recommended_fix=matched["recommended_fix"],
        confidence=confidence,
    )


# ═══════════════════════════════════════════════════════════
# DAG — Workflow / Dependency Graph
# ═══════════════════════════════════════════════════════════

@app.get(
    "/api/v1/jobs/{job_id}/dag",
    response_model=DAGResponse,
    tags=["DAG"],
    summary="Return full DAG dependency graph (ancestors + descendants)",
)
async def get_dag(job_id: str, db: AsyncSession = Depends(get_db)):
    if not await db.get(Job, job_id):
        raise HTTPException(404, "Job not found")

    visited: dict[str, DAGNodeResponse] = {}
    edges: list[DAGEdgeResponse] = []

    async def _collect(jid: str) -> None:
        if jid in visited:
            return
        j = await db.get(Job, jid)
        if not j:
            return
        visited[jid] = DAGNodeResponse(
            id=j.id, status=j.status, idempotency_key=j.idempotency_key
        )
        # Parents (this job depends on them)
        for dep in (
            await db.execute(
                sa.select(JobDependency).where(JobDependency.child_job_id == jid)
            )
        ).scalars().all():
            edges.append(DAGEdgeResponse(parent_id=dep.parent_job_id, child_id=jid))
            await _collect(dep.parent_job_id)
        # Children (depend on this job)
        for dep in (
            await db.execute(
                sa.select(JobDependency).where(JobDependency.parent_job_id == jid)
            )
        ).scalars().all():
            edges.append(DAGEdgeResponse(parent_id=jid, child_id=dep.child_job_id))
            await _collect(dep.child_job_id)

    await _collect(job_id)
    return DAGResponse(job_id=job_id, nodes=list(visited.values()), edges=edges)


# ═══════════════════════════════════════════════════════════
# INTERNAL — Worker heartbeat (called by worker process)
# ═══════════════════════════════════════════════════════════

@app.post("/api/v1/internal/worker-heartbeat", include_in_schema=False)
async def worker_heartbeat(data: dict):
    _worker_state["active_workers"] = data.get("active_workers", 0)
    _worker_state["throughput_last_minute"] = data.get("throughput_last_minute", 0)
    _worker_state["p95_execution_ms"] = data.get("p95_execution_ms", 0.0)
    return {"ok": True}


@app.get("/", include_in_schema=False)
async def root():
    return {
        "service": "Enterprise Distributed Job Scheduler",
        "version": "1.0.0",
        "docs": "/docs",
        "telemetry": "/api/v1/metrics/telemetry",
    }
