"""
test_scheduler.py — Automated tests for the Enterprise Distributed Job Scheduler.

Run from scheduler_project/backend/:
    pip install pytest pytest-asyncio httpx
    pytest tests/ -v

Tests cover:
  • API health & basic CRUD
  • Idempotency key collision
  • Payload hash deduplication
  • Telemetry accuracy
  • DLQ replay & payload edit
  • Circuit breaker state machine
  • Backoff strategy calculations
  • DAG dependency gating
  • Scheduled job (future run_at)
  • Queue pause/resume
  • AI summary pattern matching
"""

import asyncio
import sys
import os
import uuid
import pytest
import pytest_asyncio

# Add parent dir to path so imports work when running from backend/
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import datetime, timezone, timedelta
from httpx import AsyncClient, ASGITransport

# Use in-memory SQLite for tests (isolated from dev db)
os.environ["DATABASE_URL"] = "sqlite+aiosqlite:///:memory:"

from main import app
from database import init_db, engine, Base
from circuit_breaker import CircuitBreaker, CircuitOpenError, CircuitState
from worker import _backoff_seconds


# ─────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────

@pytest_asyncio.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_db():
    """Create all tables once per test session."""
    await init_db()
    yield
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


@pytest_asyncio.fixture(scope="session")
async def client():
    """Shared AsyncClient across all tests."""
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test"
    ) as c:
        yield c


@pytest_asyncio.fixture(scope="session")
async def org_id(client):
    res = await client.post("/api/v1/organizations", json={"name": "Test Org"})
    assert res.status_code == 201
    return res.json()["id"]


@pytest_asyncio.fixture(scope="session")
async def project_id(client, org_id):
    res = await client.post("/api/v1/projects", json={
        "organization_id": org_id, "name": "Test Project"
    })
    assert res.status_code == 201
    return res.json()["id"]


@pytest_asyncio.fixture(scope="session")
async def queue_id(client, project_id):
    res = await client.post("/api/v1/queues", json={
        "project_id": project_id,
        "name": "test-queue",
        "priority": 50,
        "max_concurrency": 5,
    })
    assert res.status_code == 201
    return res.json()["id"]


def unique_key(prefix="job"):
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


# ─────────────────────────────────────────────────────────
# 1. Health & Basic CRUD
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_health_check(client):
    """API root should return service info."""
    res = await client.get("/")
    assert res.status_code == 200
    data = res.json()
    assert data["service"] == "Enterprise Distributed Job Scheduler"
    assert data["version"] == "1.0.0"


@pytest.mark.asyncio
async def test_create_organization(client):
    """Organization creation returns 201 with valid UUID."""
    res = await client.post("/api/v1/organizations", json={"name": "New Org"})
    assert res.status_code == 201
    data = res.json()
    assert "id" in data
    assert len(data["id"]) == 36  # UUID format
    assert data["name"] == "New Org"


@pytest.mark.asyncio
async def test_create_queue(client, project_id):
    """Queue creation with priority and shard_id."""
    res = await client.post("/api/v1/queues", json={
        "project_id": project_id,
        "name": "sharded-queue",
        "priority": 90,
        "max_concurrency": 20,
        "shard_id": "shard-us-east-1",
    })
    assert res.status_code == 201
    data = res.json()
    assert data["priority"] == 90
    assert data["max_concurrency"] == 20
    assert data["shard_id"] == "shard-us-east-1"
    assert data["status"] == "ACTIVE"


@pytest.mark.asyncio
async def test_list_queues(client, queue_id):
    """Queue list returns at least the created queue."""
    res = await client.get("/api/v1/queues")
    assert res.status_code == 200
    ids = [q["id"] for q in res.json()]
    assert queue_id in ids


# ─────────────────────────────────────────────────────────
# 2. Job Dispatch
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_dispatch_job(client, queue_id):
    """Job dispatch returns 201 with QUEUED status."""
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dispatch"),
        "payload": {"type": "email", "to": "test@example.com"},
        "max_retries": 3,
        "backoff_strategy": "EXPONENTIAL",
    })
    assert res.status_code == 201
    data = res.json()
    assert data["status"] == "QUEUED"
    assert data["retry_count"] == 0
    assert data["max_retries"] == 3
    assert data["backoff_strategy"] == "EXPONENTIAL"
    assert "trace_id" in data
    assert data["trace_id"] is not None


@pytest.mark.asyncio
async def test_scheduled_job(client, queue_id):
    """Job with future run_at should get SCHEDULED status."""
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("scheduled"),
        "payload": {"type": "report"},
        "run_at": future,
    })
    assert res.status_code == 201
    assert res.json()["status"] == "SCHEDULED"


@pytest.mark.asyncio
async def test_get_job(client, queue_id):
    """Can retrieve a job by ID."""
    # Dispatch first
    key = unique_key("getjob")
    dispatch_res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": key,
        "payload": {"type": "test"},
    })
    job_id = dispatch_res.json()["id"]

    # Retrieve
    res = await client.get(f"/api/v1/jobs/{job_id}")
    assert res.status_code == 200
    assert res.json()["id"] == job_id
    assert res.json()["idempotency_key"] == key


# ─────────────────────────────────────────────────────────
# 3. Idempotency
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_idempotency_same_key_returns_same_job(client, queue_id):
    """Submitting the same idempotency_key twice returns the same job ID."""
    key = unique_key("idem")
    payload = {"type": "payment", "order_id": "ORD-001"}

    res1 = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id, "idempotency_key": key, "payload": payload
    })
    res2 = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id, "idempotency_key": key, "payload": payload
    })

    assert res1.status_code == 201
    assert res2.status_code == 201
    assert res1.json()["id"] == res2.json()["id"], \
        "Idempotent re-submit must return the original job ID"


# ─────────────────────────────────────────────────────────
# 4. Payload Deduplication
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_payload_deduplication_returns_409(client, queue_id):
    """Identical payload with different key on same active job → 409."""
    payload = {"type": "dedup-test", "value": uuid.uuid4().hex}

    res1 = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dedup-a"),
        "payload": payload,
    })
    assert res1.status_code == 201

    res2 = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dedup-b"),  # different key
        "payload": payload,                          # same payload
    })
    assert res2.status_code == 409
    assert res2.json()["detail"]["error"] == "DUPLICATE_PAYLOAD"


# ─────────────────────────────────────────────────────────
# 5. Telemetry
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_telemetry_reflects_dispatched_jobs(client, queue_id):
    """Telemetry should show non-zero total_jobs after dispatching."""
    await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("tel"),
        "payload": {"type": "telemetry-test"},
    })

    res = await client.get("/api/v1/metrics/telemetry")
    assert res.status_code == 200
    data = res.json()

    assert data["total_jobs"] > 0
    assert "status_counts" in data
    assert "queue_depths" in data
    assert isinstance(data["cpu_percent"], float)
    assert isinstance(data["memory_percent"], float)
    assert isinstance(data["p95_execution_ms"], float)

    statuses = [sc["status"] for sc in data["status_counts"]]
    assert "QUEUED" in statuses or "SCHEDULED" in statuses


@pytest.mark.asyncio
async def test_telemetry_queue_depth(client, project_id):
    """Queue depth should reflect pending jobs."""
    # Create a dedicated queue for depth testing
    q_res = await client.post("/api/v1/queues", json={
        "project_id": project_id,
        "name": f"depth-test-queue-{uuid.uuid4().hex[:6]}",
        "priority": 10,
        "max_concurrency": 2,
    })
    qid = q_res.json()["id"]

    # Dispatch 3 jobs with fully unique keys and payloads
    for i in range(3):
        await client.post("/api/v1/jobs/dispatch", json={
            "queue_id": qid,
            "idempotency_key": unique_key(f"depth"),
            "payload": {"type": "depth", "run": uuid.uuid4().hex},
        })

    tel = (await client.get("/api/v1/metrics/telemetry")).json()
    queue_info = next((q for q in tel["queue_depths"] if q["queue_id"] == qid), None)
    assert queue_info is not None
    # depth counts pending jobs (QUEUED + SCHEDULED)
    assert queue_info["depth"] >= 1


# ─────────────────────────────────────────────────────────
# 6. DLQ Operations
# ─────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def dead_job_id(client, queue_id):
    """Create a job and manually force it to DEAD state via DB for testing."""
    from database import AsyncSessionLocal
    from models import Job, JobStatus

    # Use fully unique payload to avoid dedup 409
    unique_val = uuid.uuid4().hex
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dlq"),
        "payload": {"type": "dlq-test", "run": unique_val},
        "max_retries": 1,
    })
    assert res.status_code == 201, f"Expected 201, got {res.status_code}: {res.text}"
    job_id = res.json()["id"]

    # Force to DEAD state
    async with AsyncSessionLocal() as session:
        job = await session.get(Job, job_id)
        job.status = JobStatus.DEAD.value
        job.retry_count = 2
        job.error_message = "timeout: connection refused"
        await session.commit()

    return job_id


@pytest.mark.asyncio
async def test_dlq_list(client, dead_job_id):
    """DLQ list should contain the dead job."""
    res = await client.get("/api/v1/dlq")
    assert res.status_code == 200
    ids = [j["id"] for j in res.json()]
    assert dead_job_id in ids


@pytest.mark.asyncio
async def test_dlq_replay(client, dead_job_id):
    """Replaying a dead job creates a new QUEUED job."""
    res = await client.post(f"/api/v1/dlq/{dead_job_id}/replay")
    assert res.status_code == 201
    data = res.json()
    assert data["status"] == "QUEUED"
    assert data["retry_count"] == 0
    assert data["id"] != dead_job_id  # New job ID


@pytest.mark.asyncio
async def test_dlq_payload_edit(client, dead_job_id):
    """Editing a dead job's payload updates it successfully."""
    new_payload = {"type": "dlq-test", "corrected": True, "to": "fixed@example.com"}
    res = await client.patch(f"/api/v1/dlq/{dead_job_id}/payload", json={
        "payload": new_payload
    })
    assert res.status_code == 200
    assert res.json()["payload"] == new_payload


@pytest.mark.asyncio
async def test_dlq_edit_non_dead_job_fails(client, queue_id):
    """Editing payload of a non-DEAD job should return 400."""
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("nodead"),
        "payload": {"type": "test", "run": uuid.uuid4().hex},
    })
    assert res.status_code == 201, f"Expected 201, got {res.status_code}: {res.text}"
    job_id = res.json()["id"]

    res2 = await client.patch(f"/api/v1/dlq/{job_id}/payload", json={
        "payload": {"fixed": True}
    })
    assert res2.status_code == 400


# ─────────────────────────────────────────────────────────
# 7. AI Summary
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_ai_summary_timeout_pattern(client, dead_job_id):
    """AI summary should detect 'timeout' keyword → HIGH confidence."""
    res = await client.get(f"/api/v1/jobs/{dead_job_id}/ai-summary")
    assert res.status_code == 200
    data = res.json()
    assert data["confidence"] == "HIGH"
    assert "timeout" in data["summary"].lower() or "network" in data["summary"].lower()
    assert data["probable_cause"] != ""
    assert data["recommended_fix"] != ""


@pytest.mark.asyncio
async def test_ai_summary_unknown_error(client, queue_id):
    """Unknown error → MEDIUM confidence."""
    from database import AsyncSessionLocal
    from models import Job, JobStatus

    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("unknown-err"),
        "payload": {"type": "test", "run": uuid.uuid4().hex},
    })
    assert res.status_code == 201, f"Expected 201, got {res.status_code}: {res.text}"
    job_id = res.json()["id"]

    async with AsyncSessionLocal() as session:
        job = await session.get(Job, job_id)
        job.status = JobStatus.DEAD.value
        job.error_message = "zxqwerty completely unknown error xyz"
        await session.commit()

    res2 = await client.get(f"/api/v1/jobs/{job_id}/ai-summary")
    assert res2.status_code == 200
    assert res2.json()["confidence"] == "MEDIUM"


# ─────────────────────────────────────────────────────────
# 8. DAG Dependencies
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_dag_dispatch_with_dependency(client, queue_id):
    """Child job should include dependency edge in DAG response."""
    # Parent job
    parent_res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dag-parent"),
        "payload": {"type": "step-1"},
    })
    parent_id = parent_res.json()["id"]

    # Child job depending on parent
    child_res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("dag-child"),
        "payload": {"type": "step-2"},
        "dependencies": [parent_id],
    })
    child_id = child_res.json()["id"]

    # Get DAG for parent
    dag_res = await client.get(f"/api/v1/jobs/{parent_id}/dag")
    assert dag_res.status_code == 200
    dag = dag_res.json()

    node_ids = [n["id"] for n in dag["nodes"]]
    assert parent_id in node_ids
    assert child_id in node_ids

    edge_pairs = [(e["parent_id"], e["child_id"]) for e in dag["edges"]]
    assert (parent_id, child_id) in edge_pairs


@pytest.mark.asyncio
async def test_dag_returns_404_for_unknown_job(client):
    """DAG for unknown job should return 404."""
    res = await client.get(f"/api/v1/jobs/{uuid.uuid4()}/dag")
    assert res.status_code == 404


# ─────────────────────────────────────────────────────────
# 9. Queue Pause / Resume
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_queue_pause_resume(client, project_id):
    """Pausing and resuming a queue changes its status."""
    q_res = await client.post("/api/v1/queues", json={
        "project_id": project_id,
        "name": "pausable-queue",
        "priority": 5,
        "max_concurrency": 2,
    })
    qid = q_res.json()["id"]
    assert q_res.json()["status"] == "ACTIVE"

    pause_res = await client.patch(f"/api/v1/queues/{qid}/pause")
    assert pause_res.status_code == 200
    assert pause_res.json()["status"] == "PAUSED"

    resume_res = await client.patch(f"/api/v1/queues/{qid}/resume")
    assert resume_res.status_code == 200
    assert resume_res.json()["status"] == "ACTIVE"


# ─────────────────────────────────────────────────────────
# 10. Circuit Breaker State Machine (unit tests)
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_circuit_breaker_starts_closed():
    cb = CircuitBreaker("test-cb", failure_threshold=3, recovery_timeout=1.0)
    assert cb.state == CircuitState.CLOSED
    assert not cb.is_open


@pytest.mark.asyncio
async def test_circuit_breaker_opens_after_threshold():
    cb = CircuitBreaker("test-cb-2", failure_threshold=3, recovery_timeout=60.0)

    async def failing_func():
        raise ValueError("boom")

    for _ in range(3):
        try:
            await cb.call(failing_func)
        except ValueError:
            pass

    assert cb.state == CircuitState.OPEN
    assert cb.is_open


@pytest.mark.asyncio
async def test_circuit_breaker_rejects_when_open():
    cb = CircuitBreaker("test-cb-3", failure_threshold=1, recovery_timeout=60.0)

    async def failing_func():
        raise RuntimeError("fail")

    try:
        await cb.call(failing_func)
    except RuntimeError:
        pass

    with pytest.raises(CircuitOpenError):
        await cb.call(failing_func)


@pytest.mark.asyncio
async def test_circuit_breaker_half_open_recovery():
    cb = CircuitBreaker(
        "test-cb-4",
        failure_threshold=1,
        recovery_timeout=0.01,  # 10ms for test speed
        success_threshold=1,
    )

    async def failing_func():
        raise RuntimeError("fail")

    async def success_func():
        return "ok"

    # Trip the breaker
    try:
        await cb.call(failing_func)
    except RuntimeError:
        pass
    assert cb.state == CircuitState.OPEN

    # Wait for recovery timeout
    await asyncio.sleep(0.05)

    # Next call goes through HALF_OPEN
    result = await cb.call(success_func)
    assert result == "ok"
    assert cb.state == CircuitState.CLOSED


@pytest.mark.asyncio
async def test_circuit_breaker_status_dict():
    cb = CircuitBreaker("test-cb-status", failure_threshold=5)
    status = cb.status()
    assert status["name"] == "test-cb-status"
    assert status["state"] == "CLOSED"
    assert status["failure_count"] == 0


# ─────────────────────────────────────────────────────────
# 11. Backoff Strategy Calculations (unit tests)
# ─────────────────────────────────────────────────────────

def test_exponential_backoff_increases():
    delays = [_backoff_seconds("EXPONENTIAL", i) for i in range(1, 6)]
    for i in range(len(delays) - 1):
        assert delays[i] < delays[i + 1], \
            f"Expected increasing delays: {delays}"


def test_exponential_backoff_capped_at_300():
    delay = _backoff_seconds("EXPONENTIAL", 100)  # Very high retry
    assert delay <= 300.0


def test_linear_backoff_increases():
    delays = [_backoff_seconds("LINEAR", i) for i in range(1, 5)]
    for i in range(len(delays) - 1):
        assert delays[i] < delays[i + 1]


def test_linear_backoff_capped_at_120():
    delay = _backoff_seconds("LINEAR", 100)
    assert delay <= 120.0


def test_fixed_backoff_constant():
    delays = [_backoff_seconds("FIXED", i) for i in range(1, 6)]
    assert all(d == 10.0 for d in delays), \
        f"FIXED backoff should always be 10s, got: {delays}"


# ─────────────────────────────────────────────────────────
# 12. Edge Cases
# ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_dispatch_to_nonexistent_queue(client):
    """Dispatching to a non-existent queue returns 404."""
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": str(uuid.uuid4()),
        "idempotency_key": unique_key("noqueue"),
        "payload": {},
    })
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_get_nonexistent_job(client):
    """Getting a non-existent job returns 404."""
    res = await client.get(f"/api/v1/jobs/{uuid.uuid4()}")
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_replay_non_dead_job(client, queue_id):
    """Replaying a non-DEAD job returns 400."""
    res = await client.post("/api/v1/jobs/dispatch", json={
        "queue_id": queue_id,
        "idempotency_key": unique_key("nodead2"),
        "payload": {"type": "test", "run": uuid.uuid4().hex},
    })
    assert res.status_code == 201, f"Expected 201, got {res.status_code}: {res.text}"
    job_id = res.json()["id"]

    replay_res = await client.post(f"/api/v1/dlq/{job_id}/replay")
    assert replay_res.status_code == 400


@pytest.mark.asyncio
async def test_create_project_with_invalid_org(client):
    """Creating project with non-existent org returns 404."""
    res = await client.post("/api/v1/projects", json={
        "organization_id": str(uuid.uuid4()),
        "name": "Orphan Project",
    })
    assert res.status_code == 404
