# Enterprise Distributed Job Scheduler — Full Documentation

---

## Table of Contents
1. [Source Code & Setup Instructions](#1-source-code--setup-instructions)
2. [Architecture Diagram](#2-architecture-diagram)
3. [ER Diagram](#3-er-diagram)
4. [API Documentation](#4-api-documentation)
5. [Design Decisions & Trade-offs](#5-design-decisions--trade-offs)
6. [Automated Tests](#6-automated-tests)

---

## 1. Source Code & Setup Instructions

### Project Structure

```
scheduler_project/
├── backend/
│   ├── database.py        ← Async DB engine (SQLite dev / PostgreSQL prod)
│   ├── models.py          ← ORM models (6 tables, 3NF normalized)
│   ├── schemas.py         ← Pydantic v2 request/response models
│   ├── circuit_breaker.py ← Circuit breaker pattern implementation
│   ├── main.py            ← FastAPI gateway (17 REST endpoints)
│   ├── worker.py          ← Async worker engine (LISTEN/NOTIFY)
│   └── requirements.txt   ← Python dependencies
├── frontend/
│   ├── app/
│   │   ├── page.tsx       ← Main dashboard (3 live panels)
│   │   ├── dlq/page.tsx   ← Dead Letter Queue console
│   │   └── dag/page.tsx   ← DAG workflow visualizer
│   ├── components/
│   │   ├── StatusBanner.tsx
│   │   ├── QueueMatrix.tsx
│   │   └── LifecycleStream.tsx
│   ├── tailwind.config.js
│   └── package.json
├── docker-compose.yml     ← PostgreSQL 16 (production)
├── .env.example
└── README.md
```

### Prerequisites

| Tool | Version | Purpose |
|---|---|---|
| Python | ≥ 3.11 | Backend runtime |
| Node.js | ≥ 18 | Frontend runtime |
| Docker (optional) | any | PostgreSQL for production |

### Setup — Development (SQLite, zero config)

```powershell
# 1. Clone / open project
cd "scheduler_project"

# 2. Backend setup
cd backend
python -m venv .venv
.venv\Scripts\activate          # Windows
# source .venv/bin/activate     # Mac/Linux
pip install -r requirements.txt

# 3. Configure environment (SQLite by default)
copy ..\..\.env.example .env

# 4. Start API server (Terminal 1)
uvicorn main:app --host 0.0.0.0 --port 8000 --reload

# 5. Start worker (Terminal 2)
python worker.py

# 6. Start dashboard (Terminal 3)
cd ..\frontend
npm install
npm run dev
```

### Setup — Production (PostgreSQL)

```powershell
# Start PostgreSQL via Docker
cd scheduler_project
docker-compose up -d

# Update .env
# DATABASE_URL=postgresql+asyncpg://scheduler:scheduler_pass@localhost:5432/scheduler_db

# Then run backend and worker as above
```

### Access Points

| Service | URL |
|---|---|
| Dashboard | http://localhost:3000 |
| API Gateway | http://localhost:8000 |
| Interactive API Docs (Swagger) | http://localhost:8000/docs |
| ReDoc API Docs | http://localhost:8000/redoc |

---

## 2. Architecture Diagram

```mermaid
graph TB
    subgraph Client["Client Applications"]
        APP["Your App / Service"]
        DASH["Next.js Dashboard\nport 3000"]
    end

    subgraph API["FastAPI Gateway · port 8000"]
        direction TB
        MW["TraceID OTEL Middleware"]
        EP1["POST /api/v1/queues"]
        EP2["POST /api/v1/jobs/dispatch\nIdempotency + Payload Hash Dedup"]
        EP3["GET /api/v1/metrics/telemetry"]
        EP4["GET/POST /api/v1/dlq\nInspect · Edit · Replay"]
        EP5["GET /api/v1/jobs/{id}/ai-summary"]
        EP6["GET /api/v1/jobs/{id}/dag"]
    end

    subgraph DB["PostgreSQL / SQLite"]
        T1["organizations"]
        T2["projects"]
        T3["queues\n(priority · shard_id)"]
        T4["jobs\n(idempotency_key · payload_hash\n· status · run_at · trace_id)"]
        T5["job_executions\n(per-attempt audit log)"]
        T6["job_dependencies\n(DAG edges)"]
        T1 --> T2 --> T3 --> T4 --> T5
        T4 --> T6
    end

    subgraph Worker["Async Worker Engine"]
        LISTEN["asyncpg LISTEN\njob_engine_channel"]
        POLL["Adaptive Polling\n100ms → 30s"]
        CLAIM["FOR UPDATE SKIP LOCKED\nAtomic Job Claim"]
        CB["Circuit Breaker\nCLOSED / OPEN / HALF_OPEN"]
        BH["Bulkhead Semaphores\nper-queue max_concurrency"]
        EXEC["_execute_payload()\nBusiness Logic Handler"]
        RETRY["Backoff Strategies\nEXP / LINEAR / FIXED"]
        DLQ["DLQ → status = DEAD"]
        DAG["DAG Gate\nParent completion check"]
        HB["psutil Heartbeat\n→ /internal/worker-heartbeat"]
    end

    APP -->|"REST POST /jobs/dispatch"| API
    DASH -->|"REST poll 2s"| API
    API --> DB
    DB -->|"NOTIFY job_engine_channel"| LISTEN
    LISTEN --> CLAIM
    POLL --> CLAIM
    CLAIM --> DAG
    DAG --> BH
    BH --> CB
    CB --> EXEC
    EXEC -->|"success"| DB
    EXEC -->|"failure"| RETRY
    RETRY -->|"retries exhausted"| DLQ
    Worker --> HB
    HB --> API

    style Client fill:#0D1117,stroke:#21262D,color:#C9D1D9
    style API fill:#0D1117,stroke:#21262D,color:#C9D1D9
    style DB fill:#0D1117,stroke:#21262D,color:#C9D1D9
    style Worker fill:#0D1117,stroke:#21262D,color:#C9D1D9
```

### Data Flow Summary

```
1. Client dispatches job → API checks idempotency_key + payload_hash
2. Job inserted → PostgreSQL NOTIFY wakes worker instantly
3. Worker claims job atomically (FOR UPDATE SKIP LOCKED)
4. DAG gate checks if all parent jobs COMPLETED
5. Bulkhead semaphore limits concurrency per queue
6. Circuit breaker protects downstream services
7. On success → COMPLETED, unblocks DAG children
8. On failure → backoff delay → SCHEDULED → retry
9. On exhausted retries → DEAD (DLQ)
10. Dashboard polls telemetry every 2s for live updates
```

---

## 3. ER Diagram


```mermaid
erDiagram
    organizations {
        VARCHAR(36) id PK
        VARCHAR(255) name
        DATETIME created_at
    }

    projects {
        VARCHAR(36) id PK
        VARCHAR(36) organization_id FK
        VARCHAR(255) name
        DATETIME created_at
    }

    queues {
        VARCHAR(36) id PK
        VARCHAR(36) project_id FK
        VARCHAR(255) name
        INT priority
        INT max_concurrency
        VARCHAR(20) status "ACTIVE | PAUSED"
        VARCHAR(100) shard_id "nullable — sharding"
        DATETIME created_at
        DATETIME updated_at
    }

    jobs {
        VARCHAR(36) id PK
        VARCHAR(36) queue_id FK
        VARCHAR(255) idempotency_key "UNIQUE"
        JSON payload
        VARCHAR(64) payload_hash "deduplication"
        VARCHAR(20) status "QUEUED|SCHEDULED|CLAIMED|RUNNING|COMPLETED|FAILED|DEAD"
        INT retry_count
        INT max_retries
        VARCHAR(20) backoff_strategy "EXPONENTIAL|LINEAR|FIXED"
        DATETIME run_at "EDF scheduling"
        VARCHAR(64) trace_id "OTEL correlation"
        TEXT error_message
        DATETIME created_at
        DATETIME updated_at
    }

    job_executions {
        VARCHAR(36) id PK
        VARCHAR(36) job_id FK
        VARCHAR(255) worker_id
        INT attempt
        DATETIME started_at
        DATETIME finished_at "nullable"
        TEXT error_message "nullable"
    }

    job_dependencies {
        VARCHAR(36) parent_job_id PK,FK
        VARCHAR(36) child_job_id PK,FK
    }

    organizations ||--o{ projects : "has"
    projects ||--o{ queues : "owns"
    queues ||--o{ jobs : "contains"
    jobs ||--o{ job_executions : "has attempts"
    jobs ||--o{ job_dependencies : "is parent of"
    jobs ||--o{ job_dependencies : "is child of"
```

### Key Constraints

| Constraint | Column | Purpose |
|---|---|---|
| UNIQUE | `jobs.idempotency_key` | Prevents double-dispatch |
| INDEX | `jobs.status` | Fast queue polling queries |
| INDEX | `jobs.run_at` | EDF scheduled job lookup |
| INDEX | `jobs.payload_hash` | Duplicate payload detection |
| COMPOSITE PK | `job_dependencies(parent, child)` | Enforces unique DAG edges |

---

## 4. API Documentation

**Base URL:** `http://localhost:8000`  
**Content-Type:** `application/json`  
**Auth:** None (add your own middleware in `main.py`)

---

### Organizations

#### `POST /api/v1/organizations`
Create a top-level tenant organization.

**Request:**
```json
{ "name": "Acme Corp" }
```
**Response `201`:**
```json
{
  "id": "b9323407-...",
  "name": "Acme Corp",
  "created_at": "2026-07-04T06:20:00Z"
}
```

---

### Projects

#### `POST /api/v1/projects`
Create a project under an organization.

**Request:**
```json
{
  "organization_id": "b9323407-...",
  "name": "Payments Platform"
}
```

---

### Queues

#### `POST /api/v1/queues` ⭐
Create a queue with priority and concurrency settings.

**Request:**
```json
{
  "project_id": "a651aaaa-...",
  "name": "email-notifications",
  "priority": 50,
  "max_concurrency": 10,
  "shard_id": "shard-us-east-1"
}
```
**Response `201`:**
```json
{
  "id": "ea527f09-...",
  "name": "email-notifications",
  "priority": 50,
  "max_concurrency": 10,
  "status": "ACTIVE",
  "shard_id": "shard-us-east-1"
}
```

#### `PATCH /api/v1/queues/{id}/pause` — Pause a queue
#### `PATCH /api/v1/queues/{id}/resume` — Resume a paused queue

---

### Jobs

#### `POST /api/v1/jobs/dispatch` ⭐
Dispatch a job. Fully idempotent — re-submitting the same `idempotency_key` returns the original job.

**Request:**
```json
{
  "queue_id": "ea527f09-...",
  "idempotency_key": "send-welcome-email-user-42",
  "payload": {
    "type": "send_email",
    "to": "user@example.com",
    "subject": "Welcome!"
  },
  "max_retries": 3,
  "backoff_strategy": "EXPONENTIAL",
  "run_at": null,
  "dependencies": []
}
```

**Response `201`:**
```json
{
  "id": "c19e8ee2-...",
  "status": "QUEUED",
  "idempotency_key": "send-welcome-email-user-42",
  "retry_count": 0,
  "max_retries": 3,
  "backoff_strategy": "EXPONENTIAL",
  "run_at": "2026-07-04T06:20:01Z",
  "trace_id": "cb0d7a7c-..."
}
```

**Error `409` — Duplicate payload:**
```json
{
  "error": "DUPLICATE_PAYLOAD",
  "message": "An identical active payload already exists in this queue.",
  "existing_job_id": "c19e8ee2-..."
}
```

**Scheduling a future job:**
```json
{
  "run_at": "2026-07-05T09:00:00Z"
}
```
→ Status will be `SCHEDULED` instead of `QUEUED`.

**DAG dependency:**
```json
{
  "dependencies": ["parent-job-id-here"]
}
```
→ This job will only run after the parent job is `COMPLETED`.

---

#### `GET /api/v1/jobs?status=QUEUED&queue_id=...&limit=50`
List jobs with optional filters.

#### `GET /api/v1/jobs/{id}`
Get a single job by ID.

#### `GET /api/v1/jobs/{id}/executions`
Get all execution attempts for a job (per-attempt audit log).

---

### Metrics & Telemetry

#### `GET /api/v1/metrics/telemetry` ⭐
Returns real-time system state.

**Response:**
```json
{
  "status_counts": [
    { "status": "QUEUED", "count": 42 },
    { "status": "RUNNING", "count": 8 },
    { "status": "COMPLETED", "count": 1205 }
  ],
  "queue_depths": [
    {
      "queue_id": "ea527f09-...",
      "queue_name": "email-notifications",
      "depth": 42,
      "priority": 50,
      "status": "ACTIVE",
      "shard_id": "shard-us-east-1"
    }
  ],
  "total_jobs": 1337,
  "throughput_last_minute": 24,
  "p95_execution_ms": 847.3,
  "active_workers": 3,
  "cpu_percent": 22.4,
  "memory_percent": 58.1
}
```

---

### Dead Letter Queue (DLQ)

#### `GET /api/v1/dlq`
List all dead-lettered jobs.

#### `POST /api/v1/dlq/{id}/replay`
Clone a DEAD job back to QUEUED for re-execution.

#### `PATCH /api/v1/dlq/{id}/payload`
Edit a corrupted payload before replaying.

**Request:**
```json
{ "payload": { "type": "send_email", "to": "corrected@example.com" } }
```

---

### AI Failure Analysis

#### `GET /api/v1/jobs/{id}/ai-summary`
Returns root-cause analysis for a failed job.

**Response:**
```json
{
  "job_id": "c19e8ee2-...",
  "status": "DEAD",
  "error_message": "timeout: downstream service did not respond",
  "summary": "Network connectivity failure caused job to time out.",
  "probable_cause": "Downstream service was unreachable or response exceeded timeout threshold.",
  "recommended_fix": "Increase connection timeout and add circuit breaker protection.",
  "confidence": "HIGH"
}
```

---

### DAG Workflow

#### `GET /api/v1/jobs/{id}/dag`
Returns the full dependency graph for a job.

**Response:**
```json
{
  "job_id": "parent-job-id",
  "nodes": [
    { "id": "parent-id", "status": "COMPLETED", "idempotency_key": "step-1" },
    { "id": "child-id",  "status": "QUEUED",    "idempotency_key": "step-2" }
  ],
  "edges": [
    { "parent_id": "parent-id", "child_id": "child-id" }
  ]
}
```

---

### Job Status Lifecycle

```
QUEUED → CLAIMED → RUNNING → COMPLETED
                           ↘ FAILED → SCHEDULED (backoff) → retry loop
                                    → DEAD (retries exhausted = DLQ)

SCHEDULED → CLAIMED (when run_at <= NOW and parents COMPLETED)
```

---

## 5. Design Decisions & Trade-offs

### Decision 1: PostgreSQL Row-Level Locking vs Message Brokers (Kafka/RabbitMQ)

**Choice:** `FOR UPDATE SKIP LOCKED` directly on PostgreSQL

| | PostgreSQL SKIP LOCKED | Kafka / RabbitMQ |
|---|---|---|
| **Consistency** | ✅ ACID transactions, no duplicate processing | ⚠️ At-least-once, requires consumer dedup |
| **Complexity** | ✅ Single database, no extra infra | ❌ Separate broker cluster to operate |
| **Throughput** | ⚠️ ~10k jobs/sec per node | ✅ Millions/sec |
| **Exactly-once** | ✅ Via `idempotency_key` UNIQUE constraint | ❌ Extremely hard to guarantee |
| **Audit trail** | ✅ Native SQL queries on `job_executions` | ❌ Requires separate sink |

**Decision rationale:** For enterprise transactional workloads where correctness matters more than raw throughput, the database-centric approach eliminates an entire class of distributed systems complexity (broker partitions, consumer group rebalancing, offset management).

---

### Decision 2: Event-Driven Wake-Up + Adaptive Polling (Hybrid)

**Choice:** PostgreSQL `LISTEN/NOTIFY` as primary, adaptive polling (100ms–30s) as fallback

**Problem solved:** Pure polling wastes CPU during idle periods. Pure NOTIFY has a connection limit problem (each worker needs a persistent connection).

**Trade-off:** On SQLite (dev mode), NOTIFY is unavailable. The adaptive polling fallback handles this transparently. On PostgreSQL, NOTIFY provides sub-millisecond wake-up latency.

**Connection limit mitigation:** NOTIFY is used only as a control signal (wake up, don't carry data). Workers then query the database independently, so a single NOTIFY can wake multiple workers without data duplication risk.

---

### Decision 3: Per-Queue Bulkhead Semaphores (Isolation)

**Choice:** `asyncio.Semaphore(max_concurrency)` per queue instead of a global thread pool

**Problem solved:** Without isolation, a flood of email jobs could starve payment jobs of worker threads.

**Trade-off:** Memory overhead proportional to number of queues (negligible in practice). The benefit is that `payment-queue` with `max_concurrency=2` can never be starved by `email-queue` with `max_concurrency=50` — they are completely isolated.

---

### Decision 4: Circuit Breaker per Queue (not per endpoint)

**Choice:** One `CircuitBreaker` instance per queue

**Rationale:** Different queues call different downstream services. An email service outage should not trip the circuit for payment processing. Queue-scoped circuit breakers provide the finest granularity without over-engineering.

**States:**
- `CLOSED` (normal) → `OPEN` after 5 consecutive failures
- `OPEN` → rejects immediately for 30 seconds
- `HALF_OPEN` → allows 1 probe request → success closes it, failure reopens

---

### Decision 5: Payload Hash Deduplication vs Idempotency Key Only

**Choice:** Both — `idempotency_key` (client-provided) + `payload_hash` (server-computed SHA-256)

**Why two mechanisms?**

- `idempotency_key` catches the case where a client retries the same logical operation
- `payload_hash` catches the case where a client uses a *different* key but sends identical work (e.g. a retry loop generating new UUIDs)

**Trade-off:** Hash collision probability with SHA-256 is astronomically low (2^-256). The extra hash computation (~microseconds) is negligible.

---

### Decision 6: SQLite for Dev / PostgreSQL for Prod (Same Codebase)

**Choice:** `DATABASE_URL` env variable switches dialect; SQLAlchemy abstracts differences

**Trade-offs:**

| | SQLite (dev) | PostgreSQL (prod) |
|---|---|---|
| Setup | ✅ Zero config, file-based | ❌ Docker or managed service |
| NOTIFY support | ❌ Falls back to polling | ✅ Full LISTEN/NOTIFY |
| FOR UPDATE SKIP LOCKED | ⚠️ Approximated | ✅ Native |
| Connection pool | ❌ Single-file lock | ✅ pool_size=30 |
| JSON queries | ✅ Basic | ✅ JSONB with GIN index |

**Rationale:** Developers can run the entire system locally in seconds without Docker, while production uses the full PostgreSQL feature set.

---

### Decision 7: DAG via Junction Table vs Graph Database

**Choice:** `job_dependencies` junction table (SQL)

**Rationale:** Job dependency graphs in practice have low depth (rarely > 5 levels) and low fan-out (< 20 dependencies per job). A graph database (Neo4j) would add significant operational complexity for minimal benefit. SQL recursive CTEs or simple JOIN traversal handles the use case efficiently.

---

## 6. Automated Tests

> Tests are in `scheduler_project/backend/tests/test_scheduler.py`
> Run with: `pytest tests/ -v`

See the generated test file at:
[test_scheduler.py](file:///c:/Users/Manjunath/projects/Ai%20assisted%20Job%20scheduler/scheduler_project/backend/tests/test_scheduler.py)

### Test Coverage

| Test | What it verifies |
|---|---|
| `test_health_check` | API server starts and responds |
| `test_create_organization` | Org creation returns 201 + valid UUID |
| `test_create_queue` | Queue creation with priority and shard_id |
| `test_dispatch_job` | Job dispatched, status = QUEUED |
| `test_idempotency` | Same key → same job ID returned |
| `test_payload_deduplication` | Same payload → 409 Conflict |
| `test_telemetry` | Status counts reflect real database state |
| `test_dlq_replay` | DEAD job cloned back to QUEUED |
| `test_dlq_payload_edit` | Payload updated on DEAD job |
| `test_circuit_breaker_state_machine` | CLOSED→OPEN→HALF_OPEN transitions |
| `test_backoff_exponential` | Exponential delay increases correctly |
| `test_backoff_linear` | Linear delay increases correctly |
| `test_dag_dispatch_with_dependency` | Child job blocked until parent completes |
| `test_scheduled_job` | Future `run_at` → status = SCHEDULED |
| `test_queue_pause_resume` | Paused queue stops job pickup |
| `test_ai_summary_timeout_pattern` | AI summary matches "timeout" error |
| `test_ai_summary_unknown_error` | Unknown error → MEDIUM confidence |
