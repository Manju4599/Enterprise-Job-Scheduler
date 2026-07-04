# Enterprise Distributed Job Scheduler

> Production-grade, multi-tenant background job execution platform.
> **FastAPI** + **PostgreSQL** + **Next.js** · LISTEN/NOTIFY · Circuit Breaker · DAG Engine

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                     Next.js Dashboard                   │
│   Status Banner │ Queue Matrix │ Lifecycle Stream       │
│          DLQ Console │ DAG Visualizer                   │
└───────────────────────┬─────────────────────────────────┘
                        │ REST (2s polling)
┌───────────────────────▼─────────────────────────────────┐
│                FastAPI Gateway (port 8000)               │
│  POST /jobs/dispatch  →  idempotency + dedup + NOTIFY   │
│  GET  /metrics/telemetry  →  live counts, P95, CPU/MEM  │
│  GET/POST /dlq  →  inspect, edit payload, replay        │
│  GET /jobs/{id}/ai-summary  →  AI root-cause analysis   │
│  GET /jobs/{id}/dag  →  workflow dependency graph       │
└───────────────────────┬─────────────────────────────────┘
                        │
          ┌─────────────┴────────────────┐
          │        PostgreSQL / SQLite    │
          │  organizations → projects    │
          │  → queues → jobs →           │
          │    job_executions            │
          │    job_dependencies (DAG)    │
          └─────────────┬────────────────┘
                        │ LISTEN/NOTIFY
┌───────────────────────▼─────────────────────────────────┐
│              Async Worker Engine (worker.py)             │
│  LISTEN job_engine_channel  ←  event-driven wake-up     │
│  FOR UPDATE SKIP LOCKED  ←  atomic, race-free claim     │
│  Bulkhead Semaphores  ←  per-queue concurrency          │
│  Circuit Breaker  ←  downstream failure protection      │
│  Adaptive Polling  ←  100ms → 30s dynamic backoff       │
│  EXPONENTIAL / LINEAR / FIXED retry backoff             │
│  DAG enforcement  ←  parent completion check            │
│  DLQ  ←  DEAD status on exhausted retries               │
└─────────────────────────────────────────────────────────┘
```

---

## Quick Start (SQLite Dev Mode — No Docker Required)

### 1. Backend Setup

```powershell
cd scheduler_project\backend

# Create and activate virtual environment
python -m venv .venv
.venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Copy environment config
copy ..\..\.env.example .env

# Start the API server
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

In a second terminal:
```powershell
cd scheduler_project\backend
.venv\Scripts\activate
python worker.py
```

### 2. Frontend Setup

```powershell
cd scheduler_project\frontend

# Install dependencies
npm install

# Start development server
npm run dev
```

Open **http://localhost:3000** — the dashboard is live!

---

## Production Setup (PostgreSQL via Docker)

```powershell
# Start PostgreSQL
cd scheduler_project
docker-compose up -d

# Update .env
# DATABASE_URL=postgresql+asyncpg://scheduler:scheduler_pass@localhost:5432/scheduler_db
```

---

## API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/v1/organizations` | Create organization |
| POST | `/api/v1/projects` | Create project |
| **POST** | **`/api/v1/queues`** | **Create queue with priority + shard** |
| GET | `/api/v1/queues` | List all queues |
| PATCH | `/api/v1/queues/{id}/pause` | Pause queue |
| PATCH | `/api/v1/queues/{id}/resume` | Resume queue |
| **POST** | **`/api/v1/jobs/dispatch`** | **Dispatch job (idempotent + dedup)** |
| GET | `/api/v1/jobs` | List jobs (filter by status/queue) |
| GET | `/api/v1/jobs/{id}` | Get job details |
| GET | `/api/v1/jobs/{id}/executions` | Per-attempt execution log |
| **GET** | **`/api/v1/metrics/telemetry`** | **Live telemetry (status, depth, P95)** |
| GET | `/api/v1/dlq` | List dead-letter queue |
| POST | `/api/v1/dlq/{id}/replay` | Replay dead job |
| PATCH | `/api/v1/dlq/{id}/payload` | Edit corrupted payload |
| **GET** | **`/api/v1/jobs/{id}/ai-summary`** | **AI root-cause analysis** |
| GET | `/api/v1/jobs/{id}/dag` | DAG dependency graph |

Interactive docs: **http://localhost:8000/docs**

---

## Architecture Document Cross-Reference

| Architecture Requirement | Implementation |
|---|---|
| Event-Driven LISTEN/NOTIFY | `worker.py` — asyncpg listener + fallback polling |
| Queue Sharding Pattern | `Queue.shard_id` + shard-aware query |
| Adaptive Polling (100ms→30s) | `_worker_loop()` dynamic interval |
| Dynamic Worker Auto-Scaling | `asyncio.create_task()` + psutil heartbeat |
| Scheduling Fairness (WFQ/EDF) | `ORDER BY priority DESC, run_at ASC` |
| Circuit Breaker Pattern | `circuit_breaker.py` — CLOSED/OPEN/HALF_OPEN |
| Bulkhead Isolation Pools | Per-queue `asyncio.Semaphore(max_concurrency)` |
| OpenTelemetry Tracing | `TraceIDMiddleware` — trace_id on every request |
| Upstream Deduplication | `payload_hash` SHA-256 check before insert |
| DAG/Workflow Engine | `job_dependencies` table + parent completion gate |
| AI Failure Summaries | Pattern-matching analyzer at `/ai-summary` |
| Enhanced DLQ Operations | List/edit payload/replay endpoints + UI |
| MVCC Bloat mitigation | autovacuum + partitioning hints in docker-compose |
| Advisory Lock Safety | `FOR UPDATE SKIP LOCKED` — no advisory locks |

---

## Dashboard Features

- **System Global Status Banner** — 8 live metric cards (total jobs, active, throughput, P95, workers, CPU, memory)
- **Queue Performance Matrix** — per-queue: priority bar, depth, shard ID, concurrency slot visualization
- **Execution Lifecycle Stream** — auto-scrolling timestamped transitions with status symbols
- **Quick Dispatch Widget** — dispatch test jobs directly from the dashboard
- **DLQ Console** — inspect failures, AI root-cause panel, payload editor, one-click replay
- **DAG Visualizer** — SVG dependency graph with topological layout and status coloring
