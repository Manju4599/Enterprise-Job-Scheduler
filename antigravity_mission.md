# MISSION SPECIFICATION: DISTRIBUTED JOB SCHEDULER SYSTEM
# EXECUTION MODE: TURBO (FULL TERMINAL & FILE AUTO-EXECUTE)

You are tasked with building a fully complete, production-grade Distributed Job Scheduler. You have full permission to create directories, create files, run python setup engines, initialize repositories, and start services locally inside this workspace. 

Do not generate code blocks as conversational text. Write files directly to disk, execute verification checks, and self-correct errors immediately.

---

## 1. TECHNICAL STACK & DIRECTORY LAYOUT
Initialize a project structure with the following setup:
scheduler_project/
├── backend/
│   ├── database.py
│   ├── models.py
│   ├── schemas.py
│   ├── main.py
│   └── worker.py
└── frontend/
├── package.json
├── tailwind.config.js
└── app/
├── layout.tsx
└── page.tsx
## 2. PHASED BUILD INSTRUCTIONS

### PHASE 1: DATABASE ENGINE & CORE STRATIFIED MODEL (`backend/`)
1. Create `database.py` with asynchronous engine mapping (`AsyncSessionLocal`) leveraging `SQLAlchemy` and `asyncpg`. Enable a connection pool size of 30.
2. Create `models.py` defining 3NF normalized relationships:
   * `organizations`: ID (UUID), name.
   * `projects`: ID (UUID), organization_id (FK), name.
   * `queues`: ID (UUID), project_id (FK), name, priority (INT), max_concurrency (INT), status (ENUM: ACTIVE, PAUSED), shard_id (VARCHAR for sharding expansion).
   * `jobs`: ID (UUID), queue_id (FK), idempotency_key (VARCHAR, UNIQUE), payload (JSONB), status (ENUM: QUEUED, SCHEDULED, CLAIMED, RUNNING, COMPLETED, FAILED, DEAD), retry_count (INT), max_retries (INT), backoff_strategy (ENUM: EXPONENTIAL, LINEAR, FIXED), run_at (TIMESTAMPTZ).
   * `job_executions`: ID (UUID), job_id (FK), worker_id (VARCHAR), attempt (INT), started_at, finished_at, error_message (TEXT).

### PHASE 2: HIGH-VELOCITY API GATEWAY (`backend/main.py`)
Implement a FastAPI gateway supporting:
* `POST /api/v1/queues`: Instantiates queues with specific priorities.
* `POST /api/v1/jobs/dispatch`: Implements job routing. Requires an `idempotency_key`. Check for key collision prior to execution. Send a PostgreSQL `NOTIFY job_engine_channel, 'job_id'` signal immediately upon successful commit to wake up workers without delay.
* `GET /api/v1/metrics/telemetry`: Aggregates real-time state vectors from the database (Active counts per status, queue depth, P95 metrics simulation).

### PHASE 3 & 4: ASYNCHRONOUS WORKER WITH LISTEN/NOTIFY & LIFECYCLE MANAGEMENT (`backend/worker.py`)
Create a stateless python execution script running an infinite async event loop.
1. Establish a persistent async connection listening to `LISTEN job_engine_channel`.
2. When a notification lands, or when the adaptive polling timeout trips, run an atomic extraction block:
   ```sql
   UPDATE jobs SET status = 'CLAIMED', updated_at = NOW() WHERE id = (
       SELECT j.id FROM jobs j JOIN queues q ON j.queue_id = q.id 
       WHERE j.status IN ('QUEUED', 'SCHEDULED') AND j.run_at <= NOW() AND q.status = 'ACTIVE'
       ORDER BY q.priority DESC, j.run_at ASC FOR UPDATE SKIP LOCKED LIMIT 1
   ) RETURNING *;
   Process the payload safely. If processing fails, apply the calculated backoff strategy delay (exponentially multiplying the sleep interval), advance the retry_count, and return the row to SCHEDULED. If retries are fully exhausted, transition the record directly to DEAD (DLQ offload).

PHASE 5: HIGH-DENSITY TERMINAL TELEMETRY DASHBOARD (frontend/)
Scaffold a complete Next.js dashboard engine inside the workspace.

Enforce a high-density, terminal-like dark theme theme using Tailwind CSS (bg-[#0B0F19], font-mono text layout, borders #161B22).

Build a view displaying:

System Global Status Banner (Operational Metrics, Throughput, active worker threads).

Queue Performance Matrix: Live grid showcasing active vs paused channels, message processing rates, and partition counts.

Execution Lifecycle Streaming Monitor: A live-updating text-based table printing timestamped transitions (QUEUED -> CLAIMED -> RUNNING -> COMPLETED/DLQ).

3. WORKSPACE BOOTSTRAP COMMANDS
Run the following steps sequentially in your integrated workspace terminal terminal to verify execution:

Initialize python virtual environment, activate it, and run setup:
pip install fastapi uvicorn sqlalchemy asyncpg pydantic modern-biscuit psutil

Spin up the background services:
uvicorn main:app --host 0.0.0.0 --port 8000 --reload &
python worker.py &

Install frontend tooling dependencies and launch production dev environment:
npm install tailwindcss lucide-react recharts && npm run dev

Execute the complete plan across all folders right now. Output your step-by-step progress list via Artifacts as you modify the workspace files.