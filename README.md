# AsyncZ

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-ARQ%20Queue-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-2.0%20async-D71F00?style=for-the-badge&logo=sqlalchemy&logoColor=white)
![k6](https://img.shields.io/badge/k6-Load%20Testing-7D64FF?style=for-the-badge&logo=k6&logoColor=white)

AsyncZ is a durable, horizontally scalable background job queue built with FastAPI, Redis (ARQ), and PostgreSQL. Clients submit jobs over HTTP, get a `202 Accepted` back right away, and poll for the result.

---

## Why I Built This

When an endpoint needs to do slow work — sending emails, generating PDFs, calling an LLM — running it inline blocks the request. Moving it to an in-process queue like `asyncio.Queue` fixes the latency, but if the server restarts, every pending job is gone.

The goal here was simple: a job accepted at time $T$ should still finish even if every process crashes between $T$ and $T + 1\text{m}$. That means:
1. Persisting job state to PostgreSQL *before* touching the queue.
2. Keeping the queue in Redis outside the API process.
3. Tracking worker health with heartbeats and a zombie-recovery cron so crashed workers don't leave jobs stuck in `processing`.

---

## How It Works

<img width="1504" height="730" alt="AsyncZ Architecture" src="https://github.com/user-attachments/assets/36231d82-3bfb-41e6-88fd-487a0bbfba8f" />

```text
Client
  │
  ▼
┌────────────────────────────────────┐
│  FastAPI (uvicorn, 4 workers)      │
│  POST /jobs                        │
│  1. INSERT job → PostgreSQL        │  ← durable write first
│  2. enqueue_job() → Redis (ARQ)    │  ← ARQ sorted-set queue
│  3. Return 202 + job_id            │
└───────────────┬────────────────────┘
                │
         Redis (ARQ queue)
                │
  ┌─────────────┼─────────────┐
  ▼             ▼             ▼
Worker-1     Worker-2   ... Worker-N    (scale with --scale worker=N)
  │
  ├─ status = processing + heartbeat every 10s
  ├─ execute payload (_execute_payload)
  ├─ SUCCESS → status = completed
  └─ FAILURE → retry with exponential backoff (1s, 2s, 4s … 30s max)
               → exhausted → status = dead, push to DLQ in Redis

  Cron (every 60s, runs on each worker):
  └─ Find jobs WHERE status=processing AND heartbeat_at < now()-60s
     └─ Re-enqueue (zombie recovery)
```

### Design Choices

- **PostgreSQL as the source of truth.** The job row is written to Postgres before it's pushed to Redis. If the API crashes between those two steps, the job is still in the DB as `queued` and can be re-enqueued.
- **Redis + ARQ instead of RabbitMQ/SQS.** Redis was already needed for worker coordination, so using ARQ's sorted-set queue avoids running a second broker. `enqueue_job` also gives scheduling, deduplication, and a unified retry interface (`ctx["redis"].enqueue_job(...)`).
- **Heartbeats over fixed timeouts.** ARQ's built-in `job_timeout` kills a job after $N$ seconds even if it's still making progress. Instead, workers send a heartbeat every 10s; a 60s silence window triggers zombie recovery.
- **DB-level idempotency.** A `UNIQUE` constraint on `idempotency_key` in PostgreSQL handles concurrent duplicate submissions atomically — catching `IntegrityError` and returning `409`.
- **Separate `JobExecutionLog` table.** Every attempt (initial run + retries) gets its own row with `started_at`, `finished_at`, `error_message`, and `worker_id` for easier debugging.

---

## Quick Start

All local credentials are already configured in `docker-compose.yml` (copy `.env.example` to `.env` if you want to override them).

```bash
git clone <your-repo-url>
cd AsyncZ
docker compose up --build --scale worker=5
```

Submit a job:

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"payload": {"task": "email_send", "user_id": 42}}' | python -m json.tool
```

```json
{
    "job_id": "a1b2c3d4-...",
    "status": "queued"
}
```

Poll for status:

```bash
curl -s http://localhost:8000/jobs/<job_id> | python -m json.tool
```

Interactive Swagger docs are available at `http://localhost:8000/docs`.

---

## Load Test & Metrics

Run `tests/load_test.js` against the live stack using k6 inside Docker (`constant-arrival-rate` executor, 1,500 req/s target, 30s duration, up to 5,000 VUs):

```bash
docker compose run --rm k6 run /tests/load_test.js
```

**Results (Windows, Docker Desktop, WSL2):**

```text
checks_succeeded:  100.00%   21131 out of 21131
http_req_failed:     0.00%      0 out of 21131
http_reqs:           21131      311 req/s sustained
http_req_duration:    p95=20.86s   (target threshold: p95<500ms — FAILED, due to max_connection_poolout)
```

**Post-test database metrics (after workers drained the queue):**

```sql
-- Connect: docker exec -it asyncz-db-1 psql -U postgres -d asyncz

SELECT status, COUNT(*) FROM jobs GROUP BY status;
-- completed | 7364

SELECT ROUND(100.0 * SUM(CASE WHEN status='completed' THEN 1 ELSE 0 END)/COUNT(*), 2)
FROM jobs;
-- 100.00%

SELECT
  ROUND(AVG(EXTRACT(EPOCH FROM (completed_at - started_at))), 3) AS avg_sec,
  PERCENTILE_CONT(0.95) WITHIN GROUP
    (ORDER BY EXTRACT(EPOCH FROM (completed_at - started_at))) AS p95_sec
FROM jobs WHERE status='completed' AND completed_at IS NOT NULL;
-- avg: 1.615s   p95: 2.49s   (worker processing time, once a job is picked up)

SELECT worker_id, COUNT(*) AS jobs_completed
FROM jobs WHERE status='completed' GROUP BY worker_id;
-- Near-uniform distribution across 5 workers: 4131–4222 jobs each
```

**Takeaway:** The queue, worker pool, and DB-write path held up with 100% completion, zero retries, and even distribution across all 5 workers. However, sustained throughput topped out at 311 req/s (vs. the 1,500 req/s target) and `p95` latency hit 20.86s, meaning `POST /jobs` is queueing under heavy load. The likely bottlenecks are DB connection pool limits (`max_connection_poolout`) and running a single unscaled API container. Also note that `_execute_payload` currently simulates work with `asyncio.sleep`, so this benchmarks queue/DB overhead rather than real CPU/IO-bound tasks.

---

## Tech Stack

| Component | Choice | Notes |
|---|---|---|
| **API** | FastAPI + uvicorn (4 workers) | Async-native; 4 processes match Docker Desktop's ~4 allocated vCPUs |
| **Queue** | Redis + ARQ | At-least-once delivery via Redis sorted sets |
| **Worker** | ARQ worker process | `max_jobs=10` per worker; scales horizontally with `--scale worker=N` |
| **Database** | PostgreSQL 15 + asyncpg | Durable job state + atomic `UNIQUE` idempotency enforcement |
| **ORM** | SQLAlchemy 2.0 (async) | Non-blocking DB I/O on the same event loop as FastAPI |
| **Schema** | `create_all` | Simple for a standalone project; would swap to Alembic for team migrations |
| **Runtime** | Docker Compose | Runs the full stack identically without local dependency setup |

---

## API Reference

- **`POST /jobs`** — Submit a job (`payload`, optional `max_retries`, optional `idempotency_key`). Returns `202` with `job_id` and `status`, or `409` if `idempotency_key` already exists.
- **`GET /jobs/{job_id}`** — Poll job status (`queued | processing | completed | dead`).
- **`GET /health`** — Check DB/Redis connectivity and current DLQ depth.
- **`GET /dlq`** — Inspect up to 1,000 permanently failed jobs with payload, retry count, and last error.

---

## Known Limitations

- **No PgBouncer:** Postgres holds a server process per connection. `DB_POOL_SIZE` is tuned per container in `docker-compose.yml`, but high scale would need PgBouncer in transaction-pooling mode.
- **Unindexed zombie recovery query:** `recover_zombie_jobs` filters on `(status, heartbeat_at)` without a composite index, which will slow down at millions of rows. Fix: `CREATE INDEX ON jobs (status, heartbeat_at);`.
- **In-memory DLQ:** Dead Letter Queue entries live in a Redis list capped at 1,000 items. A Redis flush drops them; production should persist them to a `dead_jobs` table.
- **Stubbed execution:** `_execute_payload` uses `asyncio.sleep`. Real external calls will need per-task-type timeout and error handling.
- **Single API container:** `docker-compose.yml` runs one `api` container by default. Scaling HTTP throughput requires `--scale api=N` behind a load balancer (e.g., nginx).
