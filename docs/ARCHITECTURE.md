# Architecture

## Components

**API service (FastAPI, stateless)**
Exposes REST endpoints for auth, project/queue/job management, and the
worker-facing claim/heartbeat/result protocol. Also runs a lightweight
in-process `asyncio` background task (`app/scheduler.py`) that ticks every
`SCHEDULER_TICK_SECONDS` to:
1. promote `scheduled` jobs whose `run_at` has elapsed to `queued`,
2. spawn a new `Job` row from any due `ScheduledJob` (cron) template and
   compute its next fire time,
3. reap workers that missed their heartbeat window, requeuing any job still
   marked `claimed`/`running` under them.

The API is horizontally scalable (stateless, all state in Postgres) except
for the scheduler tick, which is safe to run redundantly (each tick is a
set-based `UPDATE ... WHERE due <= now()`, not a read-modify-write race) but
wastes work if run by many replicas. At real scale you'd run exactly one
scheduler instance (e.g. via a Postgres advisory lock or a dedicated
leader-elected process) — see `DESIGN_DECISIONS.md`.

**Worker service (Python, one or more processes)**
A worker is a standalone process, not a library embedded in the API. It:
1. registers itself (`POST /workers/register`) and gets a `worker_id`,
2. loops: while it has free concurrency slots, calls `POST /workers/claim`
   for its configured queues; each claimed job spawns an `asyncio` task that
   runs the matching handler in a thread pool (handlers are ordinary
   blocking Python functions),
3. reports success/failure via `POST /workers/result`, which the API turns
   into a completion or a retry/DLQ transition,
4. sends a heartbeat every `HEARTBEAT_INTERVAL_SECONDS`,
5. on `SIGTERM`/`SIGINT`, stops claiming new work, waits (bounded) for
   in-flight jobs to finish, deregisters, and exits.

Because claiming goes through the API rather than direct DB access, workers
can run anywhere (different hosts, containers, even different clouds) with
only an HTTP endpoint and an API key — this is what makes the system
"distributed" rather than a single-process job queue.

**PostgreSQL (single source of truth)**
All job/queue/worker state lives in Postgres. The atomic claim relies on
Postgres' `SELECT ... FOR UPDATE SKIP LOCKED`, so this design is
Postgres-specific by choice (see trade-offs doc).

**Dashboard (static SPA, vanilla JS)**
Talks directly to the API over HTTP with the user's JWT. No server-side
rendering, no build step — deployable as static files behind any web server
or CDN. Polls every 5s for live updates (see trade-offs doc for why not
WebSockets in the MVP).

## Job lifecycle

```
                 ┌─────────────┐
   create ──────▶│  SCHEDULED  │  (delayed / scheduled / cron-spawned-ahead)
   (run_at>now)  └──────┬──────┘
                        │ scheduler tick: run_at <= now()
                        ▼
   create ──────▶┌─────────────┐   worker calls /workers/claim
   (run_at=now)  │   QUEUED    │──────────────────────────────┐
                 └─────────────┘   (FOR UPDATE SKIP LOCKED)    │
                                                                ▼
                                                        ┌───────────────┐
                                                        │ CLAIMED/RUNNING│
                                                        └───────┬───────┘
                                             success             │ failure
                                    ┌──────────────────┬─────────┴──────────┐
                                    ▼                                       ▼
                             ┌───────────┐                    retries left? compute
                             │ COMPLETED │                    backoff, back to SCHEDULED
                             └───────────┘                    exhausted? ──▶ DEAD_LETTER
```

A `Job` also moves to `CANCELLED` on manual cancellation, and a dead
worker's orphaned `CLAIMED`/`RUNNING` jobs are requeued to `QUEUED` by the
reaper (crash recovery).

## Concurrency & reliability guarantees

- **Exactly-once claim**: `job_service.claim_jobs` uses a single
  `UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING` statement.
  Concurrent transactions lock disjoint row sets instead of blocking, so no
  two workers can ever receive the same job — verified by
  `tests/test_job_claim_concurrency.py` under real thread concurrency.
- **Per-queue concurrency cap**: enforced in the same claim query by
  subtracting the count of already-`claimed`/`running` jobs in that queue
  from the requested batch size, so a queue never exceeds its configured
  `max_concurrency` even under a burst of claim calls.
- **Crash recovery**: workers heartbeat; a worker that stops heartbeating is
  marked dead and its in-flight jobs are requeued, so a killed worker
  process doesn't strand jobs forever.
- **At-least-once execution / idempotency**: because recovery requeues
  possibly-already-executed jobs, the system provides at-least-once
  delivery. Handlers that aren't naturally idempotent should use the
  `idempotency_key` field (deduplicated per queue at creation time) or make
  their own side effects idempotent (e.g. upserts).
- **Graceful shutdown**: workers stop pulling new jobs on `SIGTERM` and
  drain in-flight work before exiting, minimizing (though not eliminating,
  since a hard kill is still possible) retries caused by voluntary restarts.

## Deployment topology (suggested for production)

- API: 2+ replicas behind a load balancer, one of them (or a separate small
  process) running the scheduler loop.
- Workers: N replicas per queue's expected load, deployed independently of
  the API so worker capacity can scale without touching the API tier.
- Postgres: managed instance with read replicas for dashboard-heavy read
  traffic if needed; primary handles claims/writes.
