# Entity-Relationship Diagram & Schema Notes

## Diagram

```mermaid
erDiagram
    ORGANIZATION ||--o{ USER : has
    ORGANIZATION ||--o{ PROJECT : owns
    PROJECT ||--o{ QUEUE : owns
    PROJECT ||--o{ RETRY_POLICY : defines
    PROJECT ||--o{ WORKER : runs
    QUEUE ||--o{ JOB : contains
    QUEUE ||--o{ SCHEDULED_JOB : contains
    QUEUE }o--o| RETRY_POLICY : "default policy"
    RETRY_POLICY ||--o{ JOB : "overrides (optional)"
    SCHEDULED_JOB ||--o{ JOB : spawns
    JOB ||--o{ JOB_EXECUTION : "attempt history"
    JOB ||--o{ JOB_LOG : "log lines"
    JOB ||--o| DEAD_LETTER_QUEUE : "terminal failure"
    WORKER ||--o{ JOB_EXECUTION : executes
    WORKER ||--o{ WORKER_HEARTBEAT : "heartbeat history"

    ORGANIZATION {
        uuid id PK
        string name UK
        timestamptz created_at
    }
    USER {
        uuid id PK
        uuid organization_id FK
        string email UK
        string password_hash
        enum role
        timestamptz created_at
    }
    PROJECT {
        uuid id PK
        uuid organization_id FK
        string name
        string api_key UK
        timestamptz created_at
    }
    RETRY_POLICY {
        uuid id PK
        uuid project_id FK
        string name
        enum strategy
        int base_delay_seconds
        int max_delay_seconds
        int max_retries
    }
    QUEUE {
        uuid id PK
        uuid project_id FK
        string name
        int priority
        int max_concurrency
        uuid default_retry_policy_id FK
        bool is_paused
        timestamptz created_at
        timestamptz updated_at
    }
    JOB {
        uuid id PK
        uuid queue_id FK
        enum job_type
        string task_name
        jsonb payload
        enum status
        int priority
        timestamptz run_at
        string idempotency_key
        uuid retry_policy_id FK
        int max_retries_override
        int retry_count
        text last_error
        uuid scheduled_job_id FK
        uuid batch_id
        uuid claimed_by_worker_id FK
        timestamptz claimed_at
        timestamptz started_at
        timestamptz completed_at
        int timeout_seconds
        timestamptz created_at
        timestamptz updated_at
    }
    JOB_EXECUTION {
        uuid id PK
        uuid job_id FK
        uuid worker_id FK
        int attempt_number
        enum status
        timestamptz started_at
        timestamptz finished_at
        int duration_ms
        text error_message
        jsonb result
    }
    JOB_LOG {
        uuid id PK
        uuid job_id FK
        uuid execution_id FK
        enum level
        text message
        timestamptz created_at
    }
    SCHEDULED_JOB {
        uuid id PK
        uuid queue_id FK
        string name
        string task_name
        jsonb payload
        string cron_expression
        int priority
        uuid retry_policy_id FK
        bool is_active
        timestamptz next_run_at
        timestamptz last_run_at
        timestamptz created_at
    }
    WORKER {
        uuid id PK
        uuid project_id FK
        string hostname
        int pid
        string queues
        int concurrency
        enum status
        timestamptz started_at
        timestamptz last_heartbeat_at
        timestamptz stopped_at
    }
    WORKER_HEARTBEAT {
        uuid id PK
        uuid worker_id FK
        int active_jobs_count
        timestamptz created_at
    }
    DEAD_LETTER_QUEUE {
        uuid id PK
        uuid job_id FK
        uuid queue_id FK
        string task_name
        jsonb payload
        text final_error
        int retry_count_at_failure
        timestamptz failed_at
        bool replayed
        timestamptz replayed_at
    }
```

(Renders natively on GitHub/GitLab, or paste into <https://mermaid.live>.
The live implementation is in `backend/app/models.py`, which is the source
of truth if this doc ever drifts.)

## Primary keys

Every table uses a UUIDv4 surrogate primary key rather than an auto-increment
integer. Reasons: (1) IDs are generated client-side or at insert time without
a round trip, which matters for the worker's claim/report protocol; (2) IDs
never leak sequential information (job counts, growth rate) to API
consumers; (3) UUIDs merge painlessly if the system is ever sharded or
Postgres is ever split per-project (see Design Decisions, "Queue sharding").
The cost — 16 bytes vs 4-8 for an int, and less cache-friendly index locality
— is judged acceptable at this scale; a high-throughput fork could switch to
ULIDs/UUIDv7 for better index locality while keeping the same properties.

## Foreign keys & cascade behavior

| Relationship | On delete | Why |
|---|---|---|
| `User.organization_id → Organization.id` | CASCADE | Deleting an org removes its users; there's no cross-org user. |
| `Project.organization_id → Organization.id` | CASCADE | Same reasoning; a project has no meaning without its org. |
| `Queue.project_id → Project.id` | CASCADE | Queues are owned entirely by one project. |
| `Job.queue_id → Queue.id` | CASCADE | Jobs cannot outlive their queue. |
| `JobExecution.job_id → Job.id` | CASCADE | Execution rows are pure history of a job. |
| `JobLog.job_id → Job.id` | CASCADE | Same. |
| `Job.claimed_by_worker_id → Worker.id` | SET NULL | A worker being removed shouldn't destroy job history; the job just loses its "claimed by" pointer (the reaper will already have requeued it before a worker is hard-deleted in practice). |
| `Job.scheduled_job_id → ScheduledJob.id` | SET NULL | Deleting a cron template shouldn't retroactively delete jobs it already spawned. |
| `DeadLetterEntry.job_id / queue_id → Job/Queue` | CASCADE | A DLQ entry is meaningless without its parent job/queue. |
| `WorkerHeartbeat.worker_id → Worker.id` | CASCADE | Pure time-series history of a worker. |

`RetryPolicy` deliberately has **no** cascade-delete tie to `Job` or `Queue`
(it's referenced, not owned) — deleting a policy that's still in use is
prevented at the FK level (default `RESTRICT`), forcing an explicit
re-point first. This is intentional: silently orphaning a queue's retry
behavior is worse than a blocked delete.

## Normalization

The schema is in 3NF for all transactional tables: no repeating groups, no
partial dependencies (every non-key column depends on the whole PK, trivially
true here since all PKs are single-column surrogates), and no transitive
dependencies (e.g. `Job` doesn't duplicate `Queue.max_concurrency`, it's
looked up via `queue_id`).

Two deliberate denormalizations, both justified by read-path performance:

1. **`Job.claimed_by_worker_id` / `claimed_at` / `started_at` /
   `completed_at`** duplicate information that is technically derivable from
   `JobExecution` (the latest row per `job_id`). They're kept directly on
   `Job` because the dashboard's job list and the claim hot-path both need
   this without a join/aggregate over `job_executions` on every request.
   `JobExecution` remains the source of truth for full attempt-by-attempt
   history (duration, error, result per attempt); `Job`'s copies are a
   read-optimized cache of "the current/latest" values.
2. **`Worker.queues`** is a comma-separated string rather than a normalized
   `worker_queues` join table. A worker's queue list is small (rarely > 5-10),
   set once at registration, and only ever read as a whole (never filtered
   by "workers polling queue X" at the DB level — that logic lives in the
   claim API). A join table would be correct but adds a write and a join for
   no query this system actually performs.

## Indexes and the hot path

The single most performance-critical query in the system is the claim query
(`job_service.claim_jobs`): "give me up to N claimable jobs for queue X,
ordered by priority then age." It's supported by:

```sql
Index("ix_jobs_claim_lookup", "queue_id", "status", "run_at")
```

This composite index lets Postgres seek directly to `(queue_id, 'queued',
run_at <= now())` without a sequential scan, which matters because `jobs`
is the highest-write, highest-read table in the system and grows unbounded.

Other indexes, each tied to a specific query pattern:
- `ix_jobs_status` — dashboard-wide counts across all queues by status.
- `ix_jobs_idempotency (queue_id, idempotency_key)` — the idempotency
  dedupe lookup on job creation.
- `ix_scheduled_jobs_due (is_active, next_run_at)` — the cron scheduler's
  "what's due" tick, which runs every `SCHEDULER_TICK_SECONDS`.
- `ix_workers_heartbeat (status, last_heartbeat_at)` — the reaper's "who
  missed their heartbeat" scan.
- `ix_heartbeats_worker_time (worker_id, created_at)` — per-worker heartbeat
  history for a health chart, read in time order.
- Unique indexes double as constraints: `(project_id, name)` on `Queue` and
  `RetryPolicy` prevent duplicate names within a project; `(job_id,
  attempt_number)` on `JobExecution` prevents two attempt records ever
  colliding, which would indicate a claim bug if it happened.

## Why Postgres specifically

`SELECT ... FOR UPDATE SKIP LOCKED` (row-level locking with non-blocking
skip-if-locked semantics) is the mechanism that makes atomic claiming safe
under real concurrency without a separate distributed lock service. Not
every RDBMS supports it (MySQL added it in 8.0+ but with more caveats);
Postgres' implementation is mature and well-understood, which is why it's a
hard dependency of this design rather than an abstraction over "some SQL
database." See `DESIGN_DECISIONS.md` for the trade-off this implies.
