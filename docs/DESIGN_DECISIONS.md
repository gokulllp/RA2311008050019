# Design Decisions & Trade-offs

This is an MVP built to demonstrate the reliability/concurrency/schema
fundamentals of a distributed job scheduler within a short build window.
Each section below states the decision, the alternative considered, and
why the chosen option won *for this scope* — plus what changes at real
production scale.

## 1. Postgres `SKIP LOCKED` instead of a message broker (Redis/SQS/Kafka)

**Chosen:** Postgres is both the system of record and the queue transport.
Claiming uses `SELECT ... FOR UPDATE SKIP LOCKED` inside a single `UPDATE
... RETURNING`.

**Alternative:** A dedicated broker (Redis Streams, SQS, RabbitMQ) for the
"what to run next" signal, with Postgres only for durable records.

**Why Postgres won here:** One moving part instead of two. Every field the
evaluation asks for — retry history, execution logs, worker assignment — has
to live in a relational store anyway for the dashboard's filtering/joins, so
a broker would be a second source of truth to keep consistent with the
database (the classic "dual write" problem: what happens if the broker ack
succeeds but the DB write fails, or vice versa?). `SKIP LOCKED` gives
exactly-once claim semantics transactionally, for free, without that
consistency hazard.

**Where this breaks down:** at very high throughput (tens of thousands of
claims/sec), row-lock contention on a hot queue and the write amplification
of polling become real bottlenecks that a purpose-built broker handles
better. The natural evolution is to keep Postgres as the system of record
but move the *claim signal* to a broker (e.g. push a lightweight "job ready"
event to Redis, workers subscribe instead of polling) while Postgres remains
authoritative for state — this is listed under "Event-driven execution"
below as the next increment, not a rewrite.

## 2. HTTP claim protocol instead of workers touching the DB directly

**Chosen:** Workers only ever speak HTTP to the API (`/workers/claim`,
`/workers/result`, heartbeats); they never hold a DB connection or
credentials.

**Alternative:** Workers import the same SQLAlchemy models and call
`claim_jobs()` directly against Postgres, as the test suite does.

**Why:** Workers can then run anywhere — different hosts, containers,
clouds — with only a URL and an API key, and can be written in any language
without an ORM binding. It also means Postgres connection pooling only has
to be tuned for the API tier, not for an unbounded number of worker
replicas, and DB credentials never leave the API's environment. The cost is
one extra network hop per claim/result versus a direct query; acceptable
since claiming is not a per-millisecond operation.

## 3. In-process `asyncio` scheduler instead of a separate service

**Chosen:** The cron-promotion / due-job-promotion / stale-worker-reaper
loop runs as a background `asyncio` task inside the API process
(`app/scheduler.py`), started in FastAPI's `lifespan`.

**Alternative:** A standalone `scheduler` microservice/cron container.

**Why:** For an MVP, one fewer deployable is one fewer thing to break, and
every tick is a set-based, idempotent SQL statement (`UPDATE ... WHERE
due <= now()`), not a read-then-write race — so it's *safe* to run
redundantly if the API scales to multiple replicas, it just does
duplicate-but-harmless work. **This is the one place the design explicitly
punts on production correctness for simplicity**: at real scale you'd want
exactly one active scheduler (via a `pg_try_advisory_lock` held for the tick,
or a dedicated leader-elected process) to avoid N replicas all doing the
same redundant scan every tick. The code comments flag this explicitly
rather than hiding it.

## 4. Fixed set of retry strategies (fixed/linear/exponential) instead of a scripting hook

**Chosen:** Three built-in strategies configured via `RetryPolicy` rows
(`base_delay_seconds`, `max_delay_seconds`, `max_retries`).

**Alternative:** Let users supply an arbitrary backoff function (e.g. a
webhook or embedded script) per queue.

**Why:** Matches the assignment's explicit requirement, keeps retry timing
fully deterministic and auditable (a support engineer can read a policy row
and know exactly when the next attempt fires), and avoids the security
surface of executing user-supplied code server-side. Jitter (randomizing the
delay slightly to avoid thundering-herd retries) is a natural follow-up not
included in the MVP — see Known Limitations.

## 5. At-least-once execution, not exactly-once

**Chosen:** The reaper requeues jobs from workers that miss their heartbeat
window, even if that worker had actually finished (or was mid-way through)
the job when it died. This means a handler can run more than once for the
same job.

**Why this is the right default:** exactly-once execution across an
unreliable network and unreliable worker processes is provably impossible
in general (you cannot distinguish "the worker died before finishing" from
"the worker finished but died before reporting"). At-least-once + an
`idempotency_key` at job-creation time (dedupes concurrent duplicate
*submissions*) + encouraging idempotent handlers (dedupe at
*execution* time, e.g. upsert instead of insert) is the standard, honest
answer used by every major system in this space (SQS, Celery, Sidekiq).
Claiming this system is "exactly-once" would be a design smell.

## 6. Denormalized "current state" columns on `Job`

Covered in detail in `ER_DIAGRAM.md`. Short version: `Job` caches its
latest `claimed_by`/`started_at`/`completed_at` even though `JobExecution`
is the real history, purely so the hot paths (claim query, job list) don't
need a join/aggregate on every request. Trade-off: two places to keep in
sync (mitigated by only ever writing both inside `job_service.py`, never
scattered across routers).

## 7. Polling dashboard instead of WebSockets

**Chosen:** The frontend polls every 5 seconds.

**Why:** Simpler to build correctly in the time available, no separate
WebSocket connection lifecycle/reconnect logic, and 5s latency is
imperceptible for an ops dashboard (nobody needs sub-second job-status
updates). If live updates become a real requirement, the natural addition
is a `/ws` endpoint that pushes on the same events the scheduler/claim path
already generates — additive, not a rewrite of the polling model.

## 8. JWT auth for humans, API key auth for workers — no fine-grained RBAC

**Chosen:** `UserRole` (`admin`/`member`/`viewer`) exists on the model and
`require_role()` is implemented as a dependency, but only lightly applied
(most endpoints just require *any* authenticated user in the right
organization). Real multi-tenant isolation *is* enforced — every
project/queue/job lookup filters by the caller's `organization_id`, so one
org's data is never visible to another.

**Why:** Full RBAC (per-project roles, granular permissions per action) is
listed as a bonus feature for a reason — it's real work with a lot of
surface area to get right, and getting tenant isolation correct (the thing
that actually prevents a data leak) mattered more within the time budget
than getting role granularity correct (the thing that prevents a
legitimate-but-limited user from clicking the wrong button).

## Known limitations / explicitly out of scope for the MVP

- **No DB migrations tool wired up.** `Base.metadata.create_all()` runs at
  API startup for convenience. Alembic is in `requirements.txt` and the
  schema is migration-ready (explicit, additive-friendly column choices),
  but writing the actual migration chain was cut for time. Production
  deployment should replace `create_all` with `alembic upgrade head`.
- **No retry jitter** — see #4.
- **Single scheduler assumption** — see #3.
- **No workflow dependencies (DAGs)** — `Job.batch_id` groups jobs created
  together but batch members run independently/in parallel, not as a DAG
  with "run B after A succeeds" edges. The schema has room to add this
  (`Job.depends_on_job_id` + a "waiting_on_dependency" status) without a
  redesign.
- **No distributed lock beyond `SKIP LOCKED`** — sufficient for the claim
  problem this system actually has; a general-purpose distributed lock
  (e.g. for user-defined mutual exclusion across jobs) isn't implemented.
- **No queue sharding** — a queue lives entirely on one Postgres instance.
  The UUID-everywhere schema and the fact that the API never assumes
  same-transaction access across queues make a later shard-by-project split
  straightforward, but it isn't built.
- **No AI-generated failure summaries** — `JobLog`/`DeadLetterEntry` already
  capture everything an LLM call would need (`final_error`, retry history,
  payload); wiring a summarization call on top is a small, isolated
  addition (a new read-only endpoint that formats DLQ context into a
  prompt) rather than a structural change, which is why it was deprioritized
  in favor of getting the core lifecycle/concurrency guarantees right.
