# Distributed Job Scheduler

A production-inspired platform for running asynchronous background jobs
across multiple workers: immediate, delayed, scheduled, recurring (cron),
and batch jobs, with atomic claiming, retries with backoff, a Dead Letter
Queue, and a live dashboard.

```
┌────────────┐        ┌──────────────┐        ┌───────────────┐
│  Dashboard │ ─HTTP─▶ │   FastAPI    │ ◀─SQL─▶│   PostgreSQL   │
│ (frontend) │         │   API + in-  │        │  (source of    │
└────────────┘         │   process    │        │   truth)       │
                        │   scheduler  │        └───────────────┘
                        └──────┬───────┘                ▲
                   claim/heartbeat/result (HTTP)         │ direct SQL,
                               │                          │ FOR UPDATE
                        ┌──────▼───────┐                  │ SKIP LOCKED
                        │  Worker(s)   │──────────────────┘
                        │ (N processes)│
                        └──────────────┘
```

See `docs/ARCHITECTURE.md`, `docs/ER_DIAGRAM.md`, `docs/API.md`, and
`docs/DESIGN_DECISIONS.md` for the full write-up.

## Quick start (Docker)

```bash
# 1. Bring up Postgres + API (workers need a project API key first, see below)
docker compose up -d postgres api

# 2. Create an account, then a project, to get an API key for workers
curl -X POST http://localhost:8000/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"you@example.com","password":"supersecret1","organization_name":"Acme"}'
# -> copy the access_token from the response

TOKEN=<paste access_token>
curl -X POST http://localhost:8000/projects \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"demo"}'
# -> copy the api_key from the response

# 3. Start workers + dashboard with that key
PROJECT_API_KEY=<paste api_key> docker compose up -d worker-1 worker-2 frontend
```

- API + docs: http://localhost:8000/docs (OpenAPI/Swagger, auto-generated)
- Dashboard: http://localhost:3000 (sign in with the account from step 2; the
  dashboard also shows how to create a queue and jobs from the UI)

## Quick start (local, no Docker)

```bash
# Postgres
docker run -d --name sched-pg -e POSTGRES_USER=scheduler -e POSTGRES_PASSWORD=scheduler \
  -e POSTGRES_DB=scheduler -p 5432:5432 postgres:16

# Backend
cd backend
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload

# Worker (in another terminal, after creating a project via the API to get PROJECT_API_KEY)
cd worker
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
API_BASE_URL=http://localhost:8000 API_KEY=<project api_key> QUEUES=default CONCURRENCY=5 python3 worker.py

# Frontend — any static file server works, e.g.
cd frontend && python3 -m http.server 3000
```

## Running tests

```bash
cd backend
pip install -r requirements.txt

# Pure-logic unit tests (retry backoff, cron) — no DB required
pytest tests/test_retry.py tests/test_cron.py -v

# Integration tests (atomic claim concurrency, lifecycle, API) — need Postgres
docker run -d --name sched-pg-test -e POSTGRES_USER=scheduler -e POSTGRES_PASSWORD=scheduler \
  -e POSTGRES_DB=scheduler_test -p 5433:5432 postgres:16
TEST_DATABASE_URL=postgresql+psycopg2://scheduler:scheduler@localhost:5433/scheduler_test pytest tests -v
```

`tests/test_job_claim_concurrency.py` is the key reliability test: it fires
20 concurrent "workers" at a 50-job queue and asserts every job is claimed
exactly once — proving the `FOR UPDATE SKIP LOCKED` claim query prevents
duplicate execution under real concurrency.

## Project layout

```
backend/         FastAPI app: models, schemas, routers, job lifecycle service, scheduler
  app/
    models.py           SQLAlchemy models (see docs/ER_DIAGRAM.md)
    schemas.py           Pydantic request/response models
    services/job_service.py   Atomic claim + retry/DLQ lifecycle logic
    scheduler.py          Background tick: promotes delayed jobs, spawns cron jobs, reaps dead workers
    routers/              REST endpoints (auth, projects, queues, jobs, workers, metrics)
  tests/                 Unit + integration tests
worker/           Standalone worker process (polls API, executes jobs, heartbeats)
  worker.py
  handlers.py            Register your task handlers here
frontend/         Single-page dashboard (vanilla JS, no build step)
docs/             Architecture, ER diagram, API reference, design decisions
docker-compose.yml
```

## Creating a recurring (cron) job

```bash
curl -X POST http://localhost:8000/projects/$PROJECT_ID/queues/$QUEUE_ID/jobs \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"task_name":"generate_report","job_type":"recurring","cron_expression":"*/5 * * * *","payload":{"report_id":"weekly"}}'
```

This creates a `ScheduledJob` template; the scheduler tick spawns a concrete
`Job` row each time the cron fires.
