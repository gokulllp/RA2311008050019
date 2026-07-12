"""
Core job-lifecycle logic shared by the API (for manual actions like "retry now")
and effectively mirrored by the worker's direct-DB claim path.

The atomic claim is the crux of the reliability/concurrency requirement: many
workers may call claim_jobs() concurrently against the same queue, and each
job must be handed to exactly one worker.

We use Postgres' `SELECT ... FOR UPDATE SKIP LOCKED`: each concurrent
transaction locks a disjoint set of candidate rows and skips rows already
locked by another transaction, instead of blocking behind them. Combined with
a single UPDATE ... RETURNING in the same statement, this makes claiming a
single atomic round-trip with no separate "claimed_by" is-empty check.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.orm import Session

from app import models
from app.retry import compute_next_run_at, should_dead_letter


CLAIM_SQL = text("""
    WITH capacity AS (
        SELECT :max_concurrency - COUNT(*) AS free_slots
        FROM jobs
        WHERE queue_id = :queue_id AND status IN ('claimed', 'running')
    ),
    candidates AS (
        SELECT id FROM jobs
        WHERE queue_id = :queue_id
          AND status = 'queued'
          AND run_at <= now()
        ORDER BY priority DESC, run_at ASC
        FOR UPDATE SKIP LOCKED
        LIMIT LEAST(:requested, (SELECT GREATEST(free_slots, 0) FROM capacity))
    )
    UPDATE jobs
    SET status = 'claimed',
        claimed_by_worker_id = :worker_id,
        claimed_at = now(),
        updated_at = now()
    WHERE id IN (SELECT id FROM candidates)
    RETURNING id
""")


def claim_jobs(db: Session, queue_id: uuid.UUID, worker_id: uuid.UUID, max_jobs: int) -> list[models.Job]:
    """Atomically claim up to `max_jobs` from `queue_id`, respecting the queue's
    max_concurrency. Safe to call concurrently from many worker processes."""
    queue = db.get(models.Queue, queue_id)
    if not queue or queue.is_paused:
        return []

    result = db.execute(
        CLAIM_SQL,
        {
            "queue_id": str(queue_id),
            "worker_id": str(worker_id),
            "requested": max_jobs,
            "max_concurrency": queue.max_concurrency,
        },
    )
    claimed_ids = [row[0] for row in result.fetchall()]
    db.commit()

    if not claimed_ids:
        return []

    jobs = db.query(models.Job).filter(models.Job.id.in_(claimed_ids)).all()

    # Create the execution record for each claimed job (attempt N+1) and flip to RUNNING.
    for job in jobs:
        attempt_number = job.retry_count + 1
        execution = models.JobExecution(
            job_id=job.id,
            worker_id=worker_id,
            attempt_number=attempt_number,
            status=models.ExecutionStatus.RUNNING,
        )
        db.add(execution)
        job.status = models.JobStatus.RUNNING
        job.started_at = datetime.now(timezone.utc)
        db.add(models.JobLog(
            job_id=job.id, level=models.LogLevel.INFO,
            message=f"Claimed by worker {worker_id}, attempt {attempt_number}",
        ))
    db.commit()
    for job in jobs:
        db.refresh(job)
    return jobs


def get_running_execution(db: Session, job_id: uuid.UUID) -> models.JobExecution | None:
    return (
        db.query(models.JobExecution)
        .filter(models.JobExecution.job_id == job_id, models.JobExecution.status == models.ExecutionStatus.RUNNING)
        .order_by(models.JobExecution.attempt_number.desc())
        .first()
    )


def complete_job(db: Session, job: models.Job, execution: models.JobExecution, result: dict | None) -> models.Job:
    now = datetime.now(timezone.utc)
    execution.status = models.ExecutionStatus.SUCCEEDED
    execution.finished_at = now
    execution.result = result
    if execution.started_at:
        execution.duration_ms = int((now - execution.started_at.replace(tzinfo=timezone.utc)).total_seconds() * 1000)

    job.status = models.JobStatus.COMPLETED
    job.completed_at = now
    db.add(models.JobLog(job_id=job.id, execution_id=execution.id, level=models.LogLevel.INFO, message="Job completed successfully"))
    db.commit()
    db.refresh(job)
    return job


def fail_job(db: Session, job: models.Job, execution: models.JobExecution, error_message: str) -> models.Job:
    """Handles a failed attempt: either schedules a retry with backoff, or
    moves the job to the Dead Letter Queue if retries are exhausted."""
    now = datetime.now(timezone.utc)
    execution.status = models.ExecutionStatus.FAILED
    execution.finished_at = now
    execution.error_message = error_message
    if execution.started_at:
        execution.duration_ms = int((now - execution.started_at.replace(tzinfo=timezone.utc)).total_seconds() * 1000)

    job.retry_count += 1
    job.last_error = error_message

    policy = job.retry_policy or job.queue.default_retry_policy
    max_retries = job.max_retries_override if job.max_retries_override is not None else (
        policy.max_retries if policy else 3
    )

    if should_dead_letter(job.retry_count, max_retries):
        job.status = models.JobStatus.DEAD_LETTER
        db.add(models.DeadLetterEntry(
            job_id=job.id, queue_id=job.queue_id, task_name=job.task_name,
            payload=job.payload, final_error=error_message, retry_count_at_failure=job.retry_count,
        ))
        db.add(models.JobLog(job_id=job.id, execution_id=execution.id, level=models.LogLevel.ERROR,
                              message=f"Exhausted retries ({job.retry_count}/{max_retries}); moved to DLQ"))
    else:
        job.status = models.JobStatus.SCHEDULED
        if policy:
            job.run_at = compute_next_run_at(policy.strategy, job.retry_count, policy.base_delay_seconds, policy.max_delay_seconds, now)
        else:
            job.run_at = compute_next_run_at(models.RetryStrategy.EXPONENTIAL, job.retry_count, 5, 3600, now)
        db.add(models.JobLog(job_id=job.id, execution_id=execution.id, level=models.LogLevel.WARNING,
                              message=f"Attempt {job.retry_count} failed, will retry at {job.run_at.isoformat()}: {error_message}"))

    db.commit()
    db.refresh(job)
    return job


def replay_dead_letter(db: Session, entry: models.DeadLetterEntry) -> models.Job:
    """Re-queue a DLQ entry as a fresh job (retry_count reset)."""
    job = db.get(models.Job, entry.job_id)
    job.status = models.JobStatus.QUEUED
    job.retry_count = 0
    job.last_error = None
    job.run_at = datetime.now(timezone.utc)
    entry.replayed = True
    entry.replayed_at = datetime.now(timezone.utc)
    db.add(models.JobLog(job_id=job.id, level=models.LogLevel.INFO, message="Replayed from Dead Letter Queue"))
    db.commit()
    db.refresh(job)
    return job
