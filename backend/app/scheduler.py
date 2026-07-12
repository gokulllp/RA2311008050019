"""
Runs inside the API process as an asyncio background task (started in main.py's
lifespan). It is intentionally tiny and idempotent so that running it from more
than one API replica is safe (each tick is a set-based UPDATE, not a
read-then-write race), though for correctness at scale you'd typically run a
single leader-elected scheduler instance (see DESIGN_DECISIONS.md).
"""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from app.config import settings
from app.database import SessionLocal
from app.cron_utils import next_run_after
from app import models

logger = logging.getLogger("scheduler")

PROMOTE_DUE_JOBS_SQL = text("""
    UPDATE jobs
    SET status = 'queued', updated_at = now()
    WHERE status = 'scheduled' AND run_at <= now()
""")


def promote_due_jobs(db) -> int:
    result = db.execute(PROMOTE_DUE_JOBS_SQL)
    db.commit()
    return result.rowcount


def spawn_due_cron_jobs(db) -> int:
    now = datetime.now(timezone.utc)
    due = (
        db.query(models.ScheduledJob)
        .filter(models.ScheduledJob.is_active.is_(True), models.ScheduledJob.next_run_at <= now)
        .all()
    )
    for sched in due:
        job = models.Job(
            queue_id=sched.queue_id,
            job_type=models.JobType.RECURRING,
            task_name=sched.task_name,
            payload=sched.payload,
            status=models.JobStatus.QUEUED,
            priority=sched.priority,
            run_at=now,
            retry_policy_id=sched.retry_policy_id,
            scheduled_job_id=sched.id,
        )
        db.add(job)
        sched.last_run_at = now
        sched.next_run_at = next_run_after(sched.cron_expression, now)
    if due:
        db.commit()
    return len(due)


def reap_stale_workers(db) -> tuple[int, int]:
    """Crash recovery: a worker that misses its heartbeat window is marked DEAD,
    and any job still assigned to it (claimed/running) is requeued so another
    worker can pick it up. This is what keeps the system reliable when a worker
    process is killed mid-job rather than shutting down gracefully."""
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=settings.worker_heartbeat_timeout_seconds)
    stale_workers = (
        db.query(models.Worker)
        .filter(models.Worker.status != models.WorkerStatus.DEAD, models.Worker.last_heartbeat_at < cutoff)
        .all()
    )
    if not stale_workers:
        return 0, 0

    orphaned_count = 0
    for worker in stale_workers:
        worker.status = models.WorkerStatus.DEAD
        worker.stopped_at = datetime.now(timezone.utc)
        orphaned_jobs = (
            db.query(models.Job)
            .filter(models.Job.claimed_by_worker_id == worker.id,
                    models.Job.status.in_([models.JobStatus.CLAIMED, models.JobStatus.RUNNING]))
            .all()
        )
        for job in orphaned_jobs:
            job.status = models.JobStatus.QUEUED
            job.run_at = datetime.now(timezone.utc)
            job.claimed_by_worker_id = None
            db.add(models.JobLog(job_id=job.id, level=models.LogLevel.WARNING,
                                  message=f"Requeued: worker {worker.id} missed heartbeat and was marked dead"))
            orphaned_count += 1
    db.commit()
    return len(stale_workers), orphaned_count


async def scheduler_loop(stop_event: asyncio.Event):
    logger.info("Scheduler loop started (tick=%ss)", settings.scheduler_tick_seconds)
    while not stop_event.is_set():
        db = SessionLocal()
        try:
            promoted = promote_due_jobs(db)
            spawned = spawn_due_cron_jobs(db)
            reaped, orphaned = reap_stale_workers(db)
            if promoted or spawned:
                logger.info("Scheduler tick: promoted=%d spawned_cron=%d", promoted, spawned)
            if reaped:
                logger.warning("Reaped %d stale workers, requeued %d orphaned jobs", reaped, orphaned)
        except Exception:
            logger.exception("Scheduler tick failed")
            db.rollback()
        finally:
            db.close()
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=settings.scheduler_tick_seconds)
        except asyncio.TimeoutError:
            pass
    logger.info("Scheduler loop stopped")
