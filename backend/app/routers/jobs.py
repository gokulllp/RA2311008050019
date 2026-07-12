import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from app.database import get_db
from app.deps import get_current_user, Pagination
from app.routers.queues import _get_queue
from app.cron_utils import validate_cron, next_run_after
from app.services import job_service
from app import models, schemas

router = APIRouter(prefix="/projects/{project_id}/queues/{queue_id}/jobs", tags=["jobs"])


def _build_job(queue_id: uuid.UUID, payload: schemas.JobCreate, batch_id: uuid.UUID | None = None) -> models.Job:
    now = datetime.now(timezone.utc)

    if payload.job_type in (models.JobType.DELAYED, models.JobType.SCHEDULED):
        if not payload.run_at:
            raise HTTPException(422, f"run_at is required for {payload.job_type} jobs")
        if payload.run_at <= now:
            raise HTTPException(422, "run_at must be in the future")
        status_ = models.JobStatus.SCHEDULED
        run_at = payload.run_at
    else:
        status_ = models.JobStatus.QUEUED
        run_at = now

    return models.Job(
        queue_id=queue_id,
        job_type=payload.job_type,
        task_name=payload.task_name,
        payload=payload.payload,
        status=status_,
        priority=payload.priority,
        run_at=run_at,
        idempotency_key=payload.idempotency_key,
        retry_policy_id=payload.retry_policy_id,
        max_retries_override=payload.max_retries_override,
        timeout_seconds=payload.timeout_seconds,
        batch_id=batch_id,
    )


@router.post("", response_model=schemas.JobOut, status_code=201)
def create_job(project_id: uuid.UUID, queue_id: uuid.UUID, payload: schemas.JobCreate,
                db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)

    if payload.job_type == models.JobType.RECURRING:
        if not payload.cron_expression or not validate_cron(payload.cron_expression):
            raise HTTPException(422, "A valid cron_expression is required for recurring jobs")
        sched = models.ScheduledJob(
            queue_id=queue.id, name=payload.task_name, task_name=payload.task_name,
            payload=payload.payload, cron_expression=payload.cron_expression,
            priority=payload.priority, retry_policy_id=payload.retry_policy_id,
            next_run_at=next_run_after(payload.cron_expression),
        )
        db.add(sched)
        db.commit()
        raise HTTPException(202, "Recurring schedule created; first job instance will be spawned at its next cron tick")

    # Idempotency: if a key is supplied and a non-terminal job with it already exists, return it instead of duplicating.
    if payload.idempotency_key:
        existing = (
            db.query(models.Job)
            .filter(models.Job.queue_id == queue.id, models.Job.idempotency_key == payload.idempotency_key,
                     models.Job.status.notin_([models.JobStatus.FAILED, models.JobStatus.DEAD_LETTER, models.JobStatus.CANCELLED]))
            .first()
        )
        if existing:
            return existing

    job = _build_job(queue.id, payload)
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


@router.post("/batch", response_model=list[schemas.JobOut], status_code=201)
def create_batch(project_id: uuid.UUID, queue_id: uuid.UUID, payload: schemas.BatchJobCreate,
                  db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)
    batch_id = uuid.uuid4()
    jobs = [_build_job(queue.id, item, batch_id=batch_id) for item in payload.jobs]
    db.add_all(jobs)
    db.commit()
    for j in jobs:
        db.refresh(j)
    return jobs


@router.get("", response_model=schemas.PaginatedJobs)
def list_jobs(
    project_id: uuid.UUID, queue_id: uuid.UUID,
    status_filter: models.JobStatus | None = Query(default=None, alias="status"),
    task_name: str | None = None,
    batch_id: uuid.UUID | None = None,
    page: int = 1, page_size: int = 25,
    db: Session = Depends(get_db), user: models.User = Depends(get_current_user),
):
    queue = _get_queue(project_id, queue_id, db, user)
    pg = Pagination(page, page_size)

    q = db.query(models.Job).filter(models.Job.queue_id == queue.id)
    if status_filter:
        q = q.filter(models.Job.status == status_filter)
    if task_name:
        q = q.filter(models.Job.task_name == task_name)
    if batch_id:
        q = q.filter(models.Job.batch_id == batch_id)

    total = q.count()
    items = q.order_by(models.Job.created_at.desc()).offset(pg.offset).limit(pg.page_size).all()
    return schemas.PaginatedJobs(items=items, total=total, page=pg.page, page_size=pg.page_size)


def _get_job(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session, user: models.User) -> models.Job:
    _get_queue(project_id, queue_id, db, user)
    job = db.get(models.Job, job_id)
    if not job or job.queue_id != queue_id:
        raise HTTPException(404, "Job not found")
    return job


@router.get("/{job_id}", response_model=schemas.JobOut)
def get_job(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    return _get_job(project_id, queue_id, job_id, db, user)


@router.get("/{job_id}/executions", response_model=list[schemas.JobExecutionOut])
def get_job_executions(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    job = _get_job(project_id, queue_id, job_id, db, user)
    return db.query(models.JobExecution).filter(models.JobExecution.job_id == job.id).order_by(models.JobExecution.attempt_number).all()


@router.get("/{job_id}/logs", response_model=list[schemas.JobLogOut])
def get_job_logs(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    job = _get_job(project_id, queue_id, job_id, db, user)
    return db.query(models.JobLog).filter(models.JobLog.job_id == job.id).order_by(models.JobLog.created_at).all()


@router.post("/{job_id}/retry", response_model=schemas.JobOut)
def retry_job_now(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    """Manually force a failed/dead-lettered job back into the queue immediately."""
    job = _get_job(project_id, queue_id, job_id, db, user)
    if job.status not in (models.JobStatus.FAILED, models.JobStatus.DEAD_LETTER, models.JobStatus.SCHEDULED):
        raise HTTPException(409, f"Cannot retry a job in status {job.status}")
    job.status = models.JobStatus.QUEUED
    job.run_at = datetime.now(timezone.utc)
    db.add(models.JobLog(job_id=job.id, level=models.LogLevel.INFO, message=f"Manually retried by {user.email}"))
    db.commit()
    db.refresh(job)
    return job


@router.post("/{job_id}/cancel", response_model=schemas.JobOut)
def cancel_job(project_id: uuid.UUID, queue_id: uuid.UUID, job_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    job = _get_job(project_id, queue_id, job_id, db, user)
    if job.status in (models.JobStatus.COMPLETED, models.JobStatus.RUNNING):
        raise HTTPException(409, f"Cannot cancel a job in status {job.status}")
    job.status = models.JobStatus.CANCELLED
    db.add(models.JobLog(job_id=job.id, level=models.LogLevel.INFO, message=f"Cancelled by {user.email}"))
    db.commit()
    db.refresh(job)
    return job
