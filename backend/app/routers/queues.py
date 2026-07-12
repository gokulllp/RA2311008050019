import uuid
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.database import get_db
from app.deps import get_current_user
from app.routers.projects import _get_owned_project
from app import models, schemas

router = APIRouter(prefix="/projects/{project_id}/queues", tags=["queues"])
policy_router = APIRouter(prefix="/projects/{project_id}/retry-policies", tags=["retry-policies"])


def _get_queue(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session, user: models.User) -> models.Queue:
    _get_owned_project(project_id, db, user)
    queue = db.get(models.Queue, queue_id)
    if not queue or queue.project_id != project_id:
        raise HTTPException(404, "Queue not found")
    return queue


@router.post("", response_model=schemas.QueueOut, status_code=201)
def create_queue(project_id: uuid.UUID, payload: schemas.QueueCreate, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    _get_owned_project(project_id, db, user)
    if db.query(models.Queue).filter(models.Queue.project_id == project_id, models.Queue.name == payload.name).first():
        raise HTTPException(409, "Queue with this name already exists in project")
    queue = models.Queue(project_id=project_id, **payload.model_dump())
    db.add(queue)
    db.commit()
    db.refresh(queue)
    return queue


@router.get("", response_model=list[schemas.QueueOut])
def list_queues(project_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    _get_owned_project(project_id, db, user)
    return db.query(models.Queue).filter(models.Queue.project_id == project_id).all()


@router.get("/{queue_id}", response_model=schemas.QueueOut)
def get_queue(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    return _get_queue(project_id, queue_id, db, user)


@router.patch("/{queue_id}", response_model=schemas.QueueOut)
def update_queue(project_id: uuid.UUID, queue_id: uuid.UUID, payload: schemas.QueueUpdate, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(queue, field, value)
    db.commit()
    db.refresh(queue)
    return queue


@router.post("/{queue_id}/pause", response_model=schemas.QueueOut)
def pause_queue(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)
    queue.is_paused = True
    db.commit()
    db.refresh(queue)
    return queue


@router.post("/{queue_id}/resume", response_model=schemas.QueueOut)
def resume_queue(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)
    queue.is_paused = False
    db.commit()
    db.refresh(queue)
    return queue


@router.delete("/{queue_id}", status_code=204)
def delete_queue(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)
    db.delete(queue)
    db.commit()


@router.get("/{queue_id}/stats", response_model=schemas.QueueStats)
def queue_stats(project_id: uuid.UUID, queue_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue = _get_queue(project_id, queue_id, db, user)

    def count(status: models.JobStatus) -> int:
        return db.query(func.count(models.Job.id)).filter(models.Job.queue_id == queue.id, models.Job.status == status).scalar()

    since = datetime.now(timezone.utc) - timedelta(hours=1)
    throughput = (
        db.query(func.count(models.Job.id))
        .filter(models.Job.queue_id == queue.id, models.Job.status == models.JobStatus.COMPLETED, models.Job.completed_at >= since)
        .scalar()
    )
    avg_duration = (
        db.query(func.avg(models.JobExecution.duration_ms))
        .join(models.Job, models.Job.id == models.JobExecution.job_id)
        .filter(models.Job.queue_id == queue.id, models.JobExecution.status == models.ExecutionStatus.SUCCEEDED)
        .scalar()
    )

    return schemas.QueueStats(
        queue_id=queue.id,
        queued=count(models.JobStatus.QUEUED),
        scheduled=count(models.JobStatus.SCHEDULED),
        running=count(models.JobStatus.RUNNING),
        completed=count(models.JobStatus.COMPLETED),
        failed=count(models.JobStatus.FAILED),
        dead_letter=count(models.JobStatus.DEAD_LETTER),
        avg_duration_ms=float(avg_duration) if avg_duration else None,
        throughput_last_hour=throughput or 0,
    )


# ---------------- Retry Policies ----------------

@policy_router.post("", response_model=schemas.RetryPolicyOut, status_code=201)
def create_retry_policy(project_id: uuid.UUID, payload: schemas.RetryPolicyCreate, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    _get_owned_project(project_id, db, user)
    policy = models.RetryPolicy(project_id=project_id, **payload.model_dump())
    db.add(policy)
    db.commit()
    db.refresh(policy)
    return policy


@policy_router.get("", response_model=list[schemas.RetryPolicyOut])
def list_retry_policies(project_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    _get_owned_project(project_id, db, user)
    return db.query(models.RetryPolicy).filter(models.RetryPolicy.project_id == project_id).all()
