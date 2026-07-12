import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from app.database import get_db
from app.deps import get_project_by_api_key, get_current_user
from app.services import job_service
from app import models, schemas

router = APIRouter(prefix="/workers", tags=["workers"])
dlq_router = APIRouter(prefix="/projects/{project_id}/dead-letter", tags=["dead-letter-queue"])


# ---------------- Worker lifecycle (project API key auth) ----------------

@router.post("/register", response_model=schemas.WorkerOut, status_code=201)
def register_worker(payload: schemas.WorkerRegister, db: Session = Depends(get_db),
                     project: models.Project = Depends(get_project_by_api_key)):
    worker = models.Worker(
        project_id=project.id, hostname=payload.hostname, pid=payload.pid,
        queues=",".join(payload.queues), concurrency=payload.concurrency,
        status=models.WorkerStatus.ACTIVE,
    )
    db.add(worker)
    db.commit()
    db.refresh(worker)
    return worker


@router.post("/{worker_id}/heartbeat", response_model=schemas.WorkerOut)
def heartbeat(worker_id: uuid.UUID, payload: schemas.WorkerHeartbeatIn, db: Session = Depends(get_db),
              project: models.Project = Depends(get_project_by_api_key)):
    worker = db.get(models.Worker, worker_id)
    if not worker or worker.project_id != project.id:
        raise HTTPException(404, "Worker not found")
    worker.last_heartbeat_at = datetime.now(timezone.utc)
    worker.status = payload.status or models.WorkerStatus.ACTIVE
    db.add(models.WorkerHeartbeat(worker_id=worker.id, active_jobs_count=payload.active_jobs_count))
    db.commit()
    db.refresh(worker)
    return worker


@router.post("/{worker_id}/shutdown", status_code=204)
def shutdown_worker(worker_id: uuid.UUID, db: Session = Depends(get_db), project: models.Project = Depends(get_project_by_api_key)):
    worker = db.get(models.Worker, worker_id)
    if not worker or worker.project_id != project.id:
        raise HTTPException(404, "Worker not found")
    worker.status = models.WorkerStatus.DEAD
    worker.stopped_at = datetime.now(timezone.utc)
    db.commit()


@router.get("", response_model=list[schemas.WorkerOut])
def list_workers(db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    project_ids = [p.id for p in db.query(models.Project).filter(models.Project.organization_id == user.organization_id)]
    return db.query(models.Worker).filter(models.Worker.project_id.in_(project_ids)).order_by(models.Worker.started_at.desc()).all()


# ---------------- Claim / result protocol ----------------

@router.post("/claim", response_model=list[schemas.ClaimedJobOut])
def claim(payload: schemas.ClaimRequest, db: Session = Depends(get_db), project: models.Project = Depends(get_project_by_api_key)):
    """Atomically claims jobs across the requested queues (round-robin by queue),
    up to max_jobs total. See job_service.claim_jobs for the concurrency guarantee."""
    queues = (
        db.query(models.Queue)
        .filter(models.Queue.project_id == project.id, models.Queue.name.in_(payload.queue_names))
        .order_by(models.Queue.priority.desc())
        .all()
    )
    claimed: list[models.Job] = []
    remaining = payload.max_jobs
    for queue in queues:
        if remaining <= 0:
            break
        jobs = job_service.claim_jobs(db, queue.id, payload.worker_id, remaining)
        claimed.extend(jobs)
        remaining -= len(jobs)

    out = []
    for job in claimed:
        execution = job_service.get_running_execution(db, job.id)
        # execution_id is a required field on ClaimedJobOut but isn't a column on Job,
        # so it must be present on the object *before* model_validate(from_attributes=True)
        # reads it via getattr -- setting it after validation would be too late and raise.
        job.execution_id = execution.id
        out.append(schemas.ClaimedJobOut.model_validate(job))
    return out


@router.post("/result", response_model=schemas.JobOut)
def report_result(payload: schemas.JobResultIn, db: Session = Depends(get_db), project: models.Project = Depends(get_project_by_api_key)):
    execution = db.get(models.JobExecution, payload.execution_id)
    if not execution:
        raise HTTPException(404, "Execution not found")
    job = db.get(models.Job, execution.job_id)
    if not job or job.queue.project_id != project.id:
        raise HTTPException(404, "Job not found")
    if execution.status != models.ExecutionStatus.RUNNING:
        raise HTTPException(409, "Execution already finalized")

    if payload.success:
        return job_service.complete_job(db, job, execution, payload.result)
    else:
        return job_service.fail_job(db, job, execution, payload.error_message or "Unknown error")


# ---------------- Dead Letter Queue ----------------

@dlq_router.get("", response_model=list[schemas.DeadLetterOut])
def list_dlq(project_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    return (
        db.query(models.DeadLetterEntry)
        .join(models.Queue, models.Queue.id == models.DeadLetterEntry.queue_id)
        .filter(models.Queue.project_id == project_id)
        .order_by(models.DeadLetterEntry.failed_at.desc())
        .all()
    )


@dlq_router.post("/{entry_id}/replay", response_model=schemas.JobOut)
def replay_dlq_entry(project_id: uuid.UUID, entry_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    entry = db.get(models.DeadLetterEntry, entry_id)
    if not entry:
        raise HTTPException(404, "DLQ entry not found")
    return job_service.replay_dead_letter(db, entry)
