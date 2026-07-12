import uuid
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.database import get_db
from app.deps import get_current_user
from app import models

router = APIRouter(prefix="/projects/{project_id}/metrics", tags=["metrics"])


@router.get("/overview")
def overview(project_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    queue_ids = [q.id for q in db.query(models.Queue.id).filter(models.Queue.project_id == project_id)]

    def count(status: models.JobStatus) -> int:
        return db.query(func.count(models.Job.id)).filter(models.Job.queue_id.in_(queue_ids), models.Job.status == status).scalar() or 0

    since = datetime.now(timezone.utc) - timedelta(hours=24)
    hourly = (
        db.query(
            func.date_trunc("hour", models.Job.completed_at).label("hour"),
            func.count(models.Job.id).label("count"),
        )
        .filter(models.Job.queue_id.in_(queue_ids), models.Job.status == models.JobStatus.COMPLETED, models.Job.completed_at >= since)
        .group_by("hour")
        .order_by("hour")
        .all()
    )

    workers = db.query(models.Worker).filter(models.Worker.project_id == project_id).all()

    return {
        "queued": count(models.JobStatus.QUEUED),
        "scheduled": count(models.JobStatus.SCHEDULED),
        "running": count(models.JobStatus.RUNNING),
        "completed": count(models.JobStatus.COMPLETED),
        "failed": count(models.JobStatus.FAILED),
        "dead_letter": count(models.JobStatus.DEAD_LETTER),
        "throughput_by_hour": [{"hour": h.isoformat(), "count": c} for h, c in hourly],
        "workers": {
            "total": len(workers),
            "active": len([w for w in workers if w.status == models.WorkerStatus.ACTIVE]),
            "dead": len([w for w in workers if w.status == models.WorkerStatus.DEAD]),
        },
    }
