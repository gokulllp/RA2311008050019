import uuid

from app import models
from app.services.job_service import claim_jobs, fail_job, complete_job, get_running_execution
from tests.conftest import requires_db


def _setup_project_queue(db_session, max_retries=2):
    org = models.Organization(name=f"org-{uuid.uuid4()}")
    db_session.add(org)
    db_session.flush()
    project = models.Project(organization_id=org.id, name="p", api_key=uuid.uuid4().hex)
    db_session.add(project)
    db_session.flush()
    policy = models.RetryPolicy(project_id=project.id, name="fast", strategy=models.RetryStrategy.FIXED,
                                 base_delay_seconds=0, max_delay_seconds=60, max_retries=max_retries)
    db_session.add(policy)
    db_session.flush()
    queue = models.Queue(project_id=project.id, name="q", max_concurrency=10, default_retry_policy_id=policy.id)
    db_session.add(queue)
    db_session.commit()
    return queue


@requires_db
def test_job_moves_to_dead_letter_after_exhausting_retries(db_engine, db_session):
    queue = _setup_project_queue(db_session, max_retries=2)
    job = models.Job(queue_id=queue.id, task_name="flaky", payload={})
    db_session.add(job)
    db_session.commit()

    worker_id = uuid.uuid4()
    for attempt in range(1, 4):  # 3 attempts against max_retries=2 -> should DLQ on the 3rd
        claimed = claim_jobs(db_session, queue.id, worker_id, max_jobs=1)
        assert len(claimed) == 1, f"job should be claimable before attempt {attempt}"
        job = claimed[0]
        execution = get_running_execution(db_session, job.id)
        job = fail_job(db_session, job, execution, f"failure #{attempt}")

    assert job.status == models.JobStatus.DEAD_LETTER
    assert job.retry_count == 3
    dlq_entries = db_session.query(models.DeadLetterEntry).filter(models.DeadLetterEntry.job_id == job.id).all()
    assert len(dlq_entries) == 1


@requires_db
def test_job_completes_successfully(db_engine, db_session):
    queue = _setup_project_queue(db_session)
    job = models.Job(queue_id=queue.id, task_name="noop", payload={})
    db_session.add(job)
    db_session.commit()

    claimed = claim_jobs(db_session, queue.id, uuid.uuid4(), max_jobs=1)
    job = claimed[0]
    execution = get_running_execution(db_session, job.id)
    job = complete_job(db_session, job, execution, {"ok": True})

    assert job.status == models.JobStatus.COMPLETED
    assert job.completed_at is not None
