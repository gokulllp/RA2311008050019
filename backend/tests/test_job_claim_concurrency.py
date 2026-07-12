"""
This is the most important reliability test in the suite: it proves that when
many workers race to claim jobs from the same queue concurrently, every job
is claimed by exactly one worker (no duplicates, no loss), and the queue's
max_concurrency cap is respected.
"""
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

from sqlalchemy.orm import sessionmaker

from app import models
from app.services.job_service import claim_jobs
from tests.conftest import requires_db


@requires_db
def test_concurrent_claims_never_double_assign(db_engine, db_session):
    org = models.Organization(name=f"org-{uuid.uuid4()}")
    db_session.add(org)
    db_session.flush()
    project = models.Project(organization_id=org.id, name="p", api_key=uuid.uuid4().hex)
    db_session.add(project)
    db_session.flush()
    queue = models.Queue(project_id=project.id, name="q", max_concurrency=1000)  # high cap: not the bottleneck here
    db_session.add(queue)
    db_session.flush()

    NUM_JOBS = 50
    for i in range(NUM_JOBS):
        db_session.add(models.Job(queue_id=queue.id, task_name="noop", payload={"i": i}))
    db_session.commit()

    queue_id = queue.id
    Session = sessionmaker(bind=db_engine)

    def worker_claim(_):
        session = Session()
        try:
            worker_id = uuid.uuid4()
            jobs = claim_jobs(session, queue_id, worker_id, max_jobs=5)
            return [j.id for j in jobs]
        finally:
            session.close()

    all_claimed_ids = []
    with ThreadPoolExecutor(max_workers=20) as pool:
        futures = [pool.submit(worker_claim, i) for i in range(20)]  # 20 workers x up to 5 jobs = up to 100 attempts for 50 jobs
        for f in as_completed(futures):
            all_claimed_ids.extend(f.result())

    assert len(all_claimed_ids) == NUM_JOBS, "every job should be claimed exactly once, none lost"
    assert len(set(all_claimed_ids)) == NUM_JOBS, "no job should be claimed by more than one worker"


@requires_db
def test_claim_respects_max_concurrency(db_engine, db_session):
    org = models.Organization(name=f"org-{uuid.uuid4()}")
    db_session.add(org)
    db_session.flush()
    project = models.Project(organization_id=org.id, name="p", api_key=uuid.uuid4().hex)
    db_session.add(project)
    db_session.flush()
    queue = models.Queue(project_id=project.id, name="q", max_concurrency=3)
    db_session.add(queue)
    db_session.flush()

    for i in range(10):
        db_session.add(models.Job(queue_id=queue.id, task_name="noop", payload={}))
    db_session.commit()

    claimed = claim_jobs(db_session, queue.id, uuid.uuid4(), max_jobs=10)
    assert len(claimed) == 3, "claim should be capped at the queue's max_concurrency"
