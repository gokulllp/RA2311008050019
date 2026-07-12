"""
Unit tests (test_retry.py, test_cron.py) need no DB and always run.

Integration tests (test_job_claim_concurrency.py, test_api_smoke.py) need a
real Postgres instance, since the atomic claim relies on Postgres-specific
`FOR UPDATE SKIP LOCKED` semantics that SQLite cannot emulate. Point
TEST_DATABASE_URL at a throwaway database (docker-compose already exposes
Postgres on localhost:5432) and they'll run; otherwise they're skipped.

    docker compose up -d postgres
    TEST_DATABASE_URL=postgresql+psycopg2://scheduler:scheduler@localhost:5432/scheduler_test \
        pytest backend/tests -v
"""
import os

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


def _db_available() -> bool:
    if not TEST_DATABASE_URL:
        return False
    try:
        engine = create_engine(TEST_DATABASE_URL)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


requires_db = pytest.mark.skipif(not _db_available(), reason="TEST_DATABASE_URL not set or Postgres unreachable")


@pytest.fixture(scope="session")
def db_engine():
    from app.database import Base
    engine = create_engine(TEST_DATABASE_URL)
    Base.metadata.create_all(bind=engine)
    yield engine
    Base.metadata.drop_all(bind=engine)


@pytest.fixture()
def db_session(db_engine):
    Session = sessionmaker(bind=db_engine)
    session = Session()
    yield session
    session.rollback()
    session.close()
