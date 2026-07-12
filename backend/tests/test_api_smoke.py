import uuid

import pytest
from tests.conftest import requires_db, TEST_DATABASE_URL


@requires_db
@pytest.fixture()
def client(db_engine, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", TEST_DATABASE_URL)
    from fastapi.testclient import TestClient
    from app.main import app
    with TestClient(app) as c:
        yield c


@requires_db
def test_register_login_create_project_queue_job_flow(client):
    email = f"user-{uuid.uuid4()}@example.com"
    r = client.post("/auth/register", json={"email": email, "password": "supersecret1", "organization_name": f"org-{uuid.uuid4()}"})
    assert r.status_code == 201
    token = r.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    r = client.post("/projects", json={"name": "demo"}, headers=headers)
    assert r.status_code == 201
    project = r.json()

    r = client.post(f"/projects/{project['id']}/queues", json={"name": "default", "max_concurrency": 5}, headers=headers)
    assert r.status_code == 201
    queue = r.json()

    r = client.post(
        f"/projects/{project['id']}/queues/{queue['id']}/jobs",
        json={"task_name": "noop", "payload": {"hello": "world"}},
        headers=headers,
    )
    assert r.status_code == 201
    job = r.json()
    assert job["status"] == "queued"

    r = client.get(f"/projects/{project['id']}/queues/{queue['id']}/jobs", headers=headers)
    assert r.status_code == 200
    assert r.json()["total"] == 1
