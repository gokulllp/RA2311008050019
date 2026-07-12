import uuid
from datetime import datetime
from typing import Optional, Any

from pydantic import BaseModel, EmailStr, Field

from app.models import JobStatus, JobType, RetryStrategy, WorkerStatus, ExecutionStatus, UserRole


# ---------------- Auth ----------------

class UserCreate(BaseModel):
    email: EmailStr
    password: str = Field(min_length=8)
    organization_name: str


class UserOut(BaseModel):
    id: uuid.UUID
    email: EmailStr
    role: UserRole
    organization_id: uuid.UUID

    class Config:
        from_attributes = True


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


# ---------------- Project ----------------

class ProjectCreate(BaseModel):
    name: str


class ProjectOut(BaseModel):
    id: uuid.UUID
    name: str
    api_key: str
    created_at: datetime

    class Config:
        from_attributes = True


# ---------------- Retry Policy ----------------

class RetryPolicyCreate(BaseModel):
    name: str
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL
    base_delay_seconds: int = 5
    max_delay_seconds: int = 3600
    max_retries: int = 5


class RetryPolicyOut(RetryPolicyCreate):
    id: uuid.UUID

    class Config:
        from_attributes = True


# ---------------- Queue ----------------

class QueueCreate(BaseModel):
    name: str
    description: Optional[str] = None
    priority: int = 0
    max_concurrency: int = 5
    default_retry_policy_id: Optional[uuid.UUID] = None


class QueueUpdate(BaseModel):
    description: Optional[str] = None
    priority: Optional[int] = None
    max_concurrency: Optional[int] = None
    default_retry_policy_id: Optional[uuid.UUID] = None
    is_paused: Optional[bool] = None


class QueueOut(BaseModel):
    id: uuid.UUID
    project_id: uuid.UUID
    name: str
    description: Optional[str]
    priority: int
    max_concurrency: int
    is_paused: bool
    created_at: datetime

    class Config:
        from_attributes = True


class QueueStats(BaseModel):
    queue_id: uuid.UUID
    queued: int
    scheduled: int
    running: int
    completed: int
    failed: int
    dead_letter: int
    avg_duration_ms: Optional[float]
    throughput_last_hour: int


# ---------------- Job ----------------

class JobCreate(BaseModel):
    task_name: str
    payload: dict[str, Any] = {}
    job_type: JobType = JobType.IMMEDIATE
    priority: int = 0
    run_at: Optional[datetime] = None          # required for DELAYED / SCHEDULED
    cron_expression: Optional[str] = None      # required for RECURRING
    idempotency_key: Optional[str] = None
    retry_policy_id: Optional[uuid.UUID] = None
    max_retries_override: Optional[int] = None
    timeout_seconds: int = 300


class BatchJobCreate(BaseModel):
    jobs: list[JobCreate] = Field(min_length=1, max_length=1000)


class JobOut(BaseModel):
    id: uuid.UUID
    queue_id: uuid.UUID
    job_type: JobType
    task_name: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int
    run_at: datetime
    retry_count: int
    last_error: Optional[str]
    batch_id: Optional[uuid.UUID]
    claimed_by_worker_id: Optional[uuid.UUID]
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class JobExecutionOut(BaseModel):
    id: uuid.UUID
    attempt_number: int
    status: ExecutionStatus
    worker_id: Optional[uuid.UUID]
    started_at: datetime
    finished_at: Optional[datetime]
    duration_ms: Optional[int]
    error_message: Optional[str]

    class Config:
        from_attributes = True


class JobLogOut(BaseModel):
    id: uuid.UUID
    level: str
    message: str
    created_at: datetime

    class Config:
        from_attributes = True


class PaginatedJobs(BaseModel):
    items: list[JobOut]
    total: int
    page: int
    page_size: int


# ---------------- Worker ----------------

class WorkerRegister(BaseModel):
    hostname: str
    pid: int
    queues: list[str]
    concurrency: int = 5


class WorkerHeartbeatIn(BaseModel):
    active_jobs_count: int = 0
    status: Optional[WorkerStatus] = None


class WorkerOut(BaseModel):
    id: uuid.UUID
    hostname: str
    pid: int
    queues: str
    concurrency: int
    status: WorkerStatus
    started_at: datetime
    last_heartbeat_at: datetime

    class Config:
        from_attributes = True


# ---------------- Claim (worker <-> API protocol) ----------------

class ClaimRequest(BaseModel):
    worker_id: uuid.UUID
    queue_names: list[str]
    max_jobs: int = 5


class ClaimedJobOut(JobOut):
    execution_id: uuid.UUID


class JobResultIn(BaseModel):
    execution_id: uuid.UUID
    success: bool
    result: Optional[dict[str, Any]] = None
    error_message: Optional[str] = None


# ---------------- Dead Letter Queue ----------------

class DeadLetterOut(BaseModel):
    id: uuid.UUID
    job_id: uuid.UUID
    queue_id: uuid.UUID
    task_name: str
    payload: dict[str, Any]
    final_error: str
    retry_count_at_failure: int
    failed_at: datetime
    replayed: bool

    class Config:
        from_attributes = True
