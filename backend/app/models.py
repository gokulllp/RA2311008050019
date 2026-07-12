import enum
import uuid

from sqlalchemy import (
    Column, String, Integer, Boolean, ForeignKey, DateTime, Text, Enum as SAEnum,
    UniqueConstraint, Index, func,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import relationship

from app.database import Base


def uuid_pk():
    return Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class UserRole(str, enum.Enum):
    ADMIN = "admin"
    MEMBER = "member"
    VIEWER = "viewer"


class RetryStrategy(str, enum.Enum):
    FIXED = "fixed"
    LINEAR = "linear"
    EXPONENTIAL = "exponential"


class JobStatus(str, enum.Enum):
    SCHEDULED = "scheduled"   # waiting for future run_at (delayed / cron-spawned in advance)
    QUEUED = "queued"         # eligible to be claimed now
    CLAIMED = "claimed"       # picked up by a worker, not yet executing
    RUNNING = "running"       # actively executing
    RETRYING = "retrying"     # failed, waiting for backoff before requeue
    COMPLETED = "completed"
    FAILED = "failed"         # terminal failure for this attempt sequence but not yet DLQ'd
    DEAD_LETTER = "dead_letter"
    CANCELLED = "cancelled"


class JobType(str, enum.Enum):
    IMMEDIATE = "immediate"
    DELAYED = "delayed"
    SCHEDULED = "scheduled"   # one-off, run at a specific future timestamp
    RECURRING = "recurring"   # cron-driven, spawns Job rows
    BATCH = "batch"


class WorkerStatus(str, enum.Enum):
    ACTIVE = "active"
    IDLE = "idle"
    DRAINING = "draining"     # shutting down gracefully, finishing in-flight jobs
    DEAD = "dead"             # missed heartbeat window


class ExecutionStatus(str, enum.Enum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


class LogLevel(str, enum.Enum):
    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


# ---------------------------------------------------------------------------
# Org / Auth
# ---------------------------------------------------------------------------

class Organization(Base):
    __tablename__ = "organizations"

    id = uuid_pk()
    name = Column(String(255), nullable=False, unique=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    users = relationship("User", back_populates="organization", cascade="all, delete-orphan")
    projects = relationship("Project", back_populates="organization", cascade="all, delete-orphan")


class User(Base):
    __tablename__ = "users"

    id = uuid_pk()
    organization_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False)
    email = Column(String(255), nullable=False, unique=True, index=True)
    password_hash = Column(String(255), nullable=False)
    role = Column(SAEnum(UserRole), nullable=False, default=UserRole.MEMBER)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    organization = relationship("Organization", back_populates="users")


class Project(Base):
    __tablename__ = "projects"
    __table_args__ = (UniqueConstraint("organization_id", "name", name="uq_project_org_name"),)

    id = uuid_pk()
    organization_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    api_key = Column(String(64), nullable=False, unique=True, index=True)  # used by workers/service clients
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    organization = relationship("Organization", back_populates="projects")
    queues = relationship("Queue", back_populates="project", cascade="all, delete-orphan")


# ---------------------------------------------------------------------------
# Retry policy (reusable, attachable to a queue and overridable per job)
# ---------------------------------------------------------------------------

class RetryPolicy(Base):
    __tablename__ = "retry_policies"

    id = uuid_pk()
    project_id = Column(UUID(as_uuid=True), ForeignKey("projects.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(100), nullable=False)
    strategy = Column(SAEnum(RetryStrategy), nullable=False, default=RetryStrategy.EXPONENTIAL)
    base_delay_seconds = Column(Integer, nullable=False, default=5)
    max_delay_seconds = Column(Integer, nullable=False, default=3600)
    max_retries = Column(Integer, nullable=False, default=5)

    __table_args__ = (UniqueConstraint("project_id", "name", name="uq_retry_policy_project_name"),)


# ---------------------------------------------------------------------------
# Queue
# ---------------------------------------------------------------------------

class Queue(Base):
    __tablename__ = "queues"
    __table_args__ = (UniqueConstraint("project_id", "name", name="uq_queue_project_name"),)

    id = uuid_pk()
    project_id = Column(UUID(as_uuid=True), ForeignKey("projects.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    description = Column(Text, nullable=True)
    priority = Column(Integer, nullable=False, default=0)          # higher = served first, tie-broken with per-job priority
    max_concurrency = Column(Integer, nullable=False, default=5)   # max jobs RUNNING for this queue at once
    default_retry_policy_id = Column(UUID(as_uuid=True), ForeignKey("retry_policies.id"), nullable=True)
    is_paused = Column(Boolean, nullable=False, default=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

    project = relationship("Project", back_populates="queues")
    default_retry_policy = relationship("RetryPolicy")
    jobs = relationship("Job", back_populates="queue", cascade="all, delete-orphan")


# ---------------------------------------------------------------------------
# Job (the core entity)
# ---------------------------------------------------------------------------

class Job(Base):
    __tablename__ = "jobs"

    id = uuid_pk()
    queue_id = Column(UUID(as_uuid=True), ForeignKey("queues.id", ondelete="CASCADE"), nullable=False)
    job_type = Column(SAEnum(JobType), nullable=False, default=JobType.IMMEDIATE)
    task_name = Column(String(255), nullable=False)   # maps to a handler in the worker registry
    payload = Column(JSONB, nullable=False, default=dict)

    status = Column(SAEnum(JobStatus), nullable=False, default=JobStatus.QUEUED)
    priority = Column(Integer, nullable=False, default=0)  # job-level priority, tie-broken by run_at

    run_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())  # earliest eligible time
    idempotency_key = Column(String(255), nullable=True, index=True)

    # retry bookkeeping
    retry_policy_id = Column(UUID(as_uuid=True), ForeignKey("retry_policies.id"), nullable=True)
    max_retries_override = Column(Integer, nullable=True)
    retry_count = Column(Integer, nullable=False, default=0)
    last_error = Column(Text, nullable=True)

    # cron linkage (recurring jobs are spawned from a ScheduledJob)
    scheduled_job_id = Column(UUID(as_uuid=True), ForeignKey("scheduled_jobs.id", ondelete="SET NULL"), nullable=True)

    # batch grouping
    batch_id = Column(UUID(as_uuid=True), nullable=True, index=True)

    # claim / execution bookkeeping (denormalized for fast dashboard reads;
    # full history lives in job_executions)
    claimed_by_worker_id = Column(UUID(as_uuid=True), ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    claimed_at = Column(DateTime(timezone=True), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    timeout_seconds = Column(Integer, nullable=False, default=300)

    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

    queue = relationship("Queue", back_populates="jobs")
    retry_policy = relationship("RetryPolicy")
    executions = relationship("JobExecution", back_populates="job", cascade="all, delete-orphan")
    logs = relationship("JobLog", back_populates="job", cascade="all, delete-orphan")

    __table_args__ = (
        # The hot path: "give me claimable jobs for queue X ordered by priority/run_at".
        # Partial index keeps it small since only queued rows matter for polling.
        Index("ix_jobs_claim_lookup", "queue_id", "status", "run_at"),
        Index("ix_jobs_status", "status"),
        Index("ix_jobs_idempotency", "queue_id", "idempotency_key"),
    )


class JobExecution(Base):
    """One row per attempt. Preserves full retry history even after the Job row moves on."""
    __tablename__ = "job_executions"

    id = uuid_pk()
    job_id = Column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    worker_id = Column(UUID(as_uuid=True), ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    attempt_number = Column(Integer, nullable=False)
    status = Column(SAEnum(ExecutionStatus), nullable=False, default=ExecutionStatus.RUNNING)
    started_at = Column(DateTime(timezone=True), server_default=func.now())
    finished_at = Column(DateTime(timezone=True), nullable=True)
    duration_ms = Column(Integer, nullable=True)
    error_message = Column(Text, nullable=True)
    result = Column(JSONB, nullable=True)

    job = relationship("Job", back_populates="executions")

    __table_args__ = (
        UniqueConstraint("job_id", "attempt_number", name="uq_execution_job_attempt"),
    )


class JobLog(Base):
    __tablename__ = "job_logs"

    id = uuid_pk()
    job_id = Column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    execution_id = Column(UUID(as_uuid=True), ForeignKey("job_executions.id", ondelete="CASCADE"), nullable=True)
    level = Column(SAEnum(LogLevel), nullable=False, default=LogLevel.INFO)
    message = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    job = relationship("Job", back_populates="logs")


# ---------------------------------------------------------------------------
# Recurring (cron) job templates
# ---------------------------------------------------------------------------

class ScheduledJob(Base):
    """A cron template. The scheduler tick spawns a Job row each time next_run_at elapses."""
    __tablename__ = "scheduled_jobs"

    id = uuid_pk()
    queue_id = Column(UUID(as_uuid=True), ForeignKey("queues.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    task_name = Column(String(255), nullable=False)
    payload = Column(JSONB, nullable=False, default=dict)
    cron_expression = Column(String(100), nullable=False)
    priority = Column(Integer, nullable=False, default=0)
    retry_policy_id = Column(UUID(as_uuid=True), ForeignKey("retry_policies.id"), nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)
    next_run_at = Column(DateTime(timezone=True), nullable=False)
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("ix_scheduled_jobs_due", "is_active", "next_run_at"),
    )


# ---------------------------------------------------------------------------
# Workers
# ---------------------------------------------------------------------------

class Worker(Base):
    __tablename__ = "workers"

    id = uuid_pk()
    project_id = Column(UUID(as_uuid=True), ForeignKey("projects.id", ondelete="CASCADE"), nullable=False, index=True)
    hostname = Column(String(255), nullable=False)
    pid = Column(Integer, nullable=False)
    queues = Column(String(500), nullable=False)  # comma-separated queue names this worker polls
    concurrency = Column(Integer, nullable=False, default=5)
    status = Column(SAEnum(WorkerStatus), nullable=False, default=WorkerStatus.ACTIVE)
    started_at = Column(DateTime(timezone=True), server_default=func.now())
    last_heartbeat_at = Column(DateTime(timezone=True), server_default=func.now())
    stopped_at = Column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        Index("ix_workers_heartbeat", "status", "last_heartbeat_at"),
    )


class WorkerHeartbeat(Base):
    """Time-series heartbeat history, used for worker health charts / audit trail."""
    __tablename__ = "worker_heartbeats"

    id = uuid_pk()
    worker_id = Column(UUID(as_uuid=True), ForeignKey("workers.id", ondelete="CASCADE"), nullable=False, index=True)
    active_jobs_count = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("ix_heartbeats_worker_time", "worker_id", "created_at"),
    )


# ---------------------------------------------------------------------------
# Dead Letter Queue
# ---------------------------------------------------------------------------

class DeadLetterEntry(Base):
    __tablename__ = "dead_letter_queue"

    id = uuid_pk()
    job_id = Column(UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    queue_id = Column(UUID(as_uuid=True), ForeignKey("queues.id", ondelete="CASCADE"), nullable=False, index=True)
    task_name = Column(String(255), nullable=False)
    payload = Column(JSONB, nullable=False)
    final_error = Column(Text, nullable=False)
    retry_count_at_failure = Column(Integer, nullable=False)
    failed_at = Column(DateTime(timezone=True), server_default=func.now())
    replayed = Column(Boolean, nullable=False, default=False)
    replayed_at = Column(DateTime(timezone=True), nullable=True)
