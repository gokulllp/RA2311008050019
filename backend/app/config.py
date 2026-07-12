from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Central application configuration, loaded from environment variables / .env"""

    database_url: str = "postgresql+psycopg2://scheduler:scheduler@localhost:5432/scheduler"
    jwt_secret: str = "change-me-in-production"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 60 * 24

    # How often (seconds) the in-process scheduler tick promotes scheduled/cron jobs
    scheduler_tick_seconds: float = 2.0

    # A worker is considered dead if no heartbeat received within this window
    worker_heartbeat_timeout_seconds: int = 30

    class Config:
        env_file = ".env"


settings = Settings()
