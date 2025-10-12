from pydantic import BaseModel
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Dict, List, Optional
import os

class Settings(BaseSettings):
    ENV: str = "dev"
    STORAGE_ROOT: str = "./var"
    WORKERS: int = 4
    LOG_LEVEL: str = "INFO"
    API_PREFIX: str = "/v1"
    MAX_FILE_MB: int = 30
    MAX_FILES_PER_JOB: int = 25
    MAX_ACTIVE_JOBS: int = 32
    MAX_INFLIGHT_FILES: int = 4
    JOB_STORE_BACKEND: str = "memory"
    REDIS_URL: str = "redis://localhost:6379/0"
    JOB_TTL_SECONDS: int = 7 * 24 * 3600
    JOB_STORE_NAMESPACE: str = "docstream"
    TASK_QUEUE_BACKEND: str = "memory"
    REDIS_QUEUE_KEY: str = "docstream:tasks"
    WORKER_CONCURRENCY: int = 4
    WORKER_POLL_SECONDS: int = 5
    ENABLE_METRICS: bool = True
    METRICS_EXPORTER: str = "console"
    METRICS_INTERVAL_SECONDS: int = 10
    REGION: str = "us-central1"
    ACTIVE_REGIONS: List[str] = ["us-central1"]
    PRIMARY_REGION: str = "us-central1"
    API_KEYS: Dict[str, str] = {"local": "local-dev-key"}
    STORAGE_BACKEND: str = "local"
    S3_BUCKET: Optional[str] = None
    S3_PREFIX: str = "docstream"
    S3_KMS_KEY_ID: Optional[str] = None
    DATABASE_URL: str = "sqlite:///./var/docstream.db"
    RETENTION_DAYS: int = 14
    KAFKA_BOOTSTRAP_SERVERS: Optional[str] = None
    KAFKA_TASK_TOPIC: str = "docstream.tasks"
    KAFKA_CONSUMER_GROUP: str = "docstream-workers"

    model_config = SettingsConfigDict(env_prefix="DOCSTREAM_", env_file=".env", extra="ignore")

settings = Settings()
os.makedirs(settings.STORAGE_ROOT, exist_ok=True)
