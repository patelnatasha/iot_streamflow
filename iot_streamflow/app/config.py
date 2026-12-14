import os
from dataclasses import dataclass
from dotenv import load_dotenv
load_dotenv()

@dataclass(frozen=True)
class Settings:
    kafka: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic: str = os.getenv("KAFKA_TOPIC", "iot.telemetry.raw")
    dlq: str = os.getenv("KAFKA_DLQ_TOPIC", "iot.telemetry.dlq")
    group: str = os.getenv("KAFKA_GROUP_ID", "iot-streamflow-consumer")
    pg_host: str = os.getenv("POSTGRES_HOST", "localhost")
    pg_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    pg_db: str = os.getenv("POSTGRES_DB", "iot_warehouse")
    pg_user: str = os.getenv("POSTGRES_USER", "streamflow")
    pg_password: str = os.getenv("POSTGRES_PASSWORD", "streamflow_dev")
    poll_seconds: int = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))
    batch_size: int = int(os.getenv("BATCH_SIZE", "25"))
    flush_seconds: int = int(os.getenv("BATCH_FLUSH_SECONDS", "5"))
    timeout: int = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "15"))
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
settings = Settings()
