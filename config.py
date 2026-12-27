from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    APP_NAME: str = "LogMind"
    APP_ENV: str = "development"
    DEBUG: bool = True

    LOG_LEVEL: str = "INFO"

    COLLECTOR_BUFFER_DB_PATH: Path = Path(
        "logs/logmind-buffer.db"
    )
    
    # Elasticsearch connection settings
    ES_HOST: str = "http://localhost:9200"
    ES_REQUEST_TIMEOUT: int = 30
    ES_MAX_RETRIES: int = 3
    ES_CONNECT_MAX_ATTEMPTS: int = 3
    ES_CONNECT_RETRY_DELAY_SECONDS: float = 2.0

    # Elasticsearch index & alias settings
    ES_LOGS_ALIAS: str = "logmind-logs"
    ES_ERROR_PATTERNS_ALIAS: str = "logmind-error-patterns"
    ES_ANOMALIES_ALIAS: str = "logmind-anomalies"
    ES_NUMBER_OF_SHARDS: int = 1
    ES_NUMBER_OF_REPLICAS: int = 0
    ES_REFRESH_INTERVAL: str = "5s"

    # Elasticsearch ILM & retention settings
    ES_ILM_ENABLED: bool = True
    ES_LOGS_ROLLOVER_MAX_AGE: str = "7d"
    ES_LOGS_ROLLOVER_MAX_SIZE: str = "10gb"
    ES_LOGS_RETENTION_DAYS: int = 30
    ES_ERROR_PATTERNS_RETENTION_DAYS: int = 90
    ES_ANOMALIES_RETENTION_DAYS: int = 90

    # Anomaly detection settings
    ANOMALY_WINDOW_MINUTES: int = 5
    ANOMALY_BASELINE_WINDOWS: int = 12
    ANOMALY_BASELINE_METHOD: Literal["mean_std", "median_mad"] = "mean_std"
    ANOMALY_MIN_BASELINE_WINDOWS: int = 3
    ANOMALY_MIN_LOG_VOLUME: int = 10
    ANOMALY_VOLUME_SPIKE_THRESHOLD: float = 3.0
    ANOMALY_VOLUME_DROP_THRESHOLD: float = 2.5
    ANOMALY_ERROR_SPIKE_THRESHOLD: float = 3.0
    ANOMALY_CRITICAL_MIN_COUNT: int = 3
    ANOMALY_SEVERITY_SHIFT_THRESHOLD: float = 0.25
    ANOMALY_SENSITIVITY: float = 1.0
    ANOMALY_DEDUP_COOLDOWN_MINUTES: int = 30
    ANOMALY_BACKGROUND_ENABLED: bool = False
    ANOMALY_BACKGROUND_INTERVAL_SECONDS: int = 300

    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=True,
        extra="ignore"
    )


settings = Settings()