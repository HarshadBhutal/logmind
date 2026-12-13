from pydantic_settings import BaseSettings, SettingsConfigDict
from pathlib import Path

class Settings(BaseSettings):

    APP_NAME: str = "LogMind"
    APP_ENV: str = "development"
    DEBUG: bool = True

    ES_HOST: str = "http://localhost:9200"

    LOG_LEVEL: str = "INFO"

    COLLECTOR_BUFFER_DB_PATH: Path = Path(
        "logs/logmind-buffer.db"
    )

    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=True,
        extra="ignore"
    )

settings = Settings()