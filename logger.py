import json
import logging
import os
import re
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from typing import Any

from config import settings
from middleware.request_id import get_request_id

LOG_DIR = "logs"
LOG_FILE = os.path.join(LOG_DIR, "logmind.log")

os.makedirs(LOG_DIR, exist_ok=True)

_STANDARD_RECORD_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "request_id",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)

_SENSITIVE_KEYS = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "apikey",
        "authorization",
        "cookie",
        "set-cookie",
        "credential",
        "credentials",
        "private_key",
        "client_secret",
    }
)

_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|token|access_token|refresh_token|api_key|apikey|authorization|cookie|private_key|client_secret)"
    r"(\s*[:=]\s*)(['\"]?)([^\s,'\";\}]+)\3"
)

REDACTED = "[REDACTED]"


def _is_sensitive_key(key: str) -> bool:
    normalized = key.lower().replace("-", "_")
    return normalized in _SENSITIVE_KEYS or any(
        marker in normalized
        for marker in ("password", "secret", "token", "api_key", "apikey", "credential", "private_key")
    )


def redact_value(value: Any) -> Any:
    """Recursively redact sensitive keys and secret patterns."""
    if isinstance(value, dict):
        return {
            k: REDACTED if _is_sensitive_key(str(k)) else redact_value(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact_value(item) for item in value]
    if isinstance(value, tuple):
        return [redact_value(item) for item in value]
    if isinstance(value, str):
        sanitized = _BEARER_RE.sub(f"Bearer {REDACTED}", value)
        sanitized = _KV_SECRET_RE.sub(rf"\1\2\3{REDACTED}\3", sanitized)
        return sanitized
    return value


class RequestIDFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        existing = getattr(record, "request_id", None)
        if not existing or existing == "-":
            record.request_id = get_request_id()
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()
        payload: dict[str, Any] = {
            "timestamp": timestamp,
            "severity": record.levelname,
            "module": record.name,
            "request_id": getattr(record, "request_id", "-"),
            "message": redact_value(record.getMessage()),
        }

        extra = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_")
        }
        if extra:
            for key, value in extra.items():
                payload[key] = REDACTED if _is_sensitive_key(key) else redact_value(value)

        if record.exc_info:
            payload["exception"] = redact_value(self.formatException(record.exc_info))
        if record.stack_info:
            payload["stack_info"] = redact_value(self.formatStack(record.stack_info))

        return json.dumps(payload, default=str, ensure_ascii=False)


def _resolve_log_level() -> int:
    level_name = settings.LOG_LEVEL.upper()
    return getattr(logging, level_name, logging.INFO)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)

    # Prevent duplicate handlers
    if logger.handlers:
        return logger

    level = _resolve_log_level()
    logger.setLevel(level)

    formatter = JsonFormatter()
    request_id_filter = RequestIDFilter()

    file_handler = RotatingFileHandler(
        LOG_FILE,
        maxBytes=5 * 1024 * 1024,  # 5 MB
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)
    file_handler.addFilter(request_id_filter)

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(request_id_filter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    logger.propagate = False

    return logger