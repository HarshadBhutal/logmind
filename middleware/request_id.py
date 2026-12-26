import re
from contextvars import ContextVar
from uuid import uuid4

from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_ID_HEADER = "X-Request-ID"
REQUEST_ID_HEADER_BYTES = b"x-request-id"
MAX_REQUEST_ID_LENGTH = 128
_VALID_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._:-]+$")

_request_id_var: ContextVar[str] = ContextVar("request_id", default="-")


def get_request_id() -> str:
    return _request_id_var.get()


def resolve_request_id(raw_value: str | None) -> str:
    """Return a validated incoming request ID, or generate a new UUID4."""
    if raw_value is not None:
        candidate = raw_value.strip()
        if (
            candidate
            and len(candidate) <= MAX_REQUEST_ID_LENGTH
            and _VALID_REQUEST_ID_RE.match(candidate)
        ):
            return candidate
    return str(uuid4())


class RequestIDMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming: str | None = None
        for name, value in scope.get("headers", []):
            if name.lower() == REQUEST_ID_HEADER_BYTES:
                incoming = value.decode("latin-1")
                break

        request_id = resolve_request_id(incoming)
        scope.setdefault("state", {})["request_id"] = request_id
        token = _request_id_var.set(request_id)

        async def send_with_request_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (k, v)
                    for k, v in message.get("headers", [])
                    if k.lower() != REQUEST_ID_HEADER_BYTES
                ]
                headers.append((REQUEST_ID_HEADER_BYTES, request_id.encode("latin-1")))
                message["headers"] = headers
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            _request_id_var.reset(token)