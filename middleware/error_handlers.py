from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from logger import get_logger
from middleware.request_id import REQUEST_ID_HEADER, get_request_id

logger = get_logger(__name__)


def _get_effective_request_id(request: Request) -> str:
    return getattr(request.state, "request_id", None) or get_request_id()


def _build_request_context(
    request: Request,
    status_code: int | None = None,
) -> dict[str, Any]:
    context: dict[str, Any] = {
        "method": request.method,
        "path": request.url.path,
        "client_host": request.client.host if request.client else None,
        "request_id": _get_effective_request_id(request),
    }
    if request.query_params:
        # JsonFormatter will automatically redact sensitive keys
        context["query_params"] = dict(request.query_params)
    if status_code is not None:
        context["status_code"] = status_code
    return context


def _error_response(
    status_code: int,
    detail: Any,
    request_id: str,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    response_headers = dict(headers) if headers else {}
    response_headers[REQUEST_ID_HEADER] = request_id
    return JSONResponse(
        status_code=status_code,
        content={
            "detail": detail,
            "request_id": request_id,
        },
        headers=response_headers,
    )


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        request_id = _get_effective_request_id(request)
        context = _build_request_context(request, status_code=422)
        context["error_count"] = len(exc.errors())

        # Log error count/locations only — avoid logging raw user input values
        logger.warning("Request validation failed", extra=context)
        return _error_response(
            status_code=422,
            detail=jsonable_encoder(exc.errors()),
            request_id=request_id,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        request_id = _get_effective_request_id(request)
        context = _build_request_context(request, status_code=exc.status_code)

        if exc.status_code >= 500:
            logger.error("HTTP server error response", extra=context)
        else:
            logger.warning("HTTP client error response", extra=context)

        return _error_response(
            status_code=exc.status_code,
            detail=exc.detail,
            request_id=request_id,
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(
        request: Request,
        exc: Exception,
    ) -> JSONResponse:
        request_id = _get_effective_request_id(request)
        context = _build_request_context(request, status_code=500)

        logger.exception("Unhandled application exception", extra=context)
        return _error_response(
            status_code=500,
            detail="Internal server error",
            request_id=request_id,
        )