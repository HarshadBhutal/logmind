import logging
from uuid import UUID

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from logger import RequestIDFilter
from middleware.request_id import (
    MAX_REQUEST_ID_LENGTH,
    REQUEST_ID_HEADER,
    RequestIDMiddleware,
    get_request_id,
)


def _create_test_app():
    test_app = FastAPI()
    test_app.add_middleware(RequestIDMiddleware)

    @test_app.get("/ping")
    async def ping(request: Request):
        return {
            "state_id": request.state.request_id,
            "context_id": get_request_id(),
        }

    return test_app


def test_generates_request_id_when_missing():
    client = TestClient(_create_test_app())
    response = client.get("/ping")

    assert response.status_code == 200
    request_id = response.headers.get(REQUEST_ID_HEADER)
    assert request_id is not None
    UUID(request_id)  # Raises ValueError if not a valid UUID
    assert response.json()["state_id"] == request_id
    assert response.json()["context_id"] == request_id
    assert get_request_id() == "-"


def test_accepts_valid_incoming_request_id():
    client = TestClient(_create_test_app())
    incoming = "req_123:abc.456-xyz"
    response = client.get("/ping", headers={REQUEST_ID_HEADER: f"  {incoming}  "})

    assert response.status_code == 200
    assert response.headers[REQUEST_ID_HEADER] == incoming
    assert response.json()["state_id"] == incoming
    assert response.json()["context_id"] == incoming


@pytest.mark.parametrize(
    "bad_id",
    [
        "",
        "   ",
        "a" * (MAX_REQUEST_ID_LENGTH + 1),
        "bad id with spaces",
        "bad\nlog-injection",
        "bad/slash",
    ],
)
def test_replaces_invalid_incoming_request_id(bad_id):
    client = TestClient(_create_test_app())
    response = client.get("/ping", headers={REQUEST_ID_HEADER: bad_id})

    assert response.status_code == 200
    generated = response.headers[REQUEST_ID_HEADER]
    assert generated != bad_id
    UUID(generated)


def test_log_filter_attaches_request_id():
    log_filter = RequestIDFilter()
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="hello",
        args=(),
        exc_info=None,
    )

    assert log_filter.filter(record) is True
    assert record.request_id == "-"


def test_main_app_sets_request_id_header():
    from main import app

    client = TestClient(app)
    response = client.get("/health", headers={REQUEST_ID_HEADER: "health-check-1"})

    assert response.status_code == 200
    assert response.headers[REQUEST_ID_HEADER] == "health-check-1"