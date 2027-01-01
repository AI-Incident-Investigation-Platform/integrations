import asyncio
import logging

import httpx
import pytest
from asyncpg.exceptions import DivisionByZeroError, LockNotAvailableError
from fastapi import FastAPI
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.api.exc.handler import register_error_handlers
from src.core.observability import setup_http_observability


@pytest.mark.asyncio
@pytest.mark.case(id="INT-045")
@pytest.mark.parametrize(
    ("failure", "status"),
    [
        (PoolTimeout(), 503),
        (DBAPIError("SELECT FOR UPDATE", None, LockNotAvailableError()), 503),
        (DBAPIError("SELECT FOR UPDATE NOWAIT", None, LockNotAvailableError()), 500),
        (DBAPIError(None, None, LockNotAvailableError()), 500),
        (DBAPIError("SELECT", None, LockNotAvailableError(), connection_invalidated=True), 500),
        (DBAPIError("SELECT", None, DivisionByZeroError()), 500),
    ],
)
async def test_database_failure(failure, status):
    app = FastAPI()
    register_error_handlers(app)
    setup_http_observability(app)

    @app.patch("/write")
    async def write():
        raise failure

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app, raise_app_exceptions=False), base_url="http://test"
    ) as client:
        response = await client.patch("/write")
        assert response.status_code == status
        code = "dependency_unavailable" if status == 503 else "internal_error"
        assert response.json()["error"] == {
            "request_id": response.headers["X-Request-ID"],
            "code": code,
        }


@pytest.mark.asyncio
@pytest.mark.case(id="INT-046")
@pytest.mark.parametrize("cancel", [True, False])
@pytest.mark.parametrize("stage", ["before", "start", "body"])
async def test_interrupted_write(stage, caplog, cancel):
    failure = asyncio.CancelledError() if cancel else RuntimeError("sensitive")
    app = FastAPI()
    setup_http_observability(app)

    @app.patch("/write")
    async def write():
        if stage == "before":
            raise failure

    async def interrupted(scope, receive, send):
        async def cut(message):
            if scope["path"] == "/write" and message["type"] == f"http.response.{stage}":
                raise failure
            await send(message)

        await app(scope, receive, cut)

    caplog.set_level(logging.INFO, logger="src.core.observability")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(interrupted), base_url="http://test"
    ) as client:
        with pytest.raises(type(failure)):
            await client.patch("/write")
        metrics = (await client.get("/metrics")).text
    status = "200" if stage == "body" else "cancelled" if cancel else "500"
    assert f'http_requests_total{{method="PATCH",path="/write",status="{status}"}} 1.0' in metrics
    assert 'http_requests_active{method="PATCH"} 0.0' in metrics
    (record,) = [r for r in caplog.records if r.name == "src.core.observability"]
    assert record.getMessage().startswith(f"PATCH /write {status} ")
    assert ("cancelled" if cancel else "RuntimeError") in record.getMessage()
    assert "sensitive" not in record.getMessage()
