import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid7

import httpx
import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.telemetry.dto import LogSearch
from src.api.telemetry.service import TelemetryService
from src.core.db.models import Credential, Integration
from src.core.db.uow import UnitOfWork
from src.core.telemetry.client import TelemetryClient
from src.security import CredentialCipher


@pytest.mark.asyncio
@pytest.mark.case(id="INT-003")
async def test_explorer_sends_encrypted_connector_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    project_id, environment_id, service_id, connector_id = uuid7(), uuid7(), uuid7(), uuid7()
    cipher = CredentialCipher({"v1": bytes(range(32))}, "v1")
    key_id, ciphertext = cipher.encrypt(connector_id, "test-token")
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    class Access:
        async def require(self, user: object, project: object, permission: str) -> object:
            return SimpleNamespace(lifecycle_version=1)

    async def public_url(value: str) -> str:
        return value

    monkeypatch.setattr("src.api.telemetry.service.resolve_public_url", public_url)

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer test-token"
        return httpx.Response(200, json={"data": {"result": []}})

    try:
        async with sessions.begin() as session:
            session.add(
                Integration(
                    id=connector_id,
                    project_id=project_id,
                    environment_id=environment_id,
                    type="loki",
                    name="logs",
                    config_public={"url": "https://example.com"},
                    status="connected",
                )
            )
            session.add(Credential(owner_id=connector_id, key_id=key_id, ciphertext=ciphertext))
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
            sessions() as session,
        ):
            explorer = TelemetryService(
                UnitOfWork(session),
                Access(),  # type: ignore[arg-type]
                TelemetryClient(client),
                cipher,
            )
            now = datetime.now(UTC)
            result = await explorer.logs(
                None,  # type: ignore[arg-type]
                LogSearch(
                    project_id=project_id,
                    environment_id=environment_id,
                    service_ids=[service_id],
                    start=now - timedelta(minutes=1),
                    end=now,
                    query="error",
                    limit=100,
                    cursor=None,
                ),
            )
            assert result["items"] == []
    finally:
        await engine.dispose()
