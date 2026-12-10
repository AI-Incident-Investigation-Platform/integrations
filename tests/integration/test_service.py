import os
from types import SimpleNamespace
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.model import Principal
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.integrations.dto import CreateConnector
from src.api.integrations.service import IntegrationService
from src.core.connectors.health import ConnectorHealthService
from src.core.db.models import HealthCheck, Integration, outbox
from src.core.db.uow import UnitOfWork
from src.security import CredentialCipher


@pytest.mark.asyncio
@pytest.mark.case(id="INT-004")
async def test_connector_health_check_persists_status_and_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, environment_id = uuid7(), uuid7()
    cipher = CredentialCipher({"v1": bytes(range(32))}, "v1")

    class Access:
        async def require(self, user: object, project: object, permission: str) -> object:
            assert not session.in_transaction()
            return SimpleNamespace(lifecycle_version=1)

    async def public_url(value: str) -> str:
        return value

    monkeypatch.setattr("src.core.connectors.health.resolve_public_url", public_url)

    def respond(request: httpx.Request) -> httpx.Response:
        assert not session.in_transaction()
        assert request.headers["Authorization"] == "Bearer test-token"
        assert request.url.path == "/ready"
        return httpx.Response(200)

    try:
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
            sessions() as session,
        ):
            uow = UnitOfWork(session)
            health = ConnectorHealthService(uow, cipher, client)
            service = IntegrationService(uow, Access(), cipher, health)  # type: ignore[arg-type]
            user = Principal(user_id=uuid7(), session_id=uuid7())
            created = await service.create_integration(
                user,
                CreateConnector(
                    project_id=project_id,
                    environment_id=environment_id,
                    type="loki",
                    name="logs",
                    config={"url": "https://example.com"},
                    credential="test-token",
                ),
            )
            assert created.status == "untested"
            assert "test-token" not in repr(created)
            result = await service.test_integration(user, created.id)
            assert result.status == "connected"
            async with sessions() as session:
                connector = await session.get(Integration, created.id)
                assert connector is not None and connector.status == "connected"
                checks = (
                    await session.scalars(
                        select(HealthCheck).where(HealthCheck.integration_id == created.id)
                    )
                ).all()
                assert len(checks) == 1
                bodies = (
                    (
                        await session.execute(
                            select(outbox.c.body).where(
                                outbox.c.body["project_id"].astext == str(project_id)
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert [body["type"] for body in bodies] == [
                    "integration.changed",
                    "integration.health_changed",
                ]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INT-005")
async def test_connector_list_pages_without_repeating_rows() -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id = uuid7()

    class Access:
        async def require(self, user: object, project: object, permission: str) -> object:
            return SimpleNamespace(lifecycle_version=1)

    try:
        async with sessions.begin() as session:
            session.add_all(
                [
                    Integration(
                        project_id=project_id,
                        type="loki",
                        name=str(index),
                        config_public={"url": "https://example.com"},
                    )
                    for index in range(101)
                ]
            )
        async with httpx.AsyncClient() as client, sessions() as session:
            uow = UnitOfWork(session)
            cipher = CredentialCipher({"v1": bytes(range(32))}, "v1")
            service = IntegrationService(
                uow,
                Access(),  # type: ignore[arg-type]
                cipher,
                ConnectorHealthService(uow, cipher, client),
            )
            first, cursor = await service.list_integrations(None, project_id, None, None)  # type: ignore[arg-type]
            assert len(first) == 100
            assert cursor is not None
            second, next_cursor = await service.list_integrations(
                None,  # type: ignore[arg-type]
                project_id,
                None,
                cursor,
            )
            assert len(second) == 1
            assert next_cursor is None
            assert {item.id for item in first}.isdisjoint(item.id for item in second)
    finally:
        await engine.dispose()
