import asyncio
import json
import os
from types import SimpleNamespace
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.catalog.service import CatalogService
from src.api.integrations.dto import CreateConnector, UpdateConnector
from src.api.integrations.service import IntegrationService
from src.api.repositories.dto import CreateRepository, UpdateRepository
from src.api.repositories.service import RepositoryService
from src.core.connectors.health import ConnectorHealthService
from src.core.db.models import AuditEvent, Credential, HealthCheck, Integration, outbox
from src.core.db.uow import UnitOfWork
from src.core.projects.client import ProjectsClient
from src.security import CredentialCipher


def projects(client: httpx.AsyncClient) -> ProjectsClient:
    return ProjectsClient(client, "https://projects.invalid")


@pytest.mark.asyncio
@pytest.mark.case(id="INT-041")
async def test_rotation_during_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    cipher = CredentialCipher({"v1": bytes(range(32))}, "v1")
    project, owner = uuid7(), uuid7()
    entered, release = asyncio.Event(), asyncio.Event()

    async def public_url(value: str) -> str:
        return value

    async def respond(request: httpx.Request) -> httpx.Response:
        assert not session.in_transaction()
        entered.set()
        await release.wait()
        return httpx.Response(200)

    monkeypatch.setattr("src.core.connectors.health.resolve_public_url", public_url)
    try:
        async with (
            sessions() as session,
            httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
            asyncio.timeout(10),
        ):
            session.add(
                Integration(
                    id=owner,
                    project_id=project,
                    type="loki",
                    name="logs",
                    config_public={"url": "https://example.invalid"},
                )
            )
            await session.commit()
            health = ConnectorHealthService(UnitOfWork(session), cipher, client)
            task = asyncio.create_task(health.check(owner))
            await entered.wait()
            async with sessions.begin() as writer:
                key_id, value = cipher.encrypt(owner, "replacement")
                writer.add(Credential(owner_id=owner, key_id=key_id, ciphertext=value))
            release.set()
            with pytest.raises(DependencyUnavailableError):
                await task
            async with sessions() as reader:
                row = await reader.get(Integration, owner)
                assert row is not None and row.status == "untested"
                assert not await reader.scalar(
                    select(HealthCheck).where(HealthCheck.integration_id == owner)
                )
                assert not await reader.scalar(
                    select(outbox).where(outbox.c.body["project_id"].astext == str(project))
                )
            assert (await health.check(owner)).status == "connected"
    finally:
        await engine.dispose()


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
        if request.url.host == "projects.invalid":
            assert request.headers["Authorization"] == "Bearer user"
            assert request.url.path == f"/internal/v1/projects/{project_id}/catalog/validate"
            assert json.loads(request.content) == {
                "kind": "environment",
                "ids": [str(environment_id)],
            }
            return httpx.Response(204)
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
            service = IntegrationService(
                uow,
                Access(),  # type: ignore[arg-type]
                cipher,
                health,
                projects(client),
            )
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
                "Bearer user",
            )
            assert created.status == "untested"
            catalog = CatalogService(uow, Access())  # type: ignore[arg-type]
            assert await catalog.check_references(user, project_id, "environment", environment_id)
            assert not await catalog.check_references(user, uuid7(), "environment", environment_id)
            assert "test-token" not in repr(created)
            result = await service.test_integration(user, created.id)
            assert result.status == "connected"
            await service.patch_integration(
                user,
                created.id,
                UpdateConnector(
                    fields=frozenset({"name"}), name="renamed", config=None, credential=None
                ),
            )
            async with sessions() as reader:
                connector = await reader.get(Integration, created.id)
                assert connector is not None and connector.status == "connected"
                checks = (
                    await reader.scalars(
                        select(HealthCheck).where(HealthCheck.integration_id == created.id)
                    )
                ).all()
                assert len(checks) == 1
            await service.delete_integration(user, created.id)
            assert not await catalog.check_references(
                user, project_id, "environment", environment_id
            )
            async with sessions() as session:
                actions = (
                    await session.scalars(
                        select(AuditEvent.action).where(AuditEvent.resource_id == created.id)
                    )
                ).all()
                assert {"integration.created", "integration.updated", "integration.deleted"} <= set(
                    actions
                )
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
                assert [body["type"] for body in bodies] == ["integration.health_changed"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INT-028")
async def test_repository_bindings_validate_before_writes_and_allow_repair() -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, service_id = uuid7(), uuid7()
    user = Principal(user_id=uuid7(), session_id=uuid7())
    available = False
    concurrent_check = False

    class Access:
        async def require(self, user: object, project: object, permission: str) -> None:
            assert project == project_id and permission in {"repository.manage", "project.manage"}
            assert not session.in_transaction()

    async def respond(request: httpx.Request) -> httpx.Response:
        assert not session.in_transaction()
        assert request.headers["Authorization"] == "Bearer user"
        assert request.url.path == f"/internal/v1/projects/{project_id}/catalog/validate"
        assert json.loads(request.content) == {"kind": "service", "ids": [str(service_id)]}
        if concurrent_check:
            async with sessions() as other:
                check = CatalogService(UnitOfWork(other), Access())  # type: ignore[arg-type]
                assert not await check.check_references(user, project_id, "service", service_id)
        return httpx.Response(204 if available else 404)

    try:
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http,
            sessions() as session,
        ):
            service = RepositoryService(
                UnitOfWork(session),
                Access(),  # type: ignore[arg-type]
                CredentialCipher({"v1": bytes(range(32))}, "v1"),
                projects(http),
            )
            body = CreateRepository(
                project_id=project_id,
                provider="github",
                full_name="owner/repo",
                default_branch="main",
                service_ids=[service_id],
                credential=None,
            )
            with pytest.raises(ValueError):
                await service.create_repository(user, body, "Bearer user")
            available = True
            concurrent_check = True
            with pytest.raises(DependencyUnavailableError):
                await service.create_repository(user, body, "Bearer user")
            concurrent_check = False
            created = await service.create_repository(user, body, "Bearer user")
            with pytest.raises(ValueError, match="already exists"):
                await service.create_repository(user, body, "Bearer user")
            assert not session.in_transaction()
            check = CatalogService(UnitOfWork(session), Access())  # type: ignore[arg-type]
            assert await check.check_references(user, project_id, "service", service_id)
            available = False
            with pytest.raises(ValueError):
                await service.patch_repository(
                    user,
                    created.id,
                    UpdateRepository(
                        fields=frozenset({"service_ids", "default_branch"}),
                        default_branch="other",
                        service_ids=[service_id],
                        credential=None,
                    ),
                    "Bearer user",
                )
            repaired = await service.patch_repository(
                user,
                created.id,
                UpdateRepository(
                    fields=frozenset({"service_ids"}),
                    default_branch=None,
                    service_ids=[],
                    credential=None,
                ),
                "Bearer user",
            )
            assert repaired.default_branch == "main" and repaired.service_ids == []
            assert not await check.check_references(user, project_id, "service", service_id)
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
                projects(client),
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
