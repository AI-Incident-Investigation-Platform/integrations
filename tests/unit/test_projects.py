import json
from unittest.mock import AsyncMock, Mock, call
from uuid import UUID, uuid7

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError, PermissionDeniedError
from aiip_kit.messaging.message import MessageV1
from dishka import Provider, Scope, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI

from src.api.catalog.router import router as catalog
from src.api.catalog.service import CatalogService
from src.api.exc.handler import register_error_handlers
from src.api.integrations.router import router as integrations
from src.api.integrations.service import IntegrationService
from src.api.repositories.router import router as repositories
from src.api.repositories.service import RepositoryService
from src.core.config import cfg
from src.core.db.models import Integration
from src.core.db.uow import UnitOfWork
from src.core.projects.bindings import guard_bindings
from src.core.projects.client import ProjectsClient
from src.core.user_auth import JwtUserAuthenticator
from src.worker.cleanup import CleanupWorker


@pytest.mark.asyncio
@pytest.mark.case(id="INT-025")
async def test_catalog_requires_all_services_and_refreshes_after_deletion() -> None:
    project, first, second = uuid7(), uuid7(), uuid7()
    responses = iter([204, 404])

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == f"/internal/v1/projects/{project}/catalog/validate"
        assert request.headers["authorization"] == "Bearer user"
        assert json.loads(request.content) == {"kind": "service", "ids": [str(first), str(second)]}
        return httpx.Response(next(responses))

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = ProjectsClient(http, "https://projects.invalid/")
        await client.validate(project, "service", [first, second], "Bearer user")
        with pytest.raises(ValueError):
            await client.validate(project, "service", [first, second], "Bearer user")


@pytest.mark.asyncio
@pytest.mark.case(id="INT-026")
async def test_environment_guard_order() -> None:
    project, environment = uuid7(), uuid7()
    uow = Mock(spec=UnitOfWork)
    uow.catalog_guards = AsyncMock()
    snapshot = {environment: uuid7()}
    uow.catalog_guards.snapshot.return_value = snapshot
    uow.catalog_guards.unchanged.return_value = True

    def respond(request: httpx.Request) -> httpx.Response:
        assert uow.mock_calls == [
            call.catalog_guards.snapshot(project, "environment", [environment]),
            call.commit(),
        ]
        assert request.url.path == f"/internal/v1/projects/{project}/catalog/validate"
        assert request.headers["authorization"] == "Bearer user"
        assert json.loads(request.content) == {"kind": "environment", "ids": [str(environment)]}
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = ProjectsClient(http, "https://projects.invalid")
        await guard_bindings(uow, client, project, "environment", [environment], "Bearer user")
        assert uow.catalog_guards.unchanged.await_args_list == [
            call(project, "project", {project: UUID(int=0)}),
            call(project, "environment", snapshot),
        ]


@pytest.mark.asyncio
@pytest.mark.case(id="INT-027")
async def test_bad_catalog_fails_closed_but_unlink_needs_no_lookup() -> None:
    project, service = uuid7(), uuid7()
    responses = iter(
        [
            httpx.Response(307, headers={"location": "https://other.invalid"}),
            httpx.Response(200, content=b"bad"),
            httpx.Response(403),
            httpx.Response(503),
        ]
    )

    def respond(request: httpx.Request) -> httpx.Response:
        if response := next(responses, None):
            return response
        raise httpx.ReadTimeout("timeout")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = ProjectsClient(http, "https://projects.invalid")
        for _ in range(5):
            with pytest.raises(DependencyUnavailableError):
                await client.validate(project, "service", [service], "Bearer user")
        uow = Mock(spec=UnitOfWork)
        uow.catalog_guards = AsyncMock()
        uow.catalog_guards.unchanged.return_value = True
        await guard_bindings(uow, client, project, "service", [], "Bearer user")
        assert uow.mock_calls == [
            call.catalog_guards.unchanged(project, "project", {project: UUID(int=0)})
        ]


@pytest.mark.asyncio
@pytest.mark.case(id="INT-029")
async def test_write_routes_reject_foreign_references_before_persisting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, foreign, empty = uuid7(), uuid7(), uuid7()
    origin = "https://app.invalid"
    monkeypatch.setattr(cfg.service, "allowed_origins", frozenset({origin}))

    def assign_id(row: Integration) -> None:
        row.id = uuid7()

    uow = Mock(spec=UnitOfWork)
    uow.integrations = Mock(
        add=Mock(side_effect=assign_id), project_id=AsyncMock(return_value=project)
    )
    uow.catalog_guards = AsyncMock()
    uow.catalog_guards.snapshot.return_value = {foreign: uuid7()}
    uow.catalog_guards.unchanged.side_effect = lambda _, kind, snapshot: kind == "project"
    uow.audit = Mock()
    uow.repositories = Mock(project_id=AsyncMock(return_value=project))
    auth = Mock(spec=JwtUserAuthenticator)
    auth.authenticate.return_value = Principal(user_id=uuid7(), session_id=uuid7())
    status = 404

    def respond(request: httpx.Request) -> httpx.Response:
        if request.headers["authorization"] == "Bearer cookie-user":
            assert request.url.path == f"/internal/v1/projects/{project}/catalog/validate"
            assert json.loads(request.content) == {"kind": "environment", "ids": [str(empty)]}
            return httpx.Response(204)
        assert request.headers["authorization"] == "Bearer user"
        return httpx.Response(status)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        projects = ProjectsClient(http, "https://projects.invalid")
        services = {
            JwtUserAuthenticator: auth,
            IntegrationService: IntegrationService(uow, AsyncMock(), Mock(), Mock(), projects),
            RepositoryService: RepositoryService(uow, AsyncMock(), Mock(), projects),
        }
        provider = Provider(scope=Scope.APP)
        for cls in services:
            provider.from_context(cls)
        container = make_async_container(provider, context=services)
        app = FastAPI()
        register_error_handlers(app)
        app.include_router(integrations)
        app.include_router(repositories)
        setup_dishka(container, app)
        connector = {
            "project_id": str(project),
            "environment_id": str(foreign),
            "type": "loki",
            "name": "logs",
            "config": {"url": "https://example.com"},
        }
        links = {"service_ids": [str(foreign)]}
        repo = dict(links, project_id=str(project), provider="github", full_name="owner/repo")
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="https://integrations.invalid/api/v1/",
                headers={"Authorization": "Bearer user"},
            ) as client:
                for response in (
                    await client.post("integrations", json=connector),
                    await client.post("repositories", json=repo),
                    await client.patch(f"repositories/{uuid7()}", json=links),
                ):
                    assert response.status_code == 422
                    assert response.json()["error"]["code"] == "invalid_request"
                status = 503
                assert (await client.post("integrations", json=connector)).status_code == 503
                uow.catalog_guards.unchanged.assert_not_awaited()
                status = 204
                for response in (
                    await client.post("integrations", json=connector),
                    await client.post("repositories", json=repo),
                    await client.patch(f"repositories/{uuid7()}", json=links),
                ):
                    assert response.status_code == 503
                    assert response.json()["error"]["code"] == "dependency_unavailable"
                assert uow.catalog_guards.unchanged.await_count == 6
                assert uow.commit.await_count == 7
                uow.catalog_guards.unchanged.side_effect = None
                uow.catalog_guards.unchanged.return_value = False
                uow.catalog_guards.unchanged.reset_mock()
                secret = {"credential": "test"}
                late_responses = (
                    await client.post("integrations", json=connector),
                    await client.post("repositories", json=repo),
                    await client.post(
                        "integrations", json=dict(connector, environment_id=None, **secret)
                    ),
                    await client.post("repositories", json=dict(repo, service_ids=[], **secret)),
                    await client.patch(f"integrations/{uuid7()}", json=secret),
                    await client.patch(f"repositories/{uuid7()}", json=secret),
                    await client.patch(f"repositories/{uuid7()}", json={"service_ids": None}),
                    await client.patch(f"repositories/{uuid7()}", json={"service_ids": []}),
                    await client.patch(f"repositories/{uuid7()}", json=links),
                    await client.delete(f"integrations/{uuid7()}"),
                    await client.delete(f"repositories/{uuid7()}"),
                )
                for response in late_responses:
                    assert response.status_code == 503
                    assert response.json()["error"]["code"] == "dependency_unavailable"
                lock = call(project, "project", {project: UUID(int=0)})
                assert uow.catalog_guards.unchanged.await_args_list == [lock] * len(late_responses)
                uow.audit.add.assert_not_called()
                uow.integrations.get.assert_not_called()
                uow.integrations.add.assert_not_called()
                uow.repositories.insert_unique.assert_not_called()
                uow.repositories.get.assert_not_called()
                uow.flush.assert_not_awaited()
                uow.catalog_guards.unchanged.return_value = True
                uow.commit.reset_mock()
                del client.headers["Authorization"]
                client.cookies.set("access_token", "cookie-user")
                connector["environment_id"] = str(empty)
                result = await client.post(
                    "integrations", json=connector, headers={"Origin": origin}
                )
                assert result.status_code == 201
                assert result.json()["environment_id"] == str(empty)
                assert uow.commit.await_count == 2
        finally:
            await container.close()


@pytest.mark.asyncio
@pytest.mark.case(id="INT-030")
async def test_internal_reference_check_requires_manager_and_advances_before_lookup() -> None:
    project, resource = uuid7(), uuid7()
    user = Principal(user_id=uuid7(), session_id=uuid7())
    auth = Mock(spec=JwtUserAuthenticator)
    access = AsyncMock()
    uow = Mock(spec=UnitOfWork)
    uow.catalog_guards = AsyncMock()
    uow.catalog_guards.unchanged.return_value = True
    uow.repositories = AsyncMock()
    uow.integrations = AsyncMock()
    uow.repositories.references_service.return_value = True
    uow.integrations.references_environment.return_value = False
    provider = Provider(scope=Scope.APP)
    provider.from_context(JwtUserAuthenticator)
    provider.from_context(CatalogService)
    container = make_async_container(
        provider, context={JwtUserAuthenticator: auth, CatalogService: CatalogService(uow, access)}
    )
    app = FastAPI()
    register_error_handlers(app)
    app.include_router(catalog)
    setup_dishka(container, app)
    path = f"/internal/v1/projects/{project}/catalog/check-references"
    body = {"kind": "service", "id": str(resource)}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://integrations.invalid"
        ) as client:
            client.cookies.set("access_token", "cookie")
            auth.authenticate.side_effect = NotAuthenticatedError
            assert (await client.post(path, json=body)).status_code == 401
            auth.authenticate.assert_awaited_once_with(None)
            client.headers["authorization"] = "Bearer user"
            auth.authenticate.side_effect = None
            auth.authenticate.return_value = user
            access.require.side_effect = PermissionDeniedError("project.manage")
            assert (await client.post(path, json=body)).status_code == 403
            auth.authenticate.assert_awaited_with("Bearer user")
            access.require.assert_awaited_once_with(user, project, "project.manage")
            access.require.side_effect = None
            assert (await client.post(path, json=dict(body, kind="other"))).status_code == 422
            assert not uow.mock_calls
            for kind, expected, lookup in (
                ("service", True, call.repositories.references_service(project, resource)),
                ("environment", False, call.integrations.references_environment(project, resource)),
            ):
                uow.reset_mock()
                response = await client.post(path, json=dict(body, kind=kind))
                assert response.status_code == 200
                assert response.json() == {"referenced": expected}
                assert uow.mock_calls == [
                    call.catalog_guards.unchanged(project, "project", {project: UUID(int=0)}),
                    call.catalog_guards.advance(project, kind, resource),
                    lookup,
                    call.commit(),
                ]
    finally:
        await container.close()


@pytest.mark.asyncio
@pytest.mark.case(id="INT-031")
async def test_cleanup_locks_project_before_selecting_credential_owners() -> None:
    project = uuid7()
    message = MessageV1.event(
        "project.deleting", "projects", {}, project_id=project, lifecycle_version=1
    )
    uow = Mock(spec=UnitOfWork)
    uow.accept_message.return_value = True
    uow.catalog_guards = AsyncMock()
    uow.credentials = AsyncMock()
    uow.integrations = AsyncMock()
    uow.repositories = AsyncMock()
    uow.audit = AsyncMock()
    await CleanupWorker(uow).handle(message)
    assert uow.mock_calls[:7] == [
        call.accept_message("project.deleting", message),
        call.catalog_guards.advance(project, "project", project),
        call.credentials.delete_project(project),
        call.integrations.delete_project(project),
        call.repositories.delete_project(project),
        call.audit.delete_project(project),
        call.delete_project_messages(project),
    ]
    uow.commit.assert_awaited_once()
