from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter

from src.api.dependencies import Authorization, User
from src.api.integrations.dto import CreateConnector, UpdateConnector
from src.api.integrations.schemas import (
    HealthCheckView,
    IntegrationPatch,
    IntegrationView,
    IntegrationWrite,
    TestResult,
)
from src.api.integrations.service import IntegrationService

router = APIRouter(prefix="/api/v1", tags=["integrations"], route_class=DishkaRoute)


@router.get("/integration-types")
async def integration_types(user: User) -> list[dict]:
    return [
        {
            "type": kind,
            "config_fields": [{"name": "url", "required": True, "kind": "url"}],
            "needs_credential": kind in {"github", "kubernetes"},
        }
        for kind in (
            "loki",
            "prometheus",
            "tempo",
            "github",
            "kubernetes",
            "healthcheck",
            "deployment",
        )
    ]


@router.post("/integrations", status_code=201)
async def create_integration(
    body: IntegrationWrite,
    user: User,
    authorization: Authorization,
    service: FromDishka[IntegrationService],
) -> IntegrationView:
    result = await service.create_integration(
        user, CreateConnector(**body.model_dump()), authorization
    )
    return IntegrationView.model_validate(result, from_attributes=True)


@router.get("/integrations")
async def list_integrations(
    project_id: UUID,
    user: User,
    service: FromDishka[IntegrationService],
    environment_id: UUID | None = None,
    cursor: str | None = None,
) -> dict:
    items, next_cursor = await service.list_integrations(user, project_id, environment_id, cursor)
    return {
        "items": [IntegrationView.model_validate(item, from_attributes=True) for item in items],
        "next_cursor": next_cursor,
    }


@router.get("/integrations/{id}")
async def get_integration(
    id: UUID, user: User, service: FromDishka[IntegrationService]
) -> IntegrationView:
    result = await service.get_integration(user, id)
    return IntegrationView.model_validate(result, from_attributes=True)


@router.patch("/integrations/{id}")
async def patch_integration(
    id: UUID, body: IntegrationPatch, user: User, service: FromDishka[IntegrationService]
) -> IntegrationView:
    changes = UpdateConnector(fields=frozenset(body.model_fields_set), **body.model_dump())
    result = await service.patch_integration(user, id, changes)
    return IntegrationView.model_validate(result, from_attributes=True)


@router.delete("/integrations/{id}", status_code=204)
async def delete_integration(id: UUID, user: User, service: FromDishka[IntegrationService]) -> None:
    await service.delete_integration(user, id)


@router.post("/integrations/{id}/test")
async def test_integration(
    id: UUID, user: User, service: FromDishka[IntegrationService]
) -> TestResult:
    result = await service.test_integration(user, id)
    return TestResult.model_validate(result, from_attributes=True)


@router.get("/integrations/{id}/checks")
async def checks(
    id: UUID, user: User, service: FromDishka[IntegrationService], cursor: str | None = None
) -> dict:
    items, next_cursor = await service.checks(user, id, cursor)
    return {
        "items": [HealthCheckView.model_validate(item, from_attributes=True) for item in items],
        "next_cursor": next_cursor,
    }
