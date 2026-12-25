from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter

from src.api.dependencies import Authorization, User
from src.api.repositories.dto import CreateRepository, UpdateRepository
from src.api.repositories.schemas import RepositoryPatch, RepositoryView, RepositoryWrite
from src.api.repositories.service import RepositoryService

router = APIRouter(prefix="/api/v1", tags=["integrations"], route_class=DishkaRoute)


@router.post("/repositories", status_code=201)
async def create_repository(
    body: RepositoryWrite,
    user: User,
    authorization: Authorization,
    service: FromDishka[RepositoryService],
) -> RepositoryView:
    result = await service.create_repository(
        user, CreateRepository(**body.model_dump()), authorization
    )
    return RepositoryView.model_validate(result, from_attributes=True)


@router.get("/repositories")
async def list_repositories(
    project_id: UUID, user: User, service: FromDishka[RepositoryService], cursor: str | None = None
) -> dict:
    items, next_cursor = await service.list_repositories(user, project_id, cursor)
    return {
        "items": [RepositoryView.model_validate(item, from_attributes=True) for item in items],
        "next_cursor": next_cursor,
    }


@router.get("/repositories/{id}")
async def get_repository(
    id: UUID, user: User, service: FromDishka[RepositoryService]
) -> RepositoryView:
    result = await service.get_repository(user, id)
    return RepositoryView.model_validate(result, from_attributes=True)


@router.patch("/repositories/{id}")
async def patch_repository(
    id: UUID,
    body: RepositoryPatch,
    user: User,
    authorization: Authorization,
    service: FromDishka[RepositoryService],
) -> RepositoryView:
    changes = UpdateRepository(fields=frozenset(body.model_fields_set), **body.model_dump())
    result = await service.patch_repository(user, id, changes, authorization)
    return RepositoryView.model_validate(result, from_attributes=True)


@router.delete("/repositories/{id}", status_code=204)
async def delete_repository(id: UUID, user: User, service: FromDishka[RepositoryService]) -> None:
    await service.delete_repository(user, id)
