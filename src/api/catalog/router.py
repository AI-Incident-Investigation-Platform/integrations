from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header

from src.api.catalog.schemas import ReferenceCheck, ReferenceResult
from src.api.catalog.service import CatalogService
from src.core.user_auth import JwtUserAuthenticator

router = APIRouter(prefix="/internal/v1/projects", tags=["catalog"], route_class=DishkaRoute)


@router.post("/{project_id}/catalog/check-references")
async def check_references(
    project_id: UUID,
    body: ReferenceCheck,
    authenticator: FromDishka[JwtUserAuthenticator],
    service: FromDishka[CatalogService],
    authorization: Annotated[str | None, Header()] = None,
) -> ReferenceResult:
    user = await authenticator.authenticate(authorization)
    referenced = await service.check_references(user, project_id, body.kind, body.id)
    return ReferenceResult(referenced=referenced)
