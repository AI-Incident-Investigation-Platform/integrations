from typing import Annotated

from aiip_kit.access.model import Principal
from aiip_kit.errors import NotAuthenticatedError, PermissionDeniedError
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Cookie, Depends, Header, Request

from src.core.config import cfg
from src.core.user_auth import JwtUserAuthenticator


async def user_authorization(
    request: Request,
    authorization: Annotated[str | None, Header()] = None,
    access_token: Annotated[str | None, Cookie()] = None,
) -> str:
    if authorization is None and access_token:
        if (
            request.method in {"POST", "PUT", "PATCH", "DELETE"}
            and request.headers.get("origin") not in cfg.service.allowed_origins
        ):
            raise PermissionDeniedError("integrations.origin")
        authorization = f"Bearer {access_token}"
    if not authorization:
        raise NotAuthenticatedError
    return authorization


Authorization = Annotated[str, Depends(user_authorization)]


@inject
async def current_user(
    authorization: Authorization, authenticator: FromDishka[JwtUserAuthenticator]
) -> Principal:
    return await authenticator.authenticate(authorization)


User = Annotated[Principal, Depends(current_user)]
