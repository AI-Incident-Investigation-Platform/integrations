from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from src.api.explorer import Explorer
from src.api.router import Authenticate, build_router
from src.api.service import IntegrationService, NotFound
from src.core.observability import setup_http_observability


def error(request: Request, code: str, status: int, **details: str) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    headers = {"X-Request-ID": request_id} if request_id else {}
    return JSONResponse(
        {"error": {"code": code, "request_id": request_id, **details}},
        status_code=status,
        headers=headers,
    )


def create_app(
    service: IntegrationService,
    explorer: Explorer,
    authenticate: Authenticate,
    *,
    allowed_origins: frozenset[str] = frozenset(),
) -> FastAPI:
    app = FastAPI(title="AIIP integrations")
    app.include_router(build_router(service, explorer, authenticate, allowed_origins))
    setup_http_observability(app)

    @app.exception_handler(NotFound)
    @app.exception_handler(ProjectNotFoundError)
    async def missing(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "not_found", 404)

    @app.exception_handler(NotAuthenticatedError)
    async def unauthorized(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "unauthenticated", 401)

    @app.exception_handler(PermissionDeniedError)
    async def forbidden(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "permission_denied", 403)

    @app.exception_handler(DependencyUnavailableError)
    async def unavailable(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "dependency_unavailable", 503)

    @app.exception_handler(ValueError)
    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "invalid_request", 422, message="Некорректный запрос")

    @app.exception_handler(Exception)
    async def internal(request: Request, exc: Exception) -> JSONResponse:
        return error(request, "internal_error", 500)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app
