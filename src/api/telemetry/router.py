from datetime import datetime
from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Query

from src.api.dependencies import User
from src.api.telemetry.dto import LogSearch, MetricQuery
from src.api.telemetry.schemas import LogSearchRequest, MetricQueryRequest
from src.api.telemetry.service import TelemetryService

router = APIRouter(prefix="/api/v1/telemetry", tags=["integrations"], route_class=DishkaRoute)


@router.post("/logs/search")
async def logs(body: LogSearchRequest, user: User, service: FromDishka[TelemetryService]) -> dict:
    return await service.logs(user, LogSearch(**body.model_dump()))


@router.post("/metrics/query")
async def metrics(
    body: MetricQueryRequest, user: User, service: FromDishka[TelemetryService]
) -> dict:
    return await service.metrics(user, MetricQuery(**body.model_dump()))


@router.get("/traces")
async def traces(
    project_id: UUID,
    environment_id: UUID,
    service_id: UUID,
    user: User,
    service: FromDishka[TelemetryService],
    start: Annotated[datetime, Query(alias="from")],
    end: Annotated[datetime, Query(alias="to")],
    cursor: str | None = None,
) -> dict:
    return await service.traces(user, project_id, environment_id, service_id, start, end, cursor)


@router.get("/traces/{trace_id}")
async def trace_detail(
    trace_id: str,
    project_id: UUID,
    environment_id: UUID,
    user: User,
    service: FromDishka[TelemetryService],
) -> dict:
    return await service.trace_detail(user, trace_id, project_id, environment_id)
