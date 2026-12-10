from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


class LogSearchRequest(BaseModel):
    project_id: UUID
    environment_id: UUID
    service_ids: list[UUID] = Field(default_factory=list, max_length=20)
    start: datetime = Field(alias="from")
    end: datetime = Field(alias="to")
    query: str = Field(max_length=2000)
    limit: int = Field(default=100, ge=1, le=200)
    cursor: str | None = None


class MetricQueryRequest(BaseModel):
    project_id: UUID
    environment_id: UUID
    start: datetime = Field(alias="from")
    end: datetime = Field(alias="to")
    step_seconds: int = Field(ge=10, le=3600)
    query_id: Literal[
        "http_5xx_rate",
        "http_p95_latency",
        "http_request_rate",
        "db_pool_checked_out",
        "db_pool_timeouts",
        "pod_restarts",
        "service_up",
    ]
    service_ids: list[UUID] = Field(max_length=20)
