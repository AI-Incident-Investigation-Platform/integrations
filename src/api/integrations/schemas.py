from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

IntegrationKind = Literal[
    "loki", "prometheus", "tempo", "github", "kubernetes", "healthcheck", "deployment"
]
Status = Literal["connected", "degraded", "disconnected", "untested"]


class IntegrationWrite(BaseModel):
    project_id: UUID
    environment_id: UUID | None = None
    type: IntegrationKind
    name: str = Field(min_length=1, max_length=160)
    config: dict[str, Any]
    credential: str | None = Field(default=None, repr=False)


class IntegrationPatch(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=160)
    config: dict[str, Any] | None = None
    credential: str | None = Field(default=None, repr=False)


class IntegrationView(BaseModel):
    id: UUID
    project_id: UUID
    environment_id: UUID | None
    type: IntegrationKind
    name: str
    config_public: dict[str, Any]
    status: Status
    last_tested_at: datetime | None


class TestResult(BaseModel):
    status: Literal["connected", "degraded", "disconnected"]
    latency_ms: int | None
    message: str
    tested_at: datetime


class HealthCheckView(BaseModel):
    integration_id: UUID
    checked_at: datetime
    status: Literal["connected", "degraded", "disconnected"]
    latency_ms: int | None
    message: str
