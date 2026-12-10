from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True, kw_only=True)
class LogSearch:
    project_id: UUID
    environment_id: UUID
    service_ids: list[UUID]
    start: datetime
    end: datetime
    query: str
    limit: int
    cursor: str | None


@dataclass(frozen=True, kw_only=True)
class MetricQuery:
    project_id: UUID
    environment_id: UUID
    service_ids: list[UUID]
    start: datetime
    end: datetime
    step_seconds: int
    query_id: str
