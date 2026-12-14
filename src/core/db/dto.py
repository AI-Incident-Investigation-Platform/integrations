from dataclasses import dataclass, field, fields
from datetime import datetime
from typing import Self
from uuid import UUID


@dataclass(frozen=True)
class BaseDTO:
    @classmethod
    def from_orm(cls, row: object) -> Self:
        return cls(**{field.name: getattr(row, field.name) for field in fields(cls)})


@dataclass(frozen=True)
class Connector(BaseDTO):
    id: UUID
    project_id: UUID
    environment_id: UUID | None
    type: str
    name: str
    config_public: dict
    status: str
    last_tested_at: datetime | None


@dataclass(frozen=True)
class TelemetrySource(BaseDTO):
    id: UUID
    project_id: UUID
    environment_id: UUID
    config_public: dict
    key_id: str | None
    ciphertext: bytes | None = field(repr=False)


@dataclass(frozen=True)
class CheckRecord(BaseDTO):
    integration_id: UUID
    checked_at: datetime
    status: str
    latency_ms: int | None
    message: str


@dataclass(frozen=True)
class RepositoryRecord(BaseDTO):
    id: UUID
    project_id: UUID
    provider: str
    full_name: str
    default_branch: str
    service_ids: list[str]
    status: str
    created_at: datetime
