from dataclasses import dataclass, field
from uuid import UUID


@dataclass(frozen=True, kw_only=True)
class CreateRepository:
    project_id: UUID
    provider: str
    full_name: str
    default_branch: str
    service_ids: list[UUID]
    credential: str | None = field(repr=False)


@dataclass(frozen=True, kw_only=True)
class UpdateRepository:
    fields: frozenset[str]
    default_branch: str | None
    service_ids: list[UUID] | None
    credential: str | None = field(repr=False)
