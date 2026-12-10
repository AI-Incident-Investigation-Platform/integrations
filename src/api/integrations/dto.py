from dataclasses import dataclass, field
from uuid import UUID


@dataclass(frozen=True, kw_only=True)
class CreateConnector:
    project_id: UUID
    environment_id: UUID | None
    type: str
    name: str
    config: dict
    credential: str | None = field(repr=False)


@dataclass(frozen=True, kw_only=True)
class UpdateConnector:
    fields: frozenset[str]
    name: str | None
    config: dict | None
    credential: str | None = field(repr=False)
