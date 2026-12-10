from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


class RepositoryWrite(BaseModel):
    project_id: UUID
    provider: Literal["github", "gitlab"]
    full_name: str = Field(pattern=r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", max_length=300)
    default_branch: str = Field(default="main", min_length=1, max_length=160)
    service_ids: list[UUID] = Field(default_factory=list, max_length=100)
    credential: str | None = Field(default=None, repr=False)


class RepositoryPatch(BaseModel):
    default_branch: str | None = Field(default=None, min_length=1, max_length=160)
    service_ids: list[UUID] | None = Field(default=None, max_length=100)
    credential: str | None = Field(default=None, repr=False)


class RepositoryView(BaseModel):
    id: UUID
    project_id: UUID
    provider: Literal["github", "gitlab"]
    full_name: str
    default_branch: str
    service_ids: list[UUID]
    status: Literal["connected", "degraded", "disconnected", "untested"]
    created_at: datetime
