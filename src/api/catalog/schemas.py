from uuid import UUID

from pydantic import BaseModel

from src.core.projects.client import CatalogKind


class ReferenceCheck(BaseModel, extra="forbid"):
    kind: CatalogKind
    id: UUID


class ReferenceResult(BaseModel):
    referenced: bool
