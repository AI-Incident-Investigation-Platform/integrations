from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.core.db.uow import UnitOfWork
from src.core.projects.bindings import guard_project
from src.core.projects.client import CatalogKind


class CatalogService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def check_references(
        self, user: Principal, project_id: UUID, kind: CatalogKind, id: UUID
    ) -> bool:
        await self._access.require(user, project_id, "project.manage")
        await guard_project(self.uow, project_id)
        await self.uow.catalog_guards.advance(project_id, kind, id)
        if kind == "service":
            referenced = await self.uow.repositories.references_service(project_id, id)
        else:
            referenced = await self.uow.integrations.references_environment(project_id, id)
        await self.uow.commit()
        return referenced
