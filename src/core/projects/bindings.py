from uuid import UUID

from aiip_kit.errors import DependencyUnavailableError

from src.core.db.uow import UnitOfWork
from src.core.projects.client import CatalogKind, ProjectsClient


async def guard_project(uow: UnitOfWork, project_id: UUID) -> None:
    # Cleanup permanently advances this key. A fresh snapshot would accept a deleted project.
    if not await uow.catalog_guards.unchanged(project_id, "project", {project_id: UUID(int=0)}):
        await uow.rollback()
        raise DependencyUnavailableError("projects")


async def guard_bindings(
    uow: UnitOfWork,
    projects: ProjectsClient,
    project_id: UUID,
    kind: CatalogKind,
    ids: list[UUID],
    authorization: str,
) -> None:
    if not ids:
        await guard_project(uow, project_id)
        return
    snapshot = await uow.catalog_guards.snapshot(project_id, kind, ids)
    await uow.commit()
    await projects.validate(project_id, kind, ids, authorization)
    await guard_project(uow, project_id)
    if not await uow.catalog_guards.unchanged(project_id, kind, snapshot):
        await uow.rollback()
        raise DependencyUnavailableError("projects")
