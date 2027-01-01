from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.api.exc.integrations import NotFound
from src.api.repositories.dto import CreateRepository, UpdateRepository
from src.core.db.dto import RepositoryRecord
from src.core.db.models import Credential, Repository
from src.core.db.uow import UnitOfWork
from src.core.projects.bindings import guard_bindings, guard_project
from src.core.projects.client import ProjectsClient
from src.security import CredentialCipher


class RepositoryService:
    def __init__(
        self,
        uow: UnitOfWork,
        access: AccessChecker,
        cipher: CredentialCipher,
        projects: ProjectsClient,
    ) -> None:
        self.uow = uow
        self._access = access
        self._cipher = cipher
        self._projects = projects

    async def _get_project(self, id: UUID) -> UUID:
        project_id = await self.uow.repositories.project_id(id)
        if project_id is None:
            raise NotFound
        await self.uow.rollback()
        return project_id

    async def create_repository(
        self, user: Principal, body: CreateRepository, authorization: str
    ) -> RepositoryRecord:
        await self._access.require(user, body.project_id, "repository.manage")
        await guard_bindings(
            self.uow, self._projects, body.project_id, "service", body.service_ids, authorization
        )
        row = Repository(
            project_id=body.project_id,
            provider=body.provider,
            full_name=body.full_name,
            default_branch=body.default_branch,
            service_ids=[str(value) for value in body.service_ids],
            status="untested",
        )
        created = await self.uow.repositories.insert_unique(row)
        if created is None:
            await self.uow.rollback()
            raise ValueError("Repository already exists")
        if body.credential:
            self._add_credential(created.id, body.credential)
        result = RepositoryRecord.from_orm(created)
        await self.uow.commit()
        return result

    async def list_repositories(
        self, user: Principal, project_id: UUID, cursor: str | None
    ) -> tuple[list[RepositoryRecord], str | None]:
        await self._access.require(user, project_id, "project.read")
        rows = await self.uow.repositories.list_page(project_id, UUID(cursor) if cursor else None)
        page = rows[:100]
        return [RepositoryRecord.from_orm(row) for row in page], (
            str(page[-1].id) if len(rows) > 100 else None
        )

    async def get_repository(self, user: Principal, id: UUID) -> RepositoryRecord:
        await self._access.require(user, await self._get_project(id), "project.read")
        row = await self.uow.repositories.get(id)
        if row is None:
            raise NotFound
        return RepositoryRecord.from_orm(row)

    async def patch_repository(
        self, user: Principal, id: UUID, body: UpdateRepository, authorization: str
    ) -> RepositoryRecord:
        project_id = await self._get_project(id)
        await self._access.require(user, project_id, "repository.manage")
        ids = body.service_ids if "service_ids" in body.fields else None
        await guard_bindings(
            self.uow, self._projects, project_id, "service", ids or [], authorization
        )
        row = await self.uow.repositories.get(id, for_update=True)
        if row is None or row.project_id != project_id:
            raise NotFound
        if "default_branch" in body.fields:
            row.default_branch = body.default_branch or row.default_branch
        if "service_ids" in body.fields:
            row.service_ids = [str(value) for value in (body.service_ids or [])]
        if "credential" in body.fields:
            await self.uow.credentials.delete_for_owner(id)
            if body.credential:
                self._add_credential(id, body.credential)
        await self.uow.flush()
        result = RepositoryRecord.from_orm(row)
        await self.uow.commit()
        return result

    async def delete_repository(self, user: Principal, id: UUID) -> None:
        project_id = await self._get_project(id)
        await self._access.require(user, project_id, "repository.manage")
        await guard_project(self.uow, project_id)
        row = await self.uow.repositories.get(id, for_update=True)
        if row is None or row.project_id != project_id:
            raise NotFound
        await self.uow.credentials.delete_for_owner(id)
        await self.uow.repositories.delete(row)
        await self.uow.commit()

    def _add_credential(self, id: UUID, secret: str) -> None:
        key_id, ciphertext = self._cipher.encrypt(id, secret)
        self.uow.credentials.add(Credential(owner_id=id, key_id=key_id, ciphertext=ciphertext))
