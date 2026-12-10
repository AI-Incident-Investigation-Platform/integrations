from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.api.exc.integrations import NotFound
from src.api.repositories.dto import CreateRepository, UpdateRepository
from src.core.db.dto import RepositoryRecord
from src.core.db.models import Credential, Repository
from src.core.db.uow import UnitOfWork
from src.security import CredentialCipher


class RepositoryService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker, cipher: CredentialCipher) -> None:
        self._uow = uow
        self._access = access
        self._cipher = cipher

    async def _get_project(self, id: UUID) -> UUID:
        async with self._uow:
            project_id = await self._uow.repositories.project_id(id)
        if project_id is None:
            raise NotFound
        return project_id

    async def create_repository(self, user: Principal, body: CreateRepository) -> RepositoryRecord:
        await self._access.require(user, body.project_id, "repository.manage")
        async with self._uow:
            row = Repository(
                project_id=body.project_id,
                provider=body.provider,
                full_name=body.full_name,
                default_branch=body.default_branch,
                service_ids=[str(value) for value in body.service_ids],
                status="untested",
            )
            self._uow.repositories.add(row)
            await self._uow.flush()
            if body.credential:
                self._add_credential(row.id, body.credential)
            result = RepositoryRecord.from_orm(row)
            await self._uow.commit()
            return result

    async def list_repositories(
        self, user: Principal, project_id: UUID, cursor: str | None
    ) -> tuple[list[RepositoryRecord], str | None]:
        await self._access.require(user, project_id, "project.read")
        async with self._uow:
            rows = await self._uow.repositories.list_page(
                project_id, UUID(cursor) if cursor else None
            )
            page = rows[:100]
            return [RepositoryRecord.from_orm(row) for row in page], (
                str(page[-1].id) if len(rows) > 100 else None
            )

    async def get_repository(self, user: Principal, id: UUID) -> RepositoryRecord:
        await self._access.require(user, await self._get_project(id), "project.read")
        async with self._uow:
            row = await self._uow.repositories.get(id)
            if row is None:
                raise NotFound
            return RepositoryRecord.from_orm(row)

    async def patch_repository(
        self, user: Principal, id: UUID, body: UpdateRepository
    ) -> RepositoryRecord:
        project_id = await self._get_project(id)
        await self._access.require(user, project_id, "repository.manage")
        async with self._uow:
            row = await self._uow.repositories.get(id, for_update=True)
            if row is None or row.project_id != project_id:
                raise NotFound
            if "default_branch" in body.fields:
                row.default_branch = body.default_branch or row.default_branch
            if "service_ids" in body.fields:
                row.service_ids = [str(value) for value in (body.service_ids or [])]
            if "credential" in body.fields:
                await self._uow.credentials.delete_for_owner(id)
                if body.credential:
                    self._add_credential(id, body.credential)
            await self._uow.flush()
            result = RepositoryRecord.from_orm(row)
            await self._uow.commit()
            return result

    async def delete_repository(self, user: Principal, id: UUID) -> None:
        project_id = await self._get_project(id)
        await self._access.require(user, project_id, "repository.manage")
        async with self._uow:
            row = await self._uow.repositories.get(id, for_update=True)
            if row is None or row.project_id != project_id:
                raise NotFound
            await self._uow.credentials.delete_for_owner(id)
            await self._uow.repositories.delete(row)
            await self._uow.commit()

    def _add_credential(self, id: UUID, secret: str) -> None:
        key_id, ciphertext = self._cipher.encrypt(id, secret)
        self._uow.credentials.add(Credential(owner_id=id, key_id=key_id, ciphertext=ciphertext))
