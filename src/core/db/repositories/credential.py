from uuid import UUID

from sqlalchemy import delete, or_, select

from src.core.db.models import Credential, Integration, Repository
from src.core.db.repositories.base import BaseRepository


class CredentialRepository(BaseRepository[Credential]):
    model = Credential

    async def get(self, owner_id: UUID) -> Credential | None:
        return await self._session.get(self.model, owner_id)

    async def delete_for_owner(self, owner_id: UUID) -> None:
        await self._session.execute(delete(self.model).where(self.model.owner_id == owner_id))

    async def delete_project(self, project_id: UUID) -> None:
        integration_ids = select(Integration.id).where(Integration.project_id == project_id)
        repository_ids = select(Repository.id).where(Repository.project_id == project_id)
        await self._session.execute(
            delete(self.model).where(
                or_(
                    self.model.owner_id.in_(integration_ids),
                    self.model.owner_id.in_(repository_ids),
                )
            )
        )
