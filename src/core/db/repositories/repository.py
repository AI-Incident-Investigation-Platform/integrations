from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert

from src.core.db.models import Repository
from src.core.db.repositories.base import BaseRepository


class RepositoryRepository(BaseRepository[Repository]):
    model = Repository

    async def insert_unique(self, row: Repository) -> Repository | None:
        statement = (
            insert(Repository)
            .values(
                project_id=row.project_id,
                provider=row.provider,
                full_name=row.full_name,
                default_branch=row.default_branch,
                service_ids=row.service_ids,
                status=row.status,
            )
            .on_conflict_do_nothing(index_elements=["project_id", "provider", "full_name"])
            .returning(Repository)
        )
        return await self._session.scalar(statement)

    async def references_service(self, project_id: UUID, service_id: UUID) -> bool:
        query = select(self.model.id).where(
            self.model.project_id == project_id, self.model.service_ids.contains([str(service_id)])
        )
        return bool(await self._session.scalar(select(query.exists())))

    async def get(self, id: UUID, *, for_update: bool = False) -> Repository | None:
        return await self._session.get(self.model, id, with_for_update=for_update)

    async def project_id(self, id: UUID) -> UUID | None:
        return await self._session.scalar(select(self.model.project_id).where(self.model.id == id))

    async def list_page(self, project_id: UUID, after: UUID | None) -> Sequence[Repository]:
        query = select(self.model).where(self.model.project_id == project_id)
        if after is not None:
            query = query.where(self.model.id > after)
        return (await self._session.scalars(query.order_by(self.model.id).limit(101))).all()

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(delete(self.model).where(self.model.project_id == project_id))
