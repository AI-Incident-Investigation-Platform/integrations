from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import Select, delete, func, select

from src.core.db.dto import TelemetrySource
from src.core.db.models import Credential, Integration
from src.core.db.repositories.base import BaseRepository


class IntegrationRepository(BaseRepository[Integration]):
    model = Integration

    async def probe_target(
        self, id: UUID, *, for_update: bool = False
    ) -> tuple[Integration, Credential | None] | None:
        query = (
            select(Integration, Credential)
            .outerjoin(Credential, Credential.owner_id == Integration.id)
            .where(Integration.id == id)
        )
        if for_update:
            query = query.with_for_update(of=Integration).execution_options(populate_existing=True)
        result = (await self._session.execute(query)).one_or_none()
        return (result[0], result[1]) if result is not None else None

    async def references_environment(self, project_id: UUID, environment_id: UUID) -> bool:
        query = select(self.model.id).where(
            self.model.project_id == project_id, self.model.environment_id == environment_id
        )
        return bool(await self._session.scalar(select(query.exists())))

    async def get(self, id: UUID, *, for_update: bool = False) -> Integration | None:
        return await self._session.get(self.model, id, with_for_update=for_update)

    async def project_id(self, id: UUID) -> UUID | None:
        return await self._session.scalar(select(self.model.project_id).where(self.model.id == id))

    async def list_page(
        self, project_id: UUID, environment_id: UUID | None, after: UUID | None
    ) -> Sequence[Integration]:
        query = select(self.model).where(self.model.project_id == project_id)
        if environment_id is not None:
            query = query.where(self.model.environment_id == environment_id)
        if after is not None:
            query = query.where(self.model.id > after)
        return (await self._session.scalars(query.order_by(self.model.id).limit(101))).all()

    async def next_check(self) -> datetime | None:
        return await self._session.scalar(select(func.min(self.model.next_check_at)))

    async def due(self, now: datetime, limit: int) -> Sequence[Integration]:
        query = (
            select(self.model)
            .where(self.model.next_check_at <= now)
            .with_for_update(skip_locked=True)
            .limit(limit)
        )
        return (await self._session.scalars(query)).all()

    async def connected_source(
        self, project_id: UUID, environment_id: UUID, kind: str
    ) -> TelemetrySource | None:
        result = await self._session.execute(
            self._sources()
            .where(
                self.model.project_id == project_id,
                self.model.environment_id == environment_id,
                self.model.type == kind,
            )
            .limit(1)
        )
        row = result.one_or_none()
        return TelemetrySource.from_orm(row) if row is not None else None

    async def topology_sources(self, after: UUID | None, limit: int) -> Sequence[TelemetrySource]:
        page = (
            self._sources().where(self.model.type == "tempo").order_by(self.model.id).limit(limit)
        )
        if after is None:
            rows = await self._session.execute(page)
        else:
            # Начинаем новый круг только при пустом хвосте, не дополняя короткую страницу.
            tail = page.where(self.model.id > after).cte("tail")
            restart = page.where(~select(tail.c.id).exists())
            rows = await self._session.execute(select(tail).union_all(restart).order_by("id"))
        return [TelemetrySource.from_orm(row) for row in rows]

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(delete(self.model).where(self.model.project_id == project_id))

    def _sources(self) -> Select:
        return (
            select(
                self.model.id,
                self.model.project_id,
                self.model.environment_id,
                self.model.config_public,
                Credential.key_id,
                Credential.ciphertext,
            )
            .outerjoin(Credential, Credential.owner_id == self.model.id)
            .where(self.model.status == "connected", self.model.environment_id.is_not(None))
        )
