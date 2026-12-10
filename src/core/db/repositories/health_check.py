from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import delete, select

from src.core.db.models import HealthCheck
from src.core.db.repositories.base import BaseRepository


class HealthCheckRepository(BaseRepository[HealthCheck]):
    model = HealthCheck

    async def list_page(
        self, integration_id: UUID, before: datetime | None
    ) -> Sequence[HealthCheck]:
        query = select(self.model).where(self.model.integration_id == integration_id)
        if before is not None:
            query = query.where(self.model.checked_at < before)
        query = query.order_by(self.model.checked_at.desc()).limit(101)
        return (await self._session.scalars(query)).all()

    async def delete_before(self, cutoff: datetime) -> None:
        await self._session.execute(delete(self.model).where(self.model.checked_at < cutoff))
