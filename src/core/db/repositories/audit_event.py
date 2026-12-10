from uuid import UUID

from sqlalchemy import delete

from src.core.db.models import AuditEvent
from src.core.db.repositories.base import BaseRepository


class AuditEventRepository(BaseRepository[AuditEvent]):
    model = AuditEvent

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(delete(self.model).where(self.model.project_id == project_id))
