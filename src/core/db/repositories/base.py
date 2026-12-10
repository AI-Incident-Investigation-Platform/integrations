from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models.base import Base


class BaseRepository[Model: Base]:
    model: type[Model]

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, row: Model) -> None:
        self._session.add(row)

    async def delete(self, row: Model) -> None:
        await self._session.delete(row)
