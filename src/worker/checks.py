import asyncio
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from uuid import UUID

from dishka import AsyncContainer

from src.core.connectors.health import ConnectorHealthService
from src.core.db.uow import UnitOfWork


class CheckScheduleService:
    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def claim_due(self, now: datetime) -> list[UUID]:
        async with self._uow:
            rows = await self._uow.integrations.due(now)
            ids = [row.id for row in rows]
            for row in rows:
                row.next_check_at = now + timedelta(minutes=1)
            await self._uow.commit()
        return ids

    async def prune_history(self, now: datetime) -> None:
        async with self._uow:
            await self._uow.checks.delete_before(now - timedelta(days=7))
            await self._uow.commit()


async def run_checks(container: AsyncContainer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        now = datetime.now(UTC)
        async with container() as scope:
            schedule = await scope.get(CheckScheduleService)
            due = await schedule.claim_due(now)
            for id in due:
                # Повторная проверка будет доступна после истечения claim.
                with suppress(Exception):
                    async with container() as check_scope:
                        health = await check_scope.get(ConnectorHealthService)
                        await health.check(id)
            await schedule.prune_history(now)
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=30)
