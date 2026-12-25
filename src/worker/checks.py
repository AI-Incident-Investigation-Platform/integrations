import asyncio
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from uuid import UUID

from aiip_kit.outbox.schedule import run_scheduled
from dishka import AsyncContainer

from src.core.config import cfg
from src.core.connectors.health import ConnectorHealthService
from src.core.db.uow import UnitOfWork


class CheckScheduleService:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def claim_due(self, now: datetime) -> list[UUID]:
        rows = await self.uow.integrations.due(now, cfg.connector_checks.batch_size)
        ids = [row.id for row in rows]
        for row in rows:
            row.next_check_at = now + timedelta(seconds=cfg.connector_checks.claim_seconds)
        await self.uow.commit()
        return ids

    async def prune_history(self, now: datetime) -> None:
        await self.uow.checks.delete_before(now - timedelta(days=cfg.connector_checks.history_days))
        await self.uow.commit()


async def run_checks(container: AsyncContainer, stop: asyncio.Event, wake: asyncio.Event) -> None:
    async def process() -> float | None:
        async with container() as scope:
            schedule = await scope.get(CheckScheduleService)
            due = await schedule.claim_due(datetime.now(UTC))
            if not due:
                deadline = await schedule.uow.integrations.next_check()
                if deadline is None:
                    return None
                return max(0.0, (deadline - datetime.now(UTC)).total_seconds())
        for id in due:
            # Повторная проверка будет доступна после истечения claim.
            with suppress(Exception):
                async with container() as check_scope:
                    health = await check_scope.get(ConnectorHealthService)
                    await health.check(id)
        return 0

    async def cleanup() -> None:
        async with container() as scope:
            schedule = await scope.get(CheckScheduleService)
            await schedule.prune_history(datetime.now(UTC))

    await run_scheduled(stop, wake, process, cleanup, 3600)
