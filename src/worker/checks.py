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
    busy_delay = 0.0

    async def process() -> float | None:
        nonlocal busy_delay
        async with container() as scope:
            schedule = await scope.get(CheckScheduleService)
            now = datetime.now(UTC)
            due = await schedule.claim_due(now)
            if not due:
                deadline = await schedule.uow.integrations.next_check()
                if deadline is not None and deadline <= now:
                    # SKIP LOCKED пропустил строки, а rollback не пришлёт уведомление.
                    busy_delay = min(0.1, busy_delay * 2) if busy_delay else 0.01
                    return busy_delay
                busy_delay = 0.0
                if deadline is None:
                    return None
                return max(0.0, (deadline - datetime.now(UTC)).total_seconds())
        busy_delay = 0.0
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
