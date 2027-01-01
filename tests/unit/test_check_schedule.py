import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from src.worker import checks


@pytest.mark.asyncio
@pytest.mark.case(id="INT-051")
async def test_busy_check_schedule(monkeypatch: pytest.MonkeyPatch) -> None:
    uow = AsyncMock()
    deadline = uow.integrations.next_check
    deadline.return_value = datetime.now(UTC)
    claim = uow.integrations.due
    claim.return_value = []
    container = MagicMock()
    scope = container.return_value
    service = checks.CheckScheduleService(uow)
    health = AsyncMock()
    services = {checks.CheckScheduleService: service, checks.ConnectorHealthService: health}
    scope.__aenter__.return_value.get = AsyncMock(side_effect=services.__getitem__)
    schedule = AsyncMock()
    monkeypatch.setattr(checks, "run_scheduled", schedule)
    await checks.run_checks(container, asyncio.Event(), asyncio.Event())
    assert schedule.await_args is not None
    process = schedule.await_args.args[2]

    assert [await process() for _ in range(6)] == [0.01, 0.02, 0.04, 0.08, 0.1, 0.1]
    assert claim.await_count == uow.commit.await_count == scope.__aexit__.await_count == 6
    row = MagicMock(id=uuid4())
    claim.return_value = [row]
    assert await process() == 0
    health.check.assert_awaited_once_with(row.id)
    claim.return_value = []
    assert await process() == 0.01
    deadline.return_value = datetime.now(UTC) + timedelta(hours=1)
    assert await process() > 1
    deadline.return_value = None
    assert await process() is None
