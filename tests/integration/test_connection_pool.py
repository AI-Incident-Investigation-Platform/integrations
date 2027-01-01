import os
from contextlib import aclosing

import pytest
from opentelemetry.sdk.trace import TracerProvider
from sqlalchemy import event, text
from sqlalchemy.engine import make_url

from src.core.config import cfg
from src.core.di.database import DatabaseProvider


@pytest.mark.asyncio
@pytest.mark.case(id="INT-050")
async def test_closed_idle_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_ping(_: object) -> bool:
        raise AssertionError("unexpected pre-ping")

    url = os.environ.get("TEST_DATABASE_URL")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    monkeypatch.setattr(type(cfg.database), "async_database_url", url)
    async with aclosing(DatabaseProvider().engine(TracerProvider())) as engines:
        engine = await anext(engines)
        monkeypatch.setattr(engine.dialect, "do_ping", fail_ping)
        statements = 0

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def count(*args: object) -> None:
            nonlocal statements
            statements += 1

        async with engine.connect() as first:
            idle = (await first.get_raw_connection()).driver_connection
        await idle.close()
        async with engine.connect() as second:
            replacement = (await second.get_raw_connection()).driver_connection
            assert replacement is not idle
            assert not replacement.is_closed()
            assert await second.scalar(text("SELECT 1")) == 1
        async with engine.connect() as third:
            assert (await third.get_raw_connection()).driver_connection is replacement
            assert await third.scalar(text("SELECT 2")) == 2
        assert statements == 2
