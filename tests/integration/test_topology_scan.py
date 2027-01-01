import os
from uuid import UUID, uuid7

import httpx
import pytest
from sqlalchemy import event, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.core.db.models import Integration, outbox
from src.core.db.uow import UnitOfWork
from src.core.telemetry.client import TelemetryClient
from src.security import CredentialCipher
from src.worker.topology import TopologyCursor, TopologyService


@pytest.mark.asyncio
@pytest.mark.case(id="INT-049")
async def test_topology_source_wrap() -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    engine = create_async_engine(url)
    try:
        async with async_sessionmaker(engine)() as session:
            for _ in range(11):
                session.add(
                    Integration(
                        project_id=uuid7(),
                        environment_id=uuid7(),
                        type="tempo",
                        name="tempo",
                        config_public={"url": "https://example.invalid"},
                        status="connected",
                    )
                )
            await session.flush()
            sources = UnitOfWork(session).integrations
            connected = select(Integration.id).where(
                Integration.type == "tempo",
                Integration.status == "connected",
                Integration.environment_id.is_not(None),
            )
            head = list(await session.scalars(connected.order_by(Integration.id).limit(10)))
            last, previous = await session.scalars(
                connected.order_by(Integration.id.desc()).limit(2)
            )
            calls = 0

            @event.listens_for(engine.sync_engine, "before_cursor_execute")
            def count(*args: object) -> None:
                nonlocal calls
                calls += 1

            for size in (1, 5, 10):
                for after in (None, previous, last):
                    calls = 0
                    page = await sources.topology_sources(after, size)
                    expected = [last] if after == previous else head[:size]
                    assert [row.id for row in page] == expected
                    assert calls == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INT-006")
async def test_topology_scan_emits_each_trace_once(monkeypatch: pytest.MonkeyPatch) -> None:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url or make_url(url).database != "integrations_test":
        pytest.skip("Requires isolated integrations_test PostgreSQL database")
    project_id, environment_id, source_id, target_id = uuid7(), uuid7(), uuid7(), uuid7()
    integration_id = uuid7()
    trace_id = "a" * 16

    def batch(service_id: str, span_id: str, parent_id: str) -> dict:
        return {
            "resource": {
                "attributes": [
                    {"key": "project.id", "value": {"stringValue": str(project_id)}},
                    {"key": "environment.id", "value": {"stringValue": str(environment_id)}},
                    {"key": "service.id", "value": {"stringValue": service_id}},
                ]
            },
            "scopeSpans": [
                {
                    "spans": [
                        {
                            "spanId": span_id,
                            "parentSpanId": parent_id,
                            "startTimeUnixNano": "1000000000",
                        }
                    ]
                }
            ],
        }

    async def public_url(value: str) -> str:
        return value

    monkeypatch.setattr("src.worker.topology.resolve_public_url", public_url)

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/search":
            return httpx.Response(200, json={"traces": [{"traceID": trace_id}]})
        assert request.url.path == "/api/traces/" + trace_id.zfill(32)
        return httpx.Response(
            200,
            json={
                "batches": [
                    batch(str(source_id), "root", ""),
                    batch(str(target_id), "child", "root"),
                ]
            },
        )

    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            session.add(
                Integration(
                    id=integration_id,
                    project_id=project_id,
                    environment_id=environment_id,
                    type="tempo",
                    name="tempo",
                    config_public={"url": "https://example.com"},
                    status="connected",
                )
            )
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client,
            sessions() as session,
        ):
            scanner = TopologyService(
                UnitOfWork(session),
                TelemetryClient(client),
                CredentialCipher({"v1": bytes(range(32))}, "v1"),
            )
            after = UUID(int=integration_id.int - 1)
            await scanner.scan(TopologyCursor(after))
            await scanner.scan(TopologyCursor(after))
        async with sessions() as session:
            rows = (
                (
                    await session.execute(
                        select(outbox.c.body).where(
                            outbox.c.body["project_id"].astext == str(project_id)
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert [row["type"] for row in rows] == ["topology.observed"]
            assert rows[0]["data"]["edges"][0]["from_service_id"] == str(source_id)
    finally:
        await engine.dispose()
