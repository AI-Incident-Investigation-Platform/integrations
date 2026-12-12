import asyncio
import hashlib
import logging
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from dishka import AsyncContainer

from src.core.config import cfg
from src.core.db.uow import UnitOfWork
from src.core.telemetry.client import TelemetryClient
from src.core.telemetry.topology import normalize_trace_id, observation, parse_trace
from src.security import CredentialCipher, resolve_public_url

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Source:
    id: UUID
    project_id: UUID
    environment_id: UUID
    url: str
    headers: dict[str, str] = field(repr=False)


@dataclass
class TopologyCursor:
    after: UUID | None = None


class TopologyService:
    def __init__(self, uow: UnitOfWork, client: TelemetryClient, cipher: CredentialCipher) -> None:
        self.uow = uow
        self._client = client
        self._cipher = cipher

    async def scan(self, cursor: TopologyCursor) -> None:
        rows = await self.uow.integrations.topology_sources(
            cursor.after, cfg.telemetry.topology_source_batch_size
        )
        cursor.after = rows[-1].id if rows else None
        sources = []
        for row in rows:
            assert row.environment_id is not None
            credential = await self.uow.credentials.get(row.id)
            headers = {}
            if credential:
                secret = self._cipher.decrypt(row.id, credential.key_id, credential.ciphertext)
                headers["Authorization"] = f"Bearer {secret}"
            sources.append(
                _Source(
                    row.id,
                    row.project_id,
                    row.environment_id,
                    row.config_public["url"],
                    headers,
                )
            )
        await self.uow.rollback()
        now = datetime.now(UTC)
        for source in sources:
            try:
                await self._scan_source(source, now)
            except (httpx.HTTPError, ValueError, OSError) as exc:
                await self.uow.rollback()
                log.warning("Tempo topology source failed: %s", type(exc).__name__)

    async def _scan_source(self, source: _Source, now: datetime) -> None:
        endpoint = await resolve_public_url(source.url)
        search = await self._client.get(
            endpoint + "/api/search",
            {
                "tags": f"project.id={source.project_id} environment.id={source.environment_id}",
                "start": int(
                    (now - timedelta(minutes=cfg.telemetry.topology_scan_minutes)).timestamp()
                ),
                "end": int(now.timestamp()),
                "limit": cfg.telemetry.topology_trace_limit,
            },
            source.headers,
        )
        for trace in search.get("traces", [])[:10]:
            trace_id = normalize_trace_id(trace.get("traceID", ""))
            if trace_id is None:
                continue
            data = await self._client.get(endpoint + "/api/traces/" + trace_id, {}, source.headers)
            try:
                spans, edges = parse_trace(data, source.project_id, source.environment_id)
            except ValueError:
                continue
            if not edges:
                continue
            identity = f"{source.id}:{trace_id}"
            claimed = await self.uow.claim_topology_trace(
                uuid5(NAMESPACE_URL, identity), hashlib.sha256(identity.encode()).hexdigest()
            )
            if not claimed:
                await self.uow.rollback()
                continue
            event = MessageV1.event(
                "topology.observed",
                "integrations",
                observation(spans, edges),
                project_id=source.project_id,
                aggregate_type="integration",
                aggregate_id=source.id,
            )
            await self.uow.add_message(event, Destination.event("integrations", event.type))
            await self.uow.commit()


async def run_topology(container: AsyncContainer, stop: asyncio.Event) -> None:
    cursor = TopologyCursor()
    while not stop.is_set():
        try:
            async with container() as scope:
                service = await scope.get(TopologyService)
                await service.scan(cursor)
        except Exception as exc:
            log.warning("Topology scan failed: %s", type(exc).__name__)
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=cfg.telemetry.topology_poll_interval)
