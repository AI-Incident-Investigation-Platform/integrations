import random
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.config import cfg
from src.core.db.models import HealthCheck
from src.core.db.uow import UnitOfWork
from src.core.projects.bindings import guard_project
from src.security import CredentialCipher, resolve_public_url


class ConnectorNotFoundError(Exception):
    pass


@dataclass(frozen=True)
class CheckResult:
    status: Literal["connected", "disconnected"]
    latency_ms: int
    message: str
    tested_at: datetime


class ConnectorHealthService:
    def __init__(self, uow: UnitOfWork, cipher: CredentialCipher, http: httpx.AsyncClient) -> None:
        self.uow = uow
        self._cipher = cipher
        self._http = http

    async def check(
        self, id: UUID, actor_id: UUID | None = None, lifecycle_version: int | None = None
    ) -> CheckResult:
        target = await self.uow.integrations.probe_target(id)
        if target is None:
            raise ConnectorNotFoundError
        row, credential = target
        envelope = (credential.key_id, credential.ciphertext) if credential else None
        project_id = row.project_id
        endpoint = row.config_public["url"]
        kind = row.type
        headers = {}
        if credential:
            secret = self._cipher.decrypt(id, credential.key_id, credential.ciphertext)
            headers["Authorization"] = f"Bearer {secret}"
        await self.uow.rollback()
        result = await self._probe(endpoint, kind, headers)
        next_check = result.tested_at + timedelta(
            seconds=cfg.connector_checks.interval_seconds + random.randint(-30, 30)
        )
        await guard_project(self.uow, project_id)
        target = await self.uow.integrations.probe_target(id, for_update=True)
        if target is None:
            raise ConnectorNotFoundError
        row, credential = target
        current = (credential.key_id, credential.ciphertext) if credential else None
        if (
            row.config_public["url"] != endpoint
            or current != envelope
            or (row.last_tested_at is not None and row.last_tested_at >= result.tested_at)
        ):
            await self.uow.rollback()
            raise DependencyUnavailableError("connector")
        previous = row.status
        row.status = result.status
        row.last_tested_at = result.tested_at
        row.next_check_at = next_check
        self.uow.checks.add(
            HealthCheck(
                integration_id=id,
                checked_at=result.tested_at,
                status=result.status,
                latency_ms=result.latency_ms,
                message=result.message,
                next_check_at=next_check,
            )
        )
        if previous != result.status:
            event = MessageV1.event(
                "integration.health_changed",
                "integrations",
                {
                    "integration_id": str(id),
                    "status": result.status,
                    "previous_status": previous,
                    "message": result.message,
                },
                project_id=row.project_id,
                aggregate_type="integration",
                aggregate_id=id,
                lifecycle_version=lifecycle_version,
                actor=Actor(kind="user", id=str(actor_id)) if actor_id else None,
            )
            await self.uow.add_message(event, Destination.event("integrations", event.type))
        await self.uow.commit()
        return result

    async def _probe(self, endpoint: str, kind: str, headers: dict[str, str]) -> CheckResult:
        started = time.monotonic()
        try:
            await resolve_public_url(endpoint)
            path = {"prometheus": "/-/healthy", "loki": "/ready", "tempo": "/ready"}.get(kind, "")
            async with self._http.stream(
                "GET",
                endpoint + path,
                headers=headers,
                follow_redirects=False,
                timeout=cfg.connector_checks.http_timeout,
            ) as response:
                connected = 200 <= response.status_code < 300
        except httpx.HTTPError, ValueError, OSError:
            connected = False
        tested_at = datetime.now(UTC)
        return CheckResult(
            status="connected" if connected else "disconnected",
            latency_ms=int((time.monotonic() - started) * 1000),
            message="Upstream responded" if connected else "Upstream unavailable",
            tested_at=tested_at,
        )
