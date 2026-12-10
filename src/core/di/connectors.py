from collections.abc import AsyncIterator
from typing import NewType

import httpx
from dishka import Provider, Scope, provide

from src.api.integrations.service import IntegrationService
from src.api.repositories.service import RepositoryService
from src.api.telemetry.service import TelemetryService
from src.core.connectors.health import ConnectorHealthService
from src.core.db.uow import UnitOfWork
from src.core.telemetry.client import TelemetryClient
from src.security import CredentialCipher, PublicHTTPTransport
from src.worker.checks import CheckScheduleService
from src.worker.topology import TopologyService

ProbeHTTP = NewType("ProbeHTTP", httpx.AsyncClient)


class ConnectorsProvider(Provider):
    integration_service = provide(IntegrationService, scope=Scope.REQUEST)
    repository_service = provide(RepositoryService, scope=Scope.REQUEST)
    telemetry_service = provide(TelemetryService, scope=Scope.REQUEST)
    schedule = provide(CheckScheduleService, scope=Scope.REQUEST)
    topology = provide(TopologyService, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    async def probe_http(self) -> AsyncIterator[ProbeHTTP]:
        async with httpx.AsyncClient(
            timeout=5.0,
            follow_redirects=False,
            trust_env=False,
            transport=PublicHTTPTransport(max_connections=8),
        ) as http:
            yield ProbeHTTP(http)

    @provide(scope=Scope.APP)
    async def telemetry(self) -> AsyncIterator[TelemetryClient]:
        async with httpx.AsyncClient(
            timeout=5.0,
            follow_redirects=False,
            trust_env=False,
            transport=PublicHTTPTransport(max_connections=16),
        ) as http:
            yield TelemetryClient(http)

    @provide(scope=Scope.REQUEST)
    def health(
        self, uow: UnitOfWork, cipher: CredentialCipher, http: ProbeHTTP
    ) -> ConnectorHealthService:
        return ConnectorHealthService(uow, cipher, http)
