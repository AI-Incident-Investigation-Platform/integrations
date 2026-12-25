from collections.abc import AsyncIterator
from typing import NewType

import httpx
from dishka import Provider, Scope, provide

from src.api.catalog.service import CatalogService
from src.api.integrations.service import IntegrationService
from src.api.repositories.service import RepositoryService
from src.api.telemetry.service import TelemetryService
from src.core.config import cfg
from src.core.connectors.health import ConnectorHealthService
from src.core.db.uow import UnitOfWork
from src.core.telemetry.client import TelemetryClient
from src.security import CredentialCipher, PublicHTTPTransport
from src.worker.checks import CheckScheduleService
from src.worker.topology import TopologyService

ProbeHTTP = NewType("ProbeHTTP", httpx.AsyncClient)


class ConnectorsProvider(Provider):
    catalog_service = provide(CatalogService, scope=Scope.REQUEST)
    integration_service = provide(IntegrationService, scope=Scope.REQUEST)
    repository_service = provide(RepositoryService, scope=Scope.REQUEST)
    telemetry_service = provide(TelemetryService, scope=Scope.REQUEST)
    schedule = provide(CheckScheduleService, scope=Scope.REQUEST)
    topology = provide(TopologyService, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    async def probe_http(self) -> AsyncIterator[ProbeHTTP]:
        async with httpx.AsyncClient(
            timeout=cfg.connector_checks.http_timeout,
            follow_redirects=False,
            trust_env=False,
            transport=PublicHTTPTransport(max_connections=cfg.connector_checks.max_connections),
        ) as http:
            yield ProbeHTTP(http)

    @provide(scope=Scope.APP)
    async def telemetry(self) -> AsyncIterator[TelemetryClient]:
        async with httpx.AsyncClient(
            timeout=cfg.telemetry.http_timeout,
            follow_redirects=False,
            trust_env=False,
            transport=PublicHTTPTransport(max_connections=cfg.telemetry.max_connections),
        ) as http:
            yield TelemetryClient(http)

    @provide(scope=Scope.REQUEST)
    def health(
        self, uow: UnitOfWork, cipher: CredentialCipher, http: ProbeHTTP
    ) -> ConnectorHealthService:
        return ConnectorHealthService(uow, cipher, http)
