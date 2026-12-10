from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.api.exc.integrations import NotFound
from src.api.integrations.dto import CreateConnector, UpdateConnector
from src.core.connectors.health import CheckResult, ConnectorHealthService, ConnectorNotFoundError
from src.core.db.dto import CheckRecord, Connector
from src.core.db.models import (
    AuditEvent,
    Credential,
    Integration,
)
from src.core.db.uow import UnitOfWork
from src.security import CredentialCipher, validate_url


def public_config(kind: str, config: dict) -> dict:
    allowed: dict[str, set[str]] = {
        "loki": {"url"},
        "prometheus": {"url"},
        "tempo": {"url"},
        "github": {"url"},
        "kubernetes": {"url"},
        "healthcheck": {"url"},
        "deployment": {"url"},
    }
    if set(config) - allowed[kind] or "url" not in config:
        raise ValueError("Unsupported or missing config field")
    if not isinstance(config["url"], str):
        raise ValueError("url must be a string")
    return {"url": validate_url(config["url"])}


class IntegrationService:
    def __init__(
        self,
        uow: UnitOfWork,
        access: AccessChecker,
        cipher: CredentialCipher,
        health: ConnectorHealthService,
    ) -> None:
        self._uow = uow
        self.access = access
        self.cipher = cipher
        self._health = health

    async def _event(
        self,
        row: Integration,
        kind: str,
        data: dict,
        principal: Principal | None,
        lifecycle_version: int | None,
    ) -> None:
        event = MessageV1.event(
            kind,
            "integrations",
            data,
            project_id=row.project_id,
            aggregate_type="integration",
            aggregate_id=row.id,
            lifecycle_version=lifecycle_version,
            actor=Actor(kind="user", id=str(principal.user_id)) if principal else None,
        )
        await self._uow.add_message(event, Destination.event("integrations", kind))

    async def _get_project(self, id: UUID) -> UUID:
        async with self._uow:
            project_id = await self._uow.integrations.project_id(id)
        if project_id is None:
            raise NotFound
        return project_id

    async def create_integration(self, user: Principal, body: CreateConnector) -> Connector:
        grant = await self.access.require(user, body.project_id, "integration.manage")
        config = public_config(body.type, body.config)
        async with self._uow:
            row = Integration(
                project_id=body.project_id,
                environment_id=body.environment_id,
                type=body.type,
                name=body.name,
                config_public=config,
                status="untested",
                next_check_at=datetime.now(UTC),
            )
            self._uow.integrations.add(row)
            await self._uow.flush()
            if body.credential:
                key_id, ciphertext = self.cipher.encrypt(row.id, body.credential)
                self._uow.credentials.add(
                    Credential(owner_id=row.id, key_id=key_id, ciphertext=ciphertext)
                )
            await self._event(
                row,
                "integration.changed",
                {"integration_id": str(row.id), "type": row.type, "status": row.status},
                user,
                grant.lifecycle_version,
            )
            self._uow.audit.add(
                AuditEvent(
                    project_id=row.project_id,
                    actor_id=user.user_id,
                    action="integration.created",
                    resource_type="integration",
                    resource_id=row.id,
                    data={},
                )
            )
            result = Connector.from_orm(row)
            await self._uow.commit()
            return result

    async def list_integrations(
        self, user: Principal, project_id: UUID, environment_id: UUID | None, cursor: str | None
    ) -> tuple[list[Connector], str | None]:
        await self.access.require(user, project_id, "project.read")
        async with self._uow:
            rows = await self._uow.integrations.list_page(
                project_id, environment_id, UUID(cursor) if cursor else None
            )
            page = rows[:100]
            return [Connector.from_orm(row) for row in page], (
                str(page[-1].id) if len(rows) > 100 else None
            )

    async def get_integration(self, user: Principal, id: UUID) -> Connector:
        await self.access.require(user, await self._get_project(id), "project.read")
        async with self._uow:
            row = await self._uow.integrations.get(id)
            if row is None:
                raise NotFound
            return Connector.from_orm(row)

    async def patch_integration(
        self, user: Principal, id: UUID, body: UpdateConnector
    ) -> Connector:
        project_id = await self._get_project(id)
        grant = await self.access.require(user, project_id, "integration.manage")
        changes = body.fields
        async with self._uow:
            row = await self._uow.integrations.get(id, for_update=True)
            if row is None or row.project_id != project_id:
                raise NotFound
            if "name" in changes:
                row.name = body.name or row.name
            if "config" in changes:
                row.config_public = public_config(row.type, body.config or {})
            if "credential" in changes:
                await self._uow.credentials.delete_for_owner(id)
                if body.credential:
                    key_id, ciphertext = self.cipher.encrypt(id, body.credential)
                    self._uow.credentials.add(
                        Credential(owner_id=id, key_id=key_id, ciphertext=ciphertext)
                    )
            await self._event(
                row,
                "integration.changed",
                {"integration_id": str(id), "type": row.type, "status": row.status},
                user,
                grant.lifecycle_version,
            )
            self._uow.audit.add(
                AuditEvent(
                    project_id=project_id,
                    actor_id=user.user_id,
                    action="integration.updated",
                    resource_type="integration",
                    resource_id=id,
                    data={"fields": sorted(changes)},
                )
            )
            await self._uow.flush()
            result = Connector.from_orm(row)
            await self._uow.commit()
            return result

    async def delete_integration(self, user: Principal, id: UUID) -> None:
        project_id = await self._get_project(id)
        grant = await self.access.require(user, project_id, "integration.manage")
        async with self._uow:
            row = await self._uow.integrations.get(id, for_update=True)
            if row is None or row.project_id != project_id:
                raise NotFound
            await self._event(
                row,
                "integration.changed",
                {"integration_id": str(id), "type": row.type, "status": "disconnected"},
                user,
                grant.lifecycle_version,
            )
            await self._uow.credentials.delete_for_owner(id)
            await self._uow.integrations.delete(row)
            await self._uow.commit()

    async def test_integration(self, user: Principal, id: UUID) -> CheckResult:
        project_id = await self._get_project(id)
        grant = await self.access.require(user, project_id, "integration.manage")
        try:
            return await self._health.check(id, user.user_id, grant.lifecycle_version)
        except ConnectorNotFoundError as exc:
            raise NotFound from exc

    async def checks(
        self, user: Principal, id: UUID, cursor: str | None
    ) -> tuple[list[CheckRecord], str | None]:
        await self.access.require(user, await self._get_project(id), "project.read")
        checked_at = datetime.fromisoformat(cursor) if cursor else None
        if checked_at is not None and checked_at.tzinfo is None:
            raise ValueError("Timezone-aware cursor required")
        async with self._uow:
            rows = await self._uow.checks.list_page(id, checked_at)
            page = rows[:100]
            return [CheckRecord.from_orm(row) for row in page], (
                page[-1].checked_at.isoformat() if len(rows) > 100 else None
            )
