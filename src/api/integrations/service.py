from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal

from src.api.exc.integrations import NotFound
from src.api.integrations.dto import CreateConnector, UpdateConnector
from src.api.integrations.utils import public_config
from src.core.connectors.health import CheckResult, ConnectorHealthService, ConnectorNotFoundError
from src.core.db.dto import CheckRecord, Connector
from src.core.db.models import (
    AuditEvent,
    Credential,
    Integration,
)
from src.core.db.uow import UnitOfWork
from src.core.projects.bindings import guard_bindings, guard_project
from src.core.projects.client import ProjectsClient
from src.security import CredentialCipher


class IntegrationService:
    def __init__(
        self,
        uow: UnitOfWork,
        access: AccessChecker,
        cipher: CredentialCipher,
        health: ConnectorHealthService,
        projects: ProjectsClient,
    ) -> None:
        self.uow = uow
        self.access = access
        self.cipher = cipher
        self._health = health
        self._projects = projects

    async def _get_project(self, id: UUID) -> UUID:
        project_id = await self.uow.integrations.project_id(id)
        if project_id is None:
            raise NotFound
        await self.uow.rollback()
        return project_id

    async def create_integration(
        self, user: Principal, body: CreateConnector, authorization: str
    ) -> Connector:
        await self.access.require(user, body.project_id, "integration.manage")
        config = public_config(body.type, body.config)
        await guard_bindings(
            self.uow,
            self._projects,
            body.project_id,
            "environment",
            [body.environment_id] if body.environment_id is not None else [],
            authorization,
        )
        row = Integration(
            project_id=body.project_id,
            environment_id=body.environment_id,
            type=body.type,
            name=body.name,
            config_public=config,
            status="untested",
            next_check_at=datetime.now(UTC),
        )
        self.uow.integrations.add(row)
        await self.uow.flush()
        if body.credential:
            key_id, ciphertext = self.cipher.encrypt(row.id, body.credential)
            self.uow.credentials.add(
                Credential(owner_id=row.id, key_id=key_id, ciphertext=ciphertext)
            )
        self.uow.audit.add(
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
        await self.uow.commit()
        return result

    async def list_integrations(
        self, user: Principal, project_id: UUID, environment_id: UUID | None, cursor: str | None
    ) -> tuple[list[Connector], str | None]:
        await self.access.require(user, project_id, "project.read")
        rows = await self.uow.integrations.list_page(
            project_id, environment_id, UUID(cursor) if cursor else None
        )
        page = rows[:100]
        return [Connector.from_orm(row) for row in page], (
            str(page[-1].id) if len(rows) > 100 else None
        )

    async def get_integration(self, user: Principal, id: UUID) -> Connector:
        await self.access.require(user, await self._get_project(id), "project.read")
        row = await self.uow.integrations.get(id)
        if row is None:
            raise NotFound
        return Connector.from_orm(row)

    async def patch_integration(
        self, user: Principal, id: UUID, body: UpdateConnector
    ) -> Connector:
        project_id = await self._get_project(id)
        await self.access.require(user, project_id, "integration.manage")
        await guard_project(self.uow, project_id)
        changes = body.fields
        row = await self.uow.integrations.get(id, for_update=True)
        if row is None or row.project_id != project_id:
            raise NotFound
        if "name" in changes:
            row.name = body.name or row.name
        if "config" in changes:
            row.config_public = public_config(row.type, body.config or {})
        if "credential" in changes:
            await self.uow.credentials.delete_for_owner(id)
            if body.credential:
                key_id, ciphertext = self.cipher.encrypt(id, body.credential)
                self.uow.credentials.add(
                    Credential(owner_id=id, key_id=key_id, ciphertext=ciphertext)
                )
        self.uow.audit.add(
            AuditEvent(
                project_id=project_id,
                actor_id=user.user_id,
                action="integration.updated",
                resource_type="integration",
                resource_id=id,
                data={"fields": sorted(changes)},
            )
        )
        await self.uow.flush()
        result = Connector.from_orm(row)
        await self.uow.commit()
        return result

    async def delete_integration(self, user: Principal, id: UUID) -> None:
        project_id = await self._get_project(id)
        await self.access.require(user, project_id, "integration.manage")
        await guard_project(self.uow, project_id)
        row = await self.uow.integrations.get(id, for_update=True)
        if row is None or row.project_id != project_id:
            raise NotFound
        self.uow.audit.add(
            AuditEvent(
                project_id=project_id,
                actor_id=user.user_id,
                action="integration.deleted",
                resource_type="integration",
                resource_id=id,
                data={},
            )
        )
        await self.uow.credentials.delete_for_owner(id)
        await self.uow.integrations.delete(row)
        await self.uow.commit()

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
        rows = await self.uow.checks.list_page(id, checked_at)
        page = rows[:100]
        return [CheckRecord.from_orm(row) for row in page], (
            page[-1].checked_at.isoformat() if len(rows) > 100 else None
        )
