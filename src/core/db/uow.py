from uuid import UUID

from aiip_kit.catalog_guards import CatalogGuards
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.inbox import InboxGuard
from aiip_kit.outbox.writer import OutboxWriter
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import catalog_guards, inbox, outbox
from src.core.db.repositories.audit_event import AuditEventRepository
from src.core.db.repositories.credential import CredentialRepository
from src.core.db.repositories.health_check import HealthCheckRepository
from src.core.db.repositories.integration import IntegrationRepository
from src.core.db.repositories.repository import RepositoryRepository


class UnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.catalog_guards = CatalogGuards(session, catalog_guards)
        self.integrations = IntegrationRepository(session)
        self.repositories = RepositoryRepository(session)
        self.credentials = CredentialRepository(session)
        self.checks = HealthCheckRepository(session)
        self.audit = AuditEventRepository(session)
        self._inbox = InboxGuard(inbox)
        self._outbox = OutboxWriter(outbox)

    async def flush(self) -> None:
        await self._session.flush()

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()

    async def accept_message(self, handler: str, message: MessageV1) -> bool:
        return await self._inbox.accept(self._session, handler, message)

    async def claim_topology_trace(self, message_id: UUID, payload_hash: str) -> bool:
        result = await self._session.execute(
            insert(inbox)
            .values(handler="topology.scan", message_id=message_id, payload_hash=payload_hash)
            .on_conflict_do_nothing()
            .returning(inbox.c.message_id)
        )
        return result.first() is not None

    async def add_message(self, event: MessageV1, destination: Destination) -> None:
        await self._outbox.add(self._session, event, destination)

    async def delete_project_messages(self, project_id: UUID) -> None:
        # До захвата строк исключаем purge_delivered, сохраняя параллельность проектов.
        await self._session.execute(
            select(
                func.pg_advisory_xact_lock_shared(
                    func.hashtext("aiip_kit.outbox.purge"), func.hashtext(outbox.name)
                )
            )
        )
        await self._session.execute(
            delete(outbox).where(outbox.c.body["project_id"].astext == str(project_id))
        )
