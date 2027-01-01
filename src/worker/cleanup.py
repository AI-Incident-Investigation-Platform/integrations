from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, events_exchange
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer

from src.core.db.connection import PostgresConnectionRefused
from src.core.db.uow import UnitOfWork


class CleanupWorker:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def handle(self, message: MessageV1) -> None:
        if message.type != "project.deleting" or message.project_id is None:
            raise ValueError("Unknown project event")
        if message.lifecycle_version is None:
            raise ValueError("Project lifecycle version is required")
        participants = message.data.get("participants")
        if isinstance(participants, list) and "integrations" not in participants:
            return
        project_id = message.project_id
        if not await self.uow.accept_message("project.deleting", message):
            return
        await self.uow.catalog_guards.advance(project_id, "project", project_id)
        await self.uow.credentials.delete_project(project_id)
        await self.uow.integrations.delete_project(project_id)
        await self.uow.repositories.delete_project(project_id)
        await self.uow.audit.delete_project(project_id)
        await self.uow.delete_project_messages(project_id)
        done = message.caused(
            "cleanup.completed",
            "integrations",
            {
                "project_id": str(project_id),
                "lifecycle_version": message.lifecycle_version,
                "participant": "integrations",
            },
            kind="command",
            actor=Actor(kind="service", id="integrations"),
        )
        await self.uow.add_message(done, Destination.command("projects", "cleanup.completed"))
        await self.uow.commit()


async def start_cleanup_consumer(channel: AbstractChannel, container: AsyncContainer) -> None:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            worker = await scope.get(CleanupWorker)
            await worker.handle(message)

    await Consumer(
        channel,
        QueueSpec(
            "integrations.projects-events",
            [Binding(events_exchange("projects"), "topic", "project.deleting")],
            transient=(TransientError, PostgresConnectionRefused),
        ),
        handle,
    ).start()
