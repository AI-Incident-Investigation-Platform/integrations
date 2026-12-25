import asyncio
import gc
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

import aio_pika
import uvicorn
from aiip_kit.outbox.relay import OutboxRelay
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider

from src.api import router
from src.api.exc.handler import register_error_handlers
from src.api.health.router import router as health_router
from src.core.config import cfg
from src.core.di.connectors import ConnectorsProvider
from src.core.di.database import DatabaseProvider
from src.core.di.messaging import MessagingProvider
from src.core.di.security import SecurityProvider
from src.core.observability import setup_http_observability, setup_logging, setup_tracing
from src.security import CredentialCipher
from src.worker.checks import run_checks
from src.worker.cleanup import start_cleanup_consumer
from src.worker.topology import run_topology


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    setup_logging()
    container: AsyncContainer = app.state.dishka_container
    stop = asyncio.Event()
    checks = asyncio.Event()
    topology = asyncio.Event()
    async with AsyncExitStack() as cleanup:
        tracer: TracerProvider | None = app.state.tracer
        if tracer is not None:
            cleanup.callback(tracer.shutdown)
        cleanup.push_async_callback(container.close)
        cfg.check_required()
        await container.get(CredentialCipher)
        relay = await container.get(OutboxRelay)

        connection = await aio_pika.connect_robust(cfg.rabbitmq.url)
        cleanup.push_async_callback(connection.close)
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await start_cleanup_consumer(channel, container)

        gc.collect()
        gc.freeze()
        tasks = (
            asyncio.create_task(
                relay.run(
                    stop,
                    cfg.database.async_database_url,
                    channels={"connector_checks": checks, "topology_source": topology},
                ),
                name="outbox",
            ),
            asyncio.create_task(run_checks(container, stop, checks), name="checks"),
            asyncio.create_task(run_topology(container, stop, topology), name="topology"),
        )
        try:
            yield
        finally:
            stop.set()
            _, pending = await asyncio.wait(tasks, timeout=cfg.service.shutdown_timeout)
            for task in pending:
                task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for task, result in zip(tasks, results, strict=True):
                if task in pending and isinstance(result, asyncio.CancelledError):
                    continue
                if isinstance(result, BaseException):
                    raise result


def create_app(container: AsyncContainer | None = None) -> FastAPI:
    app = FastAPI(title="AIIP integrations", version=cfg.service.version, lifespan=lifespan)
    app.include_router(router)
    app.include_router(health_router)
    register_error_handlers(app)
    setup_http_observability(app)

    app.state.tracer = None
    if container is None:
        tracer = setup_tracing(app, cfg.tracing.otlp_endpoint)
        app.state.tracer = tracer
        container = make_async_container(
            DatabaseProvider(),
            SecurityProvider(),
            ConnectorsProvider(),
            MessagingProvider(),
            context={TracerProvider: tracer},
        )
    setup_dishka(container, app)
    return app


app = create_app()


def main() -> None:
    uvicorn.run(app, lifespan="on", host=cfg.service.bind_host, port=cfg.service.port, workers=1)
