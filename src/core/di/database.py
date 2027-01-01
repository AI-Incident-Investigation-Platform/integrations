from collections.abc import AsyncIterator

from dishka import Provider, Scope, from_context, provide
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.core.config import cfg
from src.core.db.connection import check_connection, connect
from src.core.db.uow import UnitOfWork


class DatabaseProvider(Provider):
    tracer = from_context(TracerProvider, scope=Scope.APP)
    uow = provide(UnitOfWork, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    async def engine(self, tracer: TracerProvider) -> AsyncIterator[AsyncEngine]:
        engine = create_async_engine(
            cfg.database.async_database_url,
            pool_size=cfg.database.pool_size,
            max_overflow=cfg.database.max_overflow,
            pool_timeout=cfg.database.pool_timeout,
        )
        event.listen(engine.sync_engine, "do_connect", connect)
        event.listen(engine.sync_engine, "checkout", check_connection)
        try:
            SQLAlchemyInstrumentor().instrument(engine=engine.sync_engine, tracer_provider=tracer)
            yield engine
        finally:
            await engine.dispose()

    @provide(scope=Scope.APP)
    def sessionmaker(self, engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
        return async_sessionmaker(engine, expire_on_commit=False)

    @provide(scope=Scope.REQUEST)
    async def session(
        self, factory: async_sessionmaker[AsyncSession]
    ) -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session
