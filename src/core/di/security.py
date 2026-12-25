from collections.abc import AsyncIterator

import httpx
from aiip_kit.access.checker import AccessChecker, DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.service_auth.jwks import JwksKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis

from src.core.config import cfg
from src.core.projects.client import ProjectsClient
from src.core.user_auth import JwtUserAuthenticator
from src.security import CredentialCipher


class SecurityProvider(Provider):
    @provide(scope=Scope.APP)
    async def http(self) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(timeout=cfg.service.access_http_timeout) as client:
            yield client

    @provide(scope=Scope.APP)
    async def redis(self) -> AsyncIterator[Redis]:
        async with Redis.from_url(cfg.cache.url, decode_responses=True) as redis:
            yield redis

    @provide(scope=Scope.APP)
    def authenticator(self, http: httpx.AsyncClient, redis: Redis) -> JwtUserAuthenticator:
        keys = JwksKeys(http, f"{cfg.auth.url.rstrip('/')}/.well-known/jwks.json")
        return JwtUserAuthenticator(keys, redis)

    @provide(scope=Scope.APP)
    def projects(self, http: httpx.AsyncClient) -> ProjectsClient:
        return ProjectsClient(http, cfg.projects.url)

    @provide(scope=Scope.APP)
    def access(self, http: httpx.AsyncClient, redis: Redis) -> AccessChecker:
        service_tokens = AuthServiceTokenProvider(
            http, cfg.auth.url, cfg.auth.client_id, cfg.auth.client_secret
        )
        acl_source = HttpAclSource(
            http, cfg.projects.url, lambda: service_tokens.token("projects", ["projects.acl.read"])
        )
        return DragonflyAccessChecker(redis, acl_source)

    @provide(scope=Scope.APP)
    def cipher(self) -> CredentialCipher:
        return CredentialCipher.from_config(cfg.credentials)
