from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import jwt
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import NotAuthenticatedError
from cryptography.hazmat.primitives.asymmetric.rsa import generate_private_key
from dishka import Provider, Scope, make_async_container, provide

from src.core.config import cfg
from src.core.user_auth import JwtUserAuthenticator
from src.main import create_app


@pytest.mark.asyncio
@pytest.mark.case(id="INT-023")
async def test_accepts_shared_user_token_only_while_session_is_live() -> None:
    key = generate_private_key(public_exponent=65537, key_size=2048)
    user_id, session_id = uuid4(), uuid4()
    now = datetime.now(UTC)
    claims = {
        "sub": str(user_id),
        "sid": str(session_id),
        "iss": "auth",
        "aud": "aiip",
        "iat": now,
        "exp": now + timedelta(minutes=5),
    }

    class Keys:
        async def get(self, kid: str):
            return key.public_key() if kid == "test" else None

    class Sessions:
        active = True

        async def exists(self, name: str) -> int:
            assert name == f"auth:session:{session_id}"
            return int(self.active)

    sessions = Sessions()
    auth = JwtUserAuthenticator(Keys(), sessions)
    token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test"})
    principal = await auth.authenticate(f"Bearer {token}")
    assert principal.user_id == user_id and principal.session_id == session_id
    sessions.active = False
    with pytest.raises(NotAuthenticatedError):
        await auth.authenticate(f"Bearer {token}")


@pytest.mark.asyncio
@pytest.mark.case(id="INT-024")
async def test_cookie_auth_rejects_write_without_allowed_origin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Authenticator(JwtUserAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, authorization: str | None) -> Principal:
            assert authorization == "Bearer test-token"
            return Principal(user_id=uuid4(), session_id=uuid4())

    class TestProvider(Provider):
        authenticator = provide(Authenticator, provides=JwtUserAuthenticator, scope=Scope.APP)

    monkeypatch.setattr(cfg.service, "allowed_origins", frozenset({"https://app.test"}))
    container = make_async_container(TestProvider())
    app = create_app(container)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://api.test",
        cookies={"access_token": "test-token"},
    ) as client:
        assert (await client.get("/api/v1/integration-types")).status_code == 200
        forbidden = await client.post(
            "/api/v1/repositories", headers={"Origin": "https://other.test"}, json={}
        )
        assert forbidden.status_code == 403
        assert forbidden.json()["error"]["request_id"] == forbidden.headers["X-Request-ID"]
        # The valid origin reaches body validation. The service is never called.
        invalid = await client.post(
            "/api/v1/repositories", headers={"Origin": "https://app.test"}, json={}
        )
        assert invalid.status_code == 422
        metrics = await client.get("/metrics")
        assert 'http_requests_total{method="POST",path="/api/v1/repositories",status="403"}' in (
            metrics.text
        )
    await container.close()
