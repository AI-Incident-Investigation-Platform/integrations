import asyncio
import json

import httpx
from aiip_kit.errors import DependencyUnavailableError

from src.core.config import cfg


def require_type[T](value: object, expected: type[T]) -> T:
    if not isinstance(value, expected):
        raise DependencyUnavailableError("telemetry")
    return value


def nanoseconds(value: object) -> int:
    if isinstance(value, str) and len(value) <= 20 and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or not 0 <= value < 2**64:
        raise DependencyUnavailableError("telemetry")
    return value


class TelemetryClient:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self._semaphore = asyncio.Semaphore(cfg.telemetry.max_connections)

    async def get(self, url: str, params: dict, headers: dict[str, str]) -> dict:
        try:
            async with (
                self._semaphore,
                self._http.stream(
                    "GET",
                    url,
                    params=params,
                    headers={**headers, "Accept-Encoding": "identity"},
                    follow_redirects=False,
                    timeout=cfg.telemetry.http_timeout,
                ) as response,
            ):
                response.raise_for_status()
                encoding = response.headers.get("content-encoding", "identity")
                if encoding.strip().lower() != "identity":
                    raise DependencyUnavailableError("telemetry")
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(body) + len(chunk) > cfg.telemetry.max_response_bytes:
                        raise ValueError("Upstream response is too large")
                    body.extend(chunk)
        except (httpx.HTTPError, OSError) as exc:
            raise DependencyUnavailableError("telemetry") from exc
        try:
            return require_type(json.loads(body), dict)
        except (ValueError, RecursionError) as exc:
            raise DependencyUnavailableError("telemetry") from exc
