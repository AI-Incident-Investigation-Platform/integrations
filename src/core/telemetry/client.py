import asyncio

import httpx

from src.core.config import cfg


class TelemetryClient:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self._semaphore = asyncio.Semaphore(cfg.telemetry.max_connections)

    async def get(self, url: str, params: dict, headers: dict[str, str]) -> dict:
        async with self._semaphore:
            response = await self._http.get(
                url,
                params=params,
                headers=headers,
                follow_redirects=False,
                timeout=cfg.telemetry.http_timeout,
            )
            response.raise_for_status()
            if len(response.content) > cfg.telemetry.max_response_bytes:
                raise ValueError("Upstream response is too large")
            return response.json()
