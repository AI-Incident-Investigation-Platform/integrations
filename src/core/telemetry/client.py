import asyncio

import httpx


class TelemetryClient:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self._semaphore = asyncio.Semaphore(16)

    async def get(self, url: str, params: dict, headers: dict[str, str]) -> dict:
        async with self._semaphore:
            response = await self._http.get(
                url, params=params, headers=headers, follow_redirects=False, timeout=5.0
            )
            response.raise_for_status()
            if len(response.content) > 2_000_000:
                raise ValueError("Upstream response is too large")
            return response.json()
