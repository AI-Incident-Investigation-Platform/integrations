from typing import Literal
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError

type CatalogKind = Literal["environment", "service"]


class ProjectsClient:
    def __init__(self, http: httpx.AsyncClient, url: str) -> None:
        self._http = http
        self._url = f"{url.rstrip('/')}/internal/v1/projects"

    async def validate(
        self,
        project_id: UUID,
        kind: CatalogKind,
        ids: list[UUID],
        authorization: str,
    ) -> None:
        try:
            response = await self._http.post(
                f"{self._url}/{project_id}/catalog/validate",
                headers={"Authorization": authorization},
                json={"kind": kind, "ids": [str(value) for value in ids]},
                follow_redirects=False,
            )
        except httpx.HTTPError as exc:
            raise DependencyUnavailableError("projects") from exc
        if response.status_code == 404:
            raise ValueError("Unknown project reference")
        if response.status_code != 204:
            raise DependencyUnavailableError("projects")
