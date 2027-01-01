import gzip
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError

from src.api.telemetry.dto import LogSearch, MetricQuery
from src.api.telemetry.service import TelemetryService
from src.core.config import cfg
from src.core.telemetry.client import TelemetryClient
from src.core.telemetry.topology import normalize_trace_id
from src.security import CredentialCipher


@pytest.mark.asyncio
@pytest.mark.case(id="INT-043")
async def test_unexpected_compression(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg.telemetry, "max_response_bytes", 1024)
    reads = []
    encoding = []

    class Compressed(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            reads.append(size)
            yield payload

    def respond(request: httpx.Request) -> httpx.Response:
        encoding.append(request.headers.get("accept-encoding") == "identity")
        return httpx.Response(200, headers={"Content-Encoding": "gzip"}, stream=Compressed())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = TelemetryClient(http)
        rejected = []
        for size in (512, 1024, 8192):
            payload = gzip.compress(b"{}" + b" " * (size - 2))
            assert len(payload) < 1024
            try:
                await client.get("https://example.invalid", {}, {})
            except DependencyUnavailableError:
                rejected.append(size)
            except ValueError:
                pass
        assert reads == []
        assert all(encoding)
        assert rejected == [512, 1024, 8192]


@pytest.mark.asyncio
@pytest.mark.case(id="INT-040")
async def test_response_limit_and_recovery(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg.telemetry, "max_response_bytes", 8)

    class Oversized(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b" " * 8
            yield b" "
            pytest.fail("Read past the response limit")

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/large":
            return httpx.Response(200, stream=Oversized())
        if request.url.path == "/timeout":
            raise httpx.ReadTimeout("offline")
        return httpx.Response(200, content=b"      {}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = TelemetryClient(http)
        with pytest.raises(ValueError, match="too large"):
            await client.get("https://example.invalid/large", {}, {})
        with pytest.raises(DependencyUnavailableError):
            await client.get("https://example.invalid/timeout", {}, {})
        assert await client.get("https://example.invalid/ok", {}, {}) == {}


class Access:
    async def require(self, user: object, project_id: object, permission: str) -> object:
        return object()


def explorer_with(client: httpx.AsyncClient) -> TelemetryService:
    explorer = TelemetryService(
        None,  # type: ignore[arg-type]
        Access(),  # type: ignore[arg-type]
        TelemetryClient(client),
        CredentialCipher({"v1": bytes(range(32))}, "v1"),
    )

    async def endpoint(project_id: object, environment_id: object, kind: str) -> tuple[str, dict]:
        return "https://example.com", {}

    explorer._endpoint = endpoint  # type: ignore[method-assign]
    return explorer


@pytest.mark.asyncio
@pytest.mark.case(id="INT-044")
@pytest.mark.parametrize(
    ("kind", "bad"),
    [
        ("metrics", {"data": None}),
        ("metrics", {"data": {}}),
        ("metrics", {"data": {"result": [{"metric": {}, "values": [[0, None]]}]}}),
        ("metrics", {"data": {"result": [None]}}),
        ("logs", {"data": {"result": None}}),
        ("logs", {"data": {"result": [{"stream": None, "values": []}]}}),
        ("logs", {"data": {"result": [{"stream": {}, "values": None}]}}),
        ("traces", {"traces": None}),
        ("traces", {"traces": [{"traceID": None}]}),
        ("traces", {"error": "failed"}),
        ("detail", {"batches": [None]}),
        ("detail", {"resourceSpans": [{"resource": {"attributes": [None]}}]}),
    ],
)
async def test_invalid_source(kind: str, bad: dict) -> None:
    project, env, service = uuid7(), uuid7(), uuid7()
    end = datetime.now(UTC)
    start = end - timedelta(minutes=1)
    user = Principal(user_id=uuid7(), session_id=uuid7())
    window: dict = {
        "project_id": project,
        "environment_id": env,
        "service_ids": [service],
        "start": start,
        "end": end,
    }
    response = bad

    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=response)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        explorer = explorer_with(http)

        async def query() -> dict:
            if kind == "metrics":
                metric = MetricQuery(**window, step_seconds=10, query_id="service_up")
                return await explorer.metrics(user, metric)
            if kind == "logs":
                logs = LogSearch(**window, query="", limit=10, cursor=None)
                return await explorer.logs(user, logs)
            if kind == "detail":
                return await explorer.trace_detail(user, "a" * 16, project, env)
            return await explorer.traces(user, project, env, service, start, end)

        with pytest.raises(DependencyUnavailableError):
            await query()
        if kind != "detail":
            response = {"traces": []} if kind == "traces" else {"data": {"result": []}}
            assert (await query())["series" if kind == "metrics" else "items"] == []
        if kind == "metrics":
            points = [[end.timestamp(), "1"], [end.timestamp() + 10, "NaN"]]
            response = {"data": {"result": [{"metric": {}, "values": points}]}}
            assert (await query())["series"] == [{"labels": {}, "points": points}]
        if kind == "traces":
            response = {"metrics": {}}
            assert (await query())["items"] == []


@pytest.mark.case(id="INT-010")
def test_tempo_short_trace_id_is_normalized_for_detail_lookup() -> None:
    assert normalize_trace_id("1") == "0" * 31 + "1"
    assert normalize_trace_id("not-a-trace") is None


@pytest.mark.asyncio
@pytest.mark.case(id="INT-011")
async def test_loki_cursor_keeps_same_timestamp_entries() -> None:
    project_id, environment_id, service_id = uuid7(), uuid7(), uuid7()
    end = datetime.now(UTC).replace(microsecond=0)
    tied = int((end - timedelta(seconds=2)).timestamp() * 1e9)
    older = tied - 1_000_000_000
    entries = [[str(tied), message] for message in ("a", "b")]
    entries.append([str(older), "d"])

    def respond(request: httpx.Request) -> httpx.Response:
        boundary = int(request.url.params["end"])
        visible = [entry for entry in entries if int(entry[0]) < boundary]
        return httpx.Response(
            200,
            json={
                "data": {
                    "result": [
                        {
                            "stream": {
                                "project_id": str(project_id),
                                "environment_id": str(environment_id),
                                "service_id": str(service_id),
                                "level": "warn",
                            },
                            "values": visible[: int(request.url.params["limit"])],
                        },
                        {
                            "stream": {
                                "project_id": str(project_id),
                                "environment_id": str(environment_id),
                                "service_id": str(service_id),
                                "level": "info",
                            },
                            "values": [[str(tied), "b"]],
                        },
                    ]
                }
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        explorer = explorer_with(client)
        body = LogSearch(
            project_id=project_id,
            environment_id=environment_id,
            service_ids=[service_id],
            start=end - timedelta(minutes=1),
            end=end,
            query="error",
            limit=2,
            cursor=None,
        )
        first = await explorer.logs(None, body)  # type: ignore[arg-type]
        second = await explorer.logs(
            None,  # type: ignore[arg-type]
            replace(body, cursor=first["next_cursor"]),
        )
    assert [item["message"] for item in first["items"]] == ["a", "b"]
    assert [item["message"] for item in second["items"]] == ["b", "d"]
    assert first["items"][-1]["level"] == "info"
    assert second["items"][0]["level"] == "warn"
    assert second["next_cursor"] is None
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        explorer = explorer_with(client)
        with pytest.raises(ValueError, match="Cursor does not match"):
            await explorer.logs(
                None,  # type: ignore[arg-type]
                replace(body, query="other", cursor=first["next_cursor"]),
            )


@pytest.mark.asyncio
@pytest.mark.case(id="INT-012")
async def test_tempo_cursor_validates_each_trace_and_pages_time_segments() -> None:
    project_id, environment_id, service_id = uuid7(), uuid7(), uuid7()
    end = datetime.now(UTC).replace(microsecond=0)
    start = end - timedelta(seconds=120)
    traces = [
        {
            "traceID": f"{index + 1:016x}",
            "startTimeUnixNano": str((int(end.timestamp()) - 1 - index) * 1_000_000_000),
        }
        for index in range(102)
    ]

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/search":
            low, high = int(request.url.params["start"]), int(request.url.params["end"])
            visible = [
                trace
                for trace in traces
                if low <= int(trace["startTimeUnixNano"]) // 1_000_000_000 < high
            ]
            return httpx.Response(200, json={"traces": visible[:101]})
        trace_id = request.url.path.rsplit("/", 1)[-1]
        foreign = trace_id == traces[4]["traceID"].zfill(32)
        attrs = {
            "project.id": str(uuid7() if foreign else project_id),
            "environment.id": str(environment_id),
            "service.id": str(service_id),
        }
        return httpx.Response(
            200,
            json={
                "batches": [
                    {
                        "resource": {
                            "attributes": [
                                {"key": key, "value": {"stringValue": value}}
                                for key, value in attrs.items()
                            ]
                        },
                        "scopeSpans": [
                            {"spans": [{"spanId": "root", "startTimeUnixNano": "1000000000"}]}
                        ],
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        explorer = explorer_with(client)
        seen: list[str] = []
        cursor = None
        for _ in range(4):
            page = await explorer.traces(
                None,  # type: ignore[arg-type]
                project_id,
                environment_id,
                service_id,
                start,
                end,
                cursor,
            )
            seen.extend(item["trace_id"] for item in page["items"])
            cursor = page["next_cursor"]
            if cursor is None:
                break
    assert len(seen) == 101
    assert len(set(seen)) == 101
    assert traces[4]["traceID"].zfill(32) not in seen
    assert cursor is None


@pytest.mark.asyncio
@pytest.mark.case(id="INT-013")
async def test_tempo_rejects_saturated_one_second_interval() -> None:
    project_id, environment_id, service_id = uuid7(), uuid7(), uuid7()
    end = datetime.now(UTC).replace(microsecond=0)

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/search"
        return httpx.Response(
            200,
            json={
                "traces": [
                    {
                        "traceID": f"{index:016x}",
                        "startTimeUnixNano": str((int(end.timestamp()) - 1) * 1_000_000_000),
                    }
                    for index in range(101)
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        explorer = explorer_with(client)
        with pytest.raises(ValueError, match="too dense"):
            await explorer.traces(
                None,  # type: ignore[arg-type]
                project_id,
                environment_id,
                service_id,
                end - timedelta(seconds=1),
                end,
            )
