"""Extract bounded service edges from project and environment scoped Tempo traces."""

from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.errors import DependencyUnavailableError

from src.core.telemetry.client import nanoseconds, require_type


class TraceScopeError(ValueError):
    pass


def observation(spans: list[dict], edges: list[dict]) -> dict:
    times = [span["started_at"] for span in spans]
    return {"edges": edges, "window": {"from": min(times), "to": max(times)}}


def search_results(data: dict) -> list:
    # Tempo can omit an empty repeated field in a protobuf JSON response.
    if "traces" not in data and isinstance(data.get("metrics"), dict) and "error" not in data:
        return []
    return require_type(data.get("traces"), list)


def search_trace_id(trace: dict) -> str:
    value = require_type(trace, dict).get("traceID")
    trace_id = normalize_trace_id(require_type(value, str))
    if trace_id is None:
        raise DependencyUnavailableError("telemetry")
    return trace_id


def attributes(items: list[dict]) -> dict[str, str]:
    tags = {}
    for item in items:
        attr = require_type(item, dict)
        key = require_type(attr.get("key"), str)
        value = require_type(attr.get("value"), dict)
        if key in ("project.id", "environment.id", "service.id"):
            tags[key] = require_type(value.get("stringValue"), str)
    return tags


def parse_trace(
    data: dict, project_id: UUID, environment_id: UUID
) -> tuple[list[dict], list[dict]]:
    spans: list[dict] = []
    parents: dict[str, str] = {}
    batches = require_type(data.get("batches", data.get("resourceSpans")), list)
    if len(batches) > 100:
        raise ValueError("Trace resource limit exceeded")
    for batch in batches:
        resource = require_type(require_type(batch, dict).get("resource"), dict)
        tags = attributes(require_type(resource.get("attributes"), list))
        if tags.get("project.id") != str(project_id) or tags.get("environment.id") != str(
            environment_id
        ):
            raise TraceScopeError("Trace does not belong to project environment")
        try:
            service_id = UUID(tags["service.id"])
        except (KeyError, ValueError) as exc:
            raise DependencyUnavailableError("telemetry") from exc
        groups = batch.get("scopeSpans", batch.get("instrumentationLibrarySpans"))
        for group in require_type(groups, list):
            for span in require_type(require_type(group, dict).get("spans"), list):
                if len(spans) >= 1000:
                    raise ValueError("Trace span limit exceeded")
                span_id = require_type(require_type(span, dict).get("spanId"), str)
                parent = require_type(span.get("parentSpanId", ""), str) or None
                started = nanoseconds(span.get("startTimeUnixNano"))
                ended = nanoseconds(span.get("endTimeUnixNano", started))
                code = require_type(span.get("status", {}), dict).get("code", "unknown")
                if not span_id or type(code) not in (str, int):
                    raise DependencyUnavailableError("telemetry")
                spans.append(
                    {
                        "span_id": span_id,
                        "parent_span_id": parent,
                        "service_id": str(service_id),
                        "operation": require_type(span.get("name", ""), str)[:300],
                        "started_at": datetime.fromtimestamp(started / 1e9, UTC).isoformat(),
                        "duration_ms": max(0, (ended - started) / 1e6),
                        "status": str(code),
                    }
                )
                if parent:
                    parents[span_id] = parent
    if not spans:
        raise DependencyUnavailableError("telemetry")
    by_id = {span["span_id"]: span for span in spans}
    edges: dict[tuple[str, str], dict] = {}
    for span in spans:
        parent_span = by_id.get(parents.get(span["span_id"], ""))
        if parent_span is None or parent_span["service_id"] == span["service_id"]:
            continue
        key = (parent_span["service_id"], span["service_id"])
        if key not in edges or span["started_at"] > edges[key]["last_observed_at"]:
            edges[key] = {
                "from_service_id": key[0],
                "to_service_id": key[1],
                "last_observed_at": span["started_at"],
            }
        if len(edges) >= 500:
            break
    return spans, list(edges.values())


def normalize_trace_id(value: str) -> str | None:
    if 1 <= len(value) <= 32 and all(ch in "0123456789abcdef" for ch in value):
        return value.zfill(32)
    return None
