import base64
import binascii
import hashlib
import json
from datetime import UTC, datetime, timedelta


def bounded_window(start: datetime, end: datetime) -> None:
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("A valid timezone-aware interval is required")
    if end - start > timedelta(hours=24) or end > datetime.now(UTC) + timedelta(minutes=1):
        raise ValueError("Query interval exceeds 24 hours")


def encode_cursor(kind: str, scope: str, position: object) -> str:
    payload = json.dumps(
        [kind, hashlib.sha256(scope.encode()).hexdigest(), position], separators=(",", ":")
    )
    return base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")


def decode_cursor(cursor: str, kind: str, scope: str) -> object:
    if len(cursor) > 2000:
        raise ValueError("Invalid cursor")
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        name, digest, position = json.loads(raw)
    except (binascii.Error, ValueError, UnicodeDecodeError, TypeError) as exc:
        raise ValueError("Invalid cursor") from exc
    if name != kind or digest != hashlib.sha256(scope.encode()).hexdigest():
        raise ValueError("Cursor does not match query")
    return position
