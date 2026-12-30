"""Non-blocking, failure-isolated per-stage pipeline trace recording and sanitization."""

from __future__ import annotations

import logging
import math
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine

from serving.common.db import insert_trace_event

logger = logging.getLogger(__name__)

BANNED_MEDIA_KEYS = frozenset(
    {
        "video_bytes",
        "audio_bytes",
        "raw_pcm",
        "base64_video",
        "base64_audio",
        "frame_bytes",
        "base64_frame",
        "image_vector_bytes",
    }
)

SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "token",
        "password",
        "authorization",
        "secret",
        "private_key",
        "access_key",
        "refresh_token",
        "sessionid",
        "tiktok_sessionid",
        "sign_api_key",
        "deepgram_api_key",
        "azure_speech_key",
        "vlm_api_key",
        "stt_api_key",
        "postgres_password",
        "minio_root_password",
        "google_application_credentials",
        "viewer_id",
        "viewer_username",
        "username",
    }
)

_SECRET_VALUE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----.*?-----END [^-]+-----", re.DOTALL), "[REDACTED]"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{12,}\b"), "[REDACTED]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED]"),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._-]{8,}"), "Bearer [REDACTED]"),
    (re.compile(r"(?i)\b(api_key|token|password|secret|authorization)\s*[:=]\s*\S+"), r"\1=[REDACTED]"),
)

_TRACEBACK_HEADER_RE = re.compile(r"Traceback \(most recent call last\):", re.IGNORECASE)
_TRACEBACK_FILE_LINE_RE = re.compile(r'^\s*File ".*", line \d+.*$')
_MAX_METADATA_STR_LEN = 256


def _is_blocked_key(key: str) -> bool:
    lowered = key.strip().lower()
    if lowered in BANNED_MEDIA_KEYS or lowered in SENSITIVE_KEYS:
        return True
    if lowered.endswith(("_api_key", "_password", "_secret", "_token")):
        return True
    return False


def _redact_secrets(text: str) -> str:
    cleaned = text
    for pattern, replacement in _SECRET_VALUE_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    return cleaned


def _truncate_text(text: str, max_len: int) -> str:
    if max_len <= 0:
        return ""
    if len(text) <= max_len:
        return text
    if max_len <= 3:
        return text[:max_len]
    return text[: max_len - 3] + "..."


def _sanitize_value(value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return None
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.isoformat()
    if isinstance(value, Path):
        return _truncate_text(_redact_secrets(str(value)), _MAX_METADATA_STR_LEN)
    if isinstance(value, str):
        return _truncate_text(_redact_secrets(value), _MAX_METADATA_STR_LEN)
    if isinstance(value, Mapping):
        sanitized: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            key_str = str(raw_key)
            if _is_blocked_key(key_str):
                continue
            if isinstance(raw_val, (bytes, bytearray, memoryview)):
                continue
            cleaned_val = _sanitize_value(raw_val)
            if cleaned_val is None and raw_val is not None:
                continue
            sanitized[key_str] = cleaned_val
        return sanitized
    if isinstance(value, (list, tuple, set)):
        items: list[Any] = []
        for item in value:
            if isinstance(item, (bytes, bytearray, memoryview)):
                continue
            cleaned_item = _sanitize_value(item)
            if cleaned_item is None and item is not None:
                continue
            items.append(cleaned_item)
        return items
    return _truncate_text(_redact_secrets(str(value)), _MAX_METADATA_STR_LEN)


def sanitize_trace_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    """Strip banned media, secret, PII, and raw byte values from trace metadata."""
    if metadata is None:
        return {}
    cleaned = _sanitize_value(dict(metadata))
    return cleaned if isinstance(cleaned, dict) else {}


def sanitize_error_message(error: str | BaseException | None, *, max_len: int = 500) -> str | None:
    """Redact tracebacks and secrets from an error string or exception and bound its length."""
    if error is None:
        return None
    if isinstance(error, BaseException):
        detail = str(error).strip()
        raw = f"{type(error).__name__}: {detail}" if detail else type(error).__name__
    else:
        raw = str(error)

    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    filtered: list[str] = []
    skip_next_code_line = False
    for line in lines:
        if _TRACEBACK_HEADER_RE.search(line):
            continue
        if _TRACEBACK_FILE_LINE_RE.match(line):
            skip_next_code_line = True
            continue
        if skip_next_code_line and not (":" in line and not line.startswith(" ")):
            skip_next_code_line = False
            continue
        skip_next_code_line = False
        filtered.append(line)

    if filtered:
        combined = " ".join(filtered[-2:]) if len(filtered) > 2 else " ".join(filtered)
    else:
        combined = " ".join(lines)

    combined = _TRACEBACK_HEADER_RE.sub("", combined)
    combined = re.sub(r"\s+", " ", _redact_secrets(combined)).strip()
    if not combined:
        return None
    return _truncate_text(combined, max_len)


def _normalize_utc(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def compute_duration_ms(start: datetime | str | None, end: datetime | str | None) -> int | None:
    """Compute non-negative elapsed milliseconds between two datetimes, or None if missing."""
    start_utc = _normalize_utc(start)
    end_utc = _normalize_utc(end)
    if start_utc is None or end_utc is None:
        return None
    return max(0, round((end_utc - start_utc).total_seconds() * 1000))


def _format_ts(value: datetime | str | None, *, is_sqlite: bool) -> Any:
    normalized = _normalize_utc(value)
    if normalized is None:
        return None
    return normalized.isoformat() if is_sqlite else normalized


def _clamp_non_negative_ms(value: int | None) -> int | None:
    if value is None:
        return None
    return max(0, int(value))


def record_trace_event(
    target: Engine | Connection | None,
    *,
    session_id: str | UUID,
    entity_type: str,
    entity_id: str,
    stage: str,
    service_name: str,
    status: str,
    worker_id: str | None = None,
    queued_at: datetime | str | None = None,
    started_at: datetime | str | None = None,
    finished_at: datetime | str | None = None,
    wait_ms: int | None = None,
    processing_ms: int | None = None,
    retry_count: int = 0,
    metadata_json: Mapping[str, Any] | None = None,
    error_message: str | BaseException | None = None,
) -> bool:
    """Persist one sanitized trace span without ever raising or poisoning outer transactions."""
    if target is None:
        return False
    try:
        dialect_obj = getattr(target, "dialect", None)
        is_sqlite = getattr(dialect_obj, "name", None) == "sqlite"

        resolved_wait_ms = (
            _clamp_non_negative_ms(wait_ms)
            if wait_ms is not None
            else compute_duration_ms(queued_at, started_at)
        )
        resolved_processing_ms = (
            _clamp_non_negative_ms(processing_ms)
            if processing_ms is not None
            else compute_duration_ms(started_at, finished_at)
        )

        payload: dict[str, Any] = {
            "session_id": str(session_id),
            "entity_type": entity_type,
            "entity_id": str(entity_id),
            "stage": stage,
            "service_name": service_name,
            "worker_id": worker_id,
            "status": status,
            "queued_at": _format_ts(queued_at, is_sqlite=is_sqlite),
            "started_at": _format_ts(started_at, is_sqlite=is_sqlite),
            "finished_at": _format_ts(finished_at, is_sqlite=is_sqlite),
            "wait_ms": resolved_wait_ms,
            "processing_ms": resolved_processing_ms,
            "retry_count": max(0, int(retry_count or 0)),
            "metadata_json": sanitize_trace_metadata(metadata_json),
            "error_message": sanitize_error_message(error_message),
        }

        if isinstance(target, Engine) or (hasattr(target, "connect") and not hasattr(target, "in_transaction")):
            with target.begin() as conn:
                insert_trace_event(conn, payload)
        elif hasattr(target, "in_transaction") and target.in_transaction():
            with target.begin_nested():
                insert_trace_event(target, payload)
        else:
            insert_trace_event(target, payload)
        return True
    except Exception as exc:
        logger.warning("Failed to record pipeline trace event (%s): %s", stage, type(exc).__name__)
        return False


@contextmanager
def trace_stage(
    target: Engine | Connection | None,
    *,
    session_id: str | UUID,
    entity_type: str,
    entity_id: str,
    stage: str,
    service_name: str,
    worker_id: str | None = None,
    queued_at: datetime | None = None,
    metadata_json: Mapping[str, Any] | None = None,
) -> Iterator[dict[str, Any]]:
    """Measure one stage execution and record SUCCEEDED/FAILED trace span on exit."""
    started_at = datetime.now(UTC)
    context: dict[str, Any] = {
        "retry_count": 0,
        "status": "SUCCEEDED",
        "metadata": dict(metadata_json or {}),
        "error": None,
    }
    try:
        yield context
    except Exception as exc:
        context["status"] = "FAILED"
        context["error"] = exc
        raise
    finally:
        finished_at = datetime.now(UTC)
        record_trace_event(
            target,
            session_id=session_id,
            entity_type=entity_type,
            entity_id=entity_id,
            stage=stage,
            service_name=service_name,
            worker_id=worker_id,
            status=str(context.get("status", "SUCCEEDED")),
            queued_at=queued_at,
            started_at=started_at,
            finished_at=finished_at,
            retry_count=int(context.get("retry_count", 0)),
            metadata_json=context.get("metadata"),
            error_message=context.get("error"),
        )
