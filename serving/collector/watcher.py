"""PostgreSQL SKIP LOCKED channel leasing, concurrency cap, and reconnect lifecycle."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Event
from time import monotonic
from typing import Any, Protocol
from uuid import uuid4

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from serving.common.config import Settings
from serving.common.storage import normalize_uuid_str

from .tiktok import RateLimitBackoffError, compute_backoff_sec

logger = logging.getLogger(__name__)

COLLECTOR_MAX_CONCURRENT_SETTING_KEY = "collector.max_concurrent_recordings"
SKIP_REASON_CONCURRENCY_LIMIT = "CONCURRENCY_LIMIT_REACHED"
SKIP_REASON_OFFLINE = "OFFLINE"
SKIP_REASON_DISABLED = "DISABLED"
SKIP_REASON_BACKOFF = "BACKOFF"
SKIP_REASON_POLL_ERROR = "POLL_ERROR"

_PRIORITY_RANK = {"high": 1, "normal": 2, "low": 3}

CLAIM_CHANNELS_SQL = """
SELECT id, unique_id, display_name, priority, group_name, poll_interval_sec, lease_owner, lease_expires_at
FROM channels
WHERE enabled = TRUE
  AND (
      lease_expires_at IS NULL
      OR lease_expires_at < NOW()
      OR lease_owner = :lease_owner
  )
  AND (last_checked_at IS NULL OR last_checked_at + make_interval(secs => poll_interval_sec) <= NOW())
ORDER BY
    CASE priority WHEN 'high' THEN 1 WHEN 'normal' THEN 2 ELSE 3 END ASC,
    CASE WHEN lease_owner = :lease_owner AND lease_expires_at >= NOW() THEN 1 ELSE 0 END ASC,
    last_checked_at NULLS FIRST,
    id
LIMIT :limit
FOR UPDATE SKIP LOCKED
"""

RENEW_LEASE_SQL = """
UPDATE channels
SET lease_expires_at = NOW() + make_interval(secs => :lease_ttl_sec),
    updated_at = NOW()
WHERE id = :channel_id AND lease_owner = :lease_owner AND enabled = TRUE
  AND lease_expires_at > clock_timestamp()
RETURNING id
"""

RELEASE_LEASE_SQL = """
UPDATE channels
SET lease_owner = NULL,
    lease_expires_at = NULL,
    active_session_id = NULL,
    live_status = :live_status,
    last_error = :last_error,
    skip_reason = :skip_reason,
    updated_at = NOW()
WHERE id = :channel_id AND (lease_owner = :lease_owner OR lease_owner IS NULL)
"""

_MARK_LEASED_SQL = """
UPDATE channels
SET lease_owner = :lease_owner,
    lease_expires_at = NOW() + make_interval(secs => :lease_ttl_sec),
    last_checked_at = NOW(),
    skip_reason = NULL,
    updated_at = NOW()
WHERE id = :channel_id
"""

_INSERT_SESSION_SQL = """
INSERT INTO sessions (id, channel_id, source_mode, room_id, room_title, status, ws_status)
VALUES (:session_id, :channel_id, :source_mode, :room_id, :room_title, 'RECORDING', :ws_status)
ON CONFLICT (id) DO NOTHING
"""

_MARK_CHANNEL_RECORDING_SQL = """
UPDATE channels
SET active_session_id = :session_id,
    live_status = 'RECORDING',
    last_live_at = NOW(),
    last_error = NULL,
    skip_reason = NULL,
    updated_at = NOW()
WHERE id = :channel_id
"""

_CLEAR_CHANNEL_SESSION_SQL = """
UPDATE channels
SET active_session_id = NULL,
    live_status = :live_status,
    last_error = :last_error,
    skip_reason = :skip_reason,
    updated_at = NOW()
WHERE id = :channel_id
"""

_LOCK_LEASE_SQL = """
SELECT id FROM channels
WHERE id = :channel_id AND enabled = TRUE AND lease_owner = :lease_owner
  AND lease_expires_at > clock_timestamp()
FOR UPDATE
"""

_LOCK_SESSION_SQL = """
SELECT id FROM channels
WHERE id = :channel_id AND lease_owner = :lease_owner
  AND lease_expires_at > clock_timestamp()
  AND active_session_id = :session_id
FOR UPDATE
"""


def _is_sqlite(target: Any) -> bool:
    dialect = getattr(target, "dialect", None)
    return getattr(dialect, "name", None) == "sqlite"


def _parse_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        parsed = datetime.fromisoformat(stripped.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    return None


def _default_skip_reason(live_status: str, skip_reason: str | None) -> str | None:
    if skip_reason is not None:
        return skip_reason
    if live_status == "ERROR":
        return SKIP_REASON_POLL_ERROR
    if live_status == "OFFLINE":
        return SKIP_REASON_OFFLINE
    return None


class LeaseLost(RuntimeError):
    """This replica no longer has authority to capture or publish for the channel."""


@dataclass(frozen=True)
class SessionFence:
    """Serialize live publication with lease takeover on the channel row."""

    store: PostgresChannelStore
    channel_id: str
    lease_owner: str
    session_id: str

    @contextmanager
    def transaction(self) -> Iterator[Connection]:
        """Hold the verified channel lease until the guarded operation commits."""
        with self.store.lock_lease(self.channel_id, self.lease_owner, self.session_id) as connection:
            yield connection


@dataclass(frozen=True)
class ChannelLease:
    """One channel row claimed by a collector replica."""

    channel_id: str
    unique_id: str
    display_name: str | None = None
    poll_interval_sec: int = 30
    lease_owner: str = ""
    lease_expires_at: datetime | None = None
    priority: str = "normal"
    group_name: str | None = None


@dataclass(frozen=True)
class PreparedCapture:
    """Live room metadata and a callback to start capture after session creation."""

    start: Callable[[str], None]
    room_id: str | None = None
    room_title: str | None = None


class ChannelStoreProtocol(Protocol):
    """Storage seam shared by PostgreSQL and in-memory test stores."""

    def claim_channels(self, *, lease_owner: str, limit: int, lease_ttl_sec: int) -> list[ChannelLease]: ...

    def renew_lease(self, *, channel_id: str, lease_owner: str, lease_ttl_sec: int) -> bool: ...

    def release_lease(
        self,
        *,
        channel_id: str,
        lease_owner: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
    ) -> None: ...

    def create_session(
        self,
        *,
        session_id: str,
        channel_id: str | None,
        source_mode: str,
        room_id: str | None = None,
        room_title: str | None = None,
        ws_status: str = "CONNECTED",
    ) -> str: ...

    def mark_channel_recording(self, *, channel_id: str, session_id: str) -> None: ...

    def clear_channel_session(
        self,
        *,
        channel_id: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
    ) -> None: ...


class PostgresChannelStore:
    """Channel store backed by a SQLAlchemy engine using SKIP LOCKED leases."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    @contextmanager
    def lock_lease(
        self, channel_id: str, lease_owner: str, session_id: str | None = None,
    ) -> Iterator[Connection]:
        """Lock and recheck the lease using the database's current wall clock."""
        params = {"channel_id": channel_id, "lease_owner": lease_owner, "session_id": session_id}
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                if session_id is None:
                    row = connection.execute(
                        text(
                            "SELECT id, lease_expires_at, active_session_id FROM channels "
                            "WHERE id = :channel_id AND enabled = 1 AND lease_owner = :lease_owner"
                        ),
                        {"channel_id": channel_id, "lease_owner": lease_owner},
                    ).mappings().first()
                else:
                    row = connection.execute(
                        text(
                            "SELECT id, lease_expires_at, active_session_id FROM channels "
                            "WHERE id = :channel_id AND lease_owner = :lease_owner"
                        ),
                        {"channel_id": channel_id, "lease_owner": lease_owner},
                    ).mappings().first()
                expires = _parse_utc(row["lease_expires_at"]) if row is not None else None
                if (
                    row is None
                    or expires is None
                    or expires <= datetime.now(UTC)
                    or (session_id is not None and str(row["active_session_id"] or "") != session_id)
                ):
                    raise LeaseLost("Live channel lease is no longer current.")
            else:
                statement = text(_LOCK_LEASE_SQL if session_id is None else _LOCK_SESSION_SQL)
                if connection.execute(statement, params).first() is None:
                    raise LeaseLost("Live channel lease is no longer current.")
            yield connection

    def bind_live_session(
        self, *, lease: ChannelLease, lease_owner: str, session_id: str,
        room_id: str | None, room_title: str | None,
    ) -> None:
        """Insert and bind a new session atomically under the current lease."""
        with self.lock_lease(lease.channel_id, lease_owner) as connection:
            inserted = connection.execute(text(_INSERT_SESSION_SQL), {
                "session_id": session_id, "channel_id": lease.channel_id, "source_mode": "live",
                "room_id": room_id, "room_title": room_title, "ws_status": "CONNECTED",
            })
            if inserted.rowcount != 1:
                raise ValueError("Live session ID must be new.")
            if _is_sqlite(connection):
                now_iso = datetime.now(UTC).isoformat()
                connection.execute(
                    text(
                        "UPDATE channels SET active_session_id = :session_id, live_status = 'RECORDING', "
                        "last_live_at = :now, last_error = NULL, skip_reason = NULL, updated_at = :now "
                        "WHERE id = :channel_id"
                    ),
                    {"channel_id": lease.channel_id, "session_id": session_id, "now": now_iso},
                )
            else:
                connection.execute(text(_MARK_CHANNEL_RECORDING_SQL), {
                    "channel_id": lease.channel_id, "session_id": session_id,
                })

    def get_max_concurrent_recordings(self, *, default: int) -> int:
        """Read runtime concurrency limit from ``system_settings``, falling back to ``default``."""
        try:
            with self._engine.connect() as connection:
                raw = connection.execute(
                    text("SELECT value_json FROM system_settings WHERE key = :key"),
                    {"key": COLLECTOR_MAX_CONCURRENT_SETTING_KEY},
                ).scalar_one_or_none()
        except SQLAlchemyError:
            return default
        if raw is None:
            return default
        parsed: Any = raw
        if isinstance(raw, str):
            try:
                parsed = json.loads(raw)
            except ValueError:
                return default
        if isinstance(parsed, dict):
            parsed = parsed.get("max_concurrent_recordings")
        if isinstance(parsed, bool) or not isinstance(parsed, int) or not (1 <= parsed <= 64):
            return default
        return parsed

    def sync_skip_reasons(
        self,
        *,
        active_channel_ids: set[str],
        backed_off_ids: set[str],
        at_capacity: bool,
    ) -> None:
        """Synchronize ``channels.skip_reason`` for disabled, active, backed-off, and deferred rows."""
        now_utc = datetime.now(UTC)
        with self._engine.begin() as connection:
            sqlite_mode = _is_sqlite(connection)
            now_param: Any = now_utc.isoformat() if sqlite_mode else now_utc
            rows = connection.execute(
                text("SELECT id, enabled, lease_owner, lease_expires_at, skip_reason FROM channels")
            ).mappings().all()
            for row in rows:
                cid = str(row["id"])
                enabled = bool(row["enabled"])
                current_skip = row["skip_reason"]
                desired: str | None = current_skip
                if not enabled:
                    desired = SKIP_REASON_DISABLED
                elif cid in active_channel_ids:
                    desired = None
                elif cid in backed_off_ids:
                    desired = SKIP_REASON_BACKOFF
                elif at_capacity:
                    lease_exp = _parse_utc(row["lease_expires_at"])
                    other_active = row["lease_owner"] is not None and lease_exp is not None and lease_exp >= now_utc
                    if not other_active:
                        desired = SKIP_REASON_CONCURRENCY_LIMIT
                elif current_skip == SKIP_REASON_CONCURRENCY_LIMIT:
                    desired = None
                if desired != current_skip:
                    connection.execute(
                        text("UPDATE channels SET skip_reason = :skip_reason, updated_at = :now WHERE id = :id"),
                        {"id": cid, "skip_reason": desired, "now": now_param},
                    )

    def claim_channels(self, *, lease_owner: str, limit: int, lease_ttl_sec: int) -> list[ChannelLease]:
        if limit <= 0:
            return []
        if not isinstance(lease_owner, str) or not lease_owner.strip():
            raise ValueError("lease_owner must be a non-empty string")
        if isinstance(lease_ttl_sec, bool) or not isinstance(lease_ttl_sec, int) or lease_ttl_sec <= 0:
            raise ValueError("lease_ttl_sec must be a positive integer")
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                now_utc = datetime.now(UTC)
                expires_utc = now_utc + timedelta(seconds=lease_ttl_sec)
                candidates = connection.execute(
                    text(
                        "SELECT id, unique_id, display_name, priority, group_name, poll_interval_sec, "
                        "lease_owner, lease_expires_at, last_checked_at "
                        "FROM channels WHERE enabled = 1"
                    )
                ).mappings().all()
                eligible: list[Any] = []
                for row in candidates:
                    lease_exp = _parse_utc(row["lease_expires_at"])
                    owner = row["lease_owner"]
                    if lease_exp is not None and lease_exp >= now_utc and owner != lease_owner:
                        continue
                    last_chk = _parse_utc(row["last_checked_at"])
                    poll_sec = int(row["poll_interval_sec"] or 30)
                    if last_chk is not None and last_chk + timedelta(seconds=poll_sec) > now_utc:
                        continue
                    eligible.append(row)
                eligible.sort(
                    key=lambda row: (
                        _PRIORITY_RANK.get(str(row["priority"] or "normal"), 3),
                        1
                        if (
                            row["lease_owner"] == lease_owner
                            and (lease_exp := _parse_utc(row["lease_expires_at"])) is not None
                            and lease_exp >= now_utc
                        )
                        else 0,
                        0 if row["last_checked_at"] is None else 1,
                        _parse_utc(row["last_checked_at"]) or datetime.min.replace(tzinfo=UTC),
                        str(row["id"]),
                    )
                )
                selected = eligible[:limit]
                leases: list[ChannelLease] = []
                now_iso = now_utc.isoformat()
                expires_iso = expires_utc.isoformat()
                for row in selected:
                    channel_id = str(row["id"])
                    connection.execute(
                        text(
                            "UPDATE channels SET lease_owner = :lease_owner, lease_expires_at = :expires_at, "
                            "last_checked_at = :now, skip_reason = NULL, updated_at = :now WHERE id = :channel_id"
                        ),
                        {
                            "channel_id": channel_id,
                            "lease_owner": lease_owner,
                            "expires_at": expires_iso,
                            "now": now_iso,
                        },
                    )
                    leases.append(
                        ChannelLease(
                            channel_id=channel_id,
                            unique_id=str(row["unique_id"]),
                            display_name=row.get("display_name"),
                            poll_interval_sec=int(row.get("poll_interval_sec") or 30),
                            lease_owner=lease_owner,
                            lease_expires_at=expires_utc,
                            priority=str(row.get("priority") or "normal"),
                            group_name=row.get("group_name"),
                        )
                    )
                return leases

            rows = (
                connection.execute(
                    text(CLAIM_CHANNELS_SQL),
                    {"lease_owner": lease_owner, "limit": limit},
                )
                .mappings()
                .all()
            )
            leases = []
            for row in rows:
                channel_id = str(row.get("channel_id") or row["id"])
                connection.execute(
                    text(_MARK_LEASED_SQL),
                    {
                        "channel_id": channel_id,
                        "lease_owner": lease_owner,
                        "lease_ttl_sec": lease_ttl_sec,
                    },
                )
                leases.append(
                    ChannelLease(
                        channel_id=channel_id,
                        unique_id=str(row["unique_id"]),
                        display_name=row.get("display_name"),
                        poll_interval_sec=int(row.get("poll_interval_sec") or 30),
                        lease_owner=str(row.get("lease_owner") or lease_owner),
                        lease_expires_at=row.get("lease_expires_at"),
                        priority=str(row.get("priority") or "normal"),
                        group_name=row.get("group_name"),
                    )
                )
        return leases

    def renew_lease(self, *, channel_id: str, lease_owner: str, lease_ttl_sec: int) -> bool:
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                now_utc = datetime.now(UTC)
                row = connection.execute(
                    text(
                        "SELECT lease_expires_at FROM channels "
                        "WHERE id = :channel_id AND lease_owner = :lease_owner AND enabled = 1"
                    ),
                    {"channel_id": channel_id, "lease_owner": lease_owner},
                ).mappings().first()
                expires = _parse_utc(row["lease_expires_at"]) if row is not None else None
                if row is None or expires is None or expires <= now_utc:
                    return False
                new_exp = (now_utc + timedelta(seconds=lease_ttl_sec)).isoformat()
                connection.execute(
                    text("UPDATE channels SET lease_expires_at = :exp, updated_at = :now WHERE id = :channel_id"),
                    {"exp": new_exp, "now": now_utc.isoformat(), "channel_id": channel_id},
                )
                return True
            result = connection.execute(
                text(RENEW_LEASE_SQL),
                {"channel_id": channel_id, "lease_owner": lease_owner, "lease_ttl_sec": lease_ttl_sec},
            )
            return result.rowcount > 0

    def is_channel_disabled(self, *, channel_id: str, lease_owner: str) -> bool:
        """Return True when the channel was disabled while this owner still holds a live lease."""
        with self._engine.connect() as connection:
            if _is_sqlite(connection):
                now_utc = datetime.now(UTC)
                row = connection.execute(
                    text(
                        "SELECT lease_expires_at FROM channels "
                        "WHERE id = :channel_id AND lease_owner = :lease_owner AND enabled = 0"
                    ),
                    {"channel_id": channel_id, "lease_owner": lease_owner},
                ).mappings().first()
                expires = _parse_utc(row["lease_expires_at"]) if row is not None else None
                return row is not None and expires is not None and expires > now_utc
            row = connection.execute(
                text(
                    "SELECT id FROM channels "
                    "WHERE id = :channel_id AND lease_owner = :lease_owner AND enabled = FALSE "
                    "AND lease_expires_at > clock_timestamp()"
                ),
                {"channel_id": channel_id, "lease_owner": lease_owner},
            ).first()
            return row is not None

    def fail_session(self, *, session_id: str, error_message: str) -> None:
        """Mark an unstarted or zero-segment active session as FAILED."""
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                now_iso = datetime.now(UTC).isoformat()
                connection.execute(
                    text(
                        "UPDATE sessions SET status = 'FAILED', ended_at = :now, updated_at = :now, "
                        "error_message = COALESCE(:error_message, error_message) "
                        "WHERE id = :session_id AND total_segments = 0 "
                        "AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
                    ),
                    {"session_id": session_id, "error_message": error_message, "now": now_iso},
                )
            else:
                connection.execute(
                    text(
                        "UPDATE sessions SET status = 'FAILED', ended_at = NOW(), updated_at = NOW(), "
                        "error_message = COALESCE(:error_message, error_message) "
                        "WHERE id = :session_id AND total_segments = 0 "
                        "AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
                    ),
                    {"session_id": session_id, "error_message": error_message},
                )

    def release_lease(
        self,
        *,
        channel_id: str,
        lease_owner: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
        skip_reason: str | None = None,
    ) -> None:
        resolved_skip = _default_skip_reason(live_status, skip_reason)
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                connection.execute(
                    text(
                        "UPDATE channels SET lease_owner = NULL, lease_expires_at = NULL, "
                        "active_session_id = NULL, live_status = :live_status, last_error = :last_error, "
                        "skip_reason = :skip_reason, updated_at = :now "
                        "WHERE id = :channel_id AND (lease_owner = :lease_owner OR lease_owner IS NULL)"
                    ),
                    {
                        "channel_id": channel_id,
                        "lease_owner": lease_owner,
                        "live_status": live_status,
                        "last_error": last_error,
                        "skip_reason": resolved_skip,
                        "now": datetime.now(UTC).isoformat(),
                    },
                )
            else:
                connection.execute(
                    text(RELEASE_LEASE_SQL),
                    {
                        "channel_id": channel_id,
                        "lease_owner": lease_owner,
                        "live_status": live_status,
                        "last_error": last_error,
                        "skip_reason": resolved_skip,
                    },
                )

    def create_session(
        self,
        *,
        session_id: str,
        channel_id: str | None,
        source_mode: str,
        room_id: str | None = None,
        room_title: str | None = None,
        ws_status: str = "CONNECTED",
    ) -> str:
        canonical = normalize_uuid_str(session_id, "session_id")
        if source_mode not in {"live", "replay"}:
            raise ValueError("source_mode must be 'live' or 'replay'")
        with self._engine.begin() as connection:
            connection.execute(
                text(_INSERT_SESSION_SQL),
                {
                    "session_id": canonical,
                    "channel_id": channel_id,
                    "source_mode": source_mode,
                    "room_id": room_id,
                    "room_title": room_title,
                    "ws_status": ws_status,
                },
            )
        return canonical

    def mark_channel_recording(self, *, channel_id: str, session_id: str) -> None:
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                now_iso = datetime.now(UTC).isoformat()
                connection.execute(
                    text(
                        "UPDATE channels SET active_session_id = :session_id, live_status = 'RECORDING', "
                        "last_live_at = :now, last_error = NULL, skip_reason = NULL, updated_at = :now "
                        "WHERE id = :channel_id"
                    ),
                    {"channel_id": channel_id, "session_id": session_id, "now": now_iso},
                )
            else:
                connection.execute(
                    text(_MARK_CHANNEL_RECORDING_SQL),
                    {"channel_id": channel_id, "session_id": session_id},
                )

    def clear_channel_session(
        self,
        *,
        channel_id: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
        skip_reason: str | None = None,
    ) -> None:
        resolved_skip = _default_skip_reason(live_status, skip_reason)
        with self._engine.begin() as connection:
            if _is_sqlite(connection):
                connection.execute(
                    text(
                        "UPDATE channels SET active_session_id = NULL, live_status = :live_status, "
                        "last_error = :last_error, skip_reason = :skip_reason, updated_at = :now "
                        "WHERE id = :channel_id"
                    ),
                    {
                        "channel_id": channel_id,
                        "live_status": live_status,
                        "last_error": last_error,
                        "skip_reason": resolved_skip,
                        "now": datetime.now(UTC).isoformat(),
                    },
                )
            else:
                connection.execute(
                    text(_CLEAR_CHANNEL_SESSION_SQL),
                    {
                        "channel_id": channel_id,
                        "live_status": live_status,
                        "last_error": last_error,
                        "skip_reason": resolved_skip,
                    },
                )


class ChannelWatcher:
    """Claim watched channels within a concurrency cap and start fresh sessions."""

    def __init__(
        self,
        *,
        settings: Settings,
        store: ChannelStoreProtocol,
        session_runner: Callable[[ChannelLease, str], Any] | None = None,
        probe_channel: Callable[[ChannelLease], Future[PreparedCapture | None]] | None = None,
        lease_owner: str | None = None,
        id_factory: Callable[[], str] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if not callable(session_runner) and not callable(probe_channel):
            raise ValueError("session_runner or probe_channel must be callable")
        self.settings = settings
        self.store = store
        self.session_runner = session_runner
        self._probe_channel = probe_channel
        self._pending_probes: dict[str, Future[PreparedCapture | None]] = {}
        self._lease_owner = lease_owner or f"collector-{uuid4()}"
        self._id_factory = id_factory or (lambda: str(uuid4()))
        self._clock = clock or monotonic
        self._reload_interval_sec = max(1, min(5, int(settings.collector_reload_interval_sec)))
        self._max_concurrent = max(1, int(settings.collector_max_concurrent_channels))
        self._lease_ttl_sec = max(1, int(settings.collector_lease_ttl_sec))
        self._active_sessions: dict[str, str] = {}
        self._active_leases: dict[str, ChannelLease] = {}
        self._backoff_attempts: dict[str, int] = {}
        self._backoff_until: dict[str, float] = {}
        self._stopping = Event()

    @property
    def reload_interval_sec(self) -> int:
        return self._reload_interval_sec

    @property
    def active_session_ids(self) -> dict[str, str]:
        return dict(self._active_sessions)

    @property
    def lease_owner(self) -> str:
        return self._lease_owner

    def start_channel_session(self, lease: ChannelLease, capture: PreparedCapture | None = None) -> str:
        """Create a brand-new session and start its capture runner."""
        session_id = normalize_uuid_str(self._id_factory(), "session_id")
        room_id = capture.room_id if capture else None
        room_title = capture.room_title if capture else None
        if isinstance(self.store, PostgresChannelStore):
            self.store.bind_live_session(
                lease=lease, lease_owner=self._lease_owner, session_id=session_id,
                room_id=room_id, room_title=room_title,
            )
        else:
            self.store.create_session(
                session_id=session_id, channel_id=lease.channel_id, source_mode="live",
                room_id=room_id, room_title=room_title,
            )
            self.store.mark_channel_recording(channel_id=lease.channel_id, session_id=session_id)
        self._active_sessions[lease.channel_id] = session_id
        self._active_leases[lease.channel_id] = lease
        self._backoff_until.pop(lease.channel_id, None)
        try:
            if capture is not None:
                capture.start(session_id)
            elif self.session_runner is not None:
                self.session_runner(lease, session_id)
        except Exception as exc:
            self._active_sessions.pop(lease.channel_id, None)
            self._active_leases.pop(lease.channel_id, None)
            fail_fn = getattr(self.store, "fail_session", None)
            if callable(fail_fn):
                try:
                    fail_fn(session_id=session_id, error_message=type(exc).__name__)
                except Exception:
                    logger.warning("Failed to mark aborted session %s as FAILED", session_id)
            raise
        return session_id

    def _reload_max_concurrent(self) -> int:
        default_cap = max(1, int(self.settings.collector_max_concurrent_channels))
        getter = getattr(self.store, "get_max_concurrent_recordings", None)
        if callable(getter):
            try:
                self._max_concurrent = max(1, int(getter(default=default_cap)))
            except Exception:
                self._max_concurrent = default_cap
        return self._max_concurrent

    def _sync_skip_reasons(self, now: float) -> None:
        sync_fn = getattr(self.store, "sync_skip_reasons", None)
        if not callable(sync_fn):
            return
        backed_off_ids = {cid for cid in list(self._backoff_until) if self._is_backed_off(cid, now)}
        sync_fn(
            active_channel_ids=set(self._active_leases),
            backed_off_ids=backed_off_ids,
            at_capacity=len(self._active_leases) >= self._max_concurrent,
        )

    def poll_once(self) -> list[tuple[ChannelLease, str]]:
        """Reload concurrency cap, claim available channels by priority, and sync skip reasons."""
        self._reload_max_concurrent()
        claimed: list[tuple[ChannelLease, str]] = []
        for channel_id, future in list(self._pending_probes.items()):
            if not future.done():
                continue
            del self._pending_probes[channel_id]
            lease = self._active_leases[channel_id]
            try:
                capture = future.result()
                if capture is None:
                    self.handle_channel_disconnect(channel_id)
                else:
                    claimed.append((lease, self.start_channel_session(lease, capture)))
            except Exception as exc:
                self.handle_channel_disconnect(channel_id, error=exc)

        now = self._clock()
        available = max(0, self._max_concurrent - len(self._active_leases))
        if available > 0:
            leases = self.store.claim_channels(
                lease_owner=self._lease_owner,
                limit=available,
                lease_ttl_sec=self._lease_ttl_sec,
            )
            for lease in leases:
                if lease.channel_id in self._active_leases:
                    continue
                if self._is_backed_off(lease.channel_id, now):
                    self._release_claimed_lease(
                        lease.channel_id,
                        "channel in backoff",
                        skip_reason=SKIP_REASON_BACKOFF,
                    )
                    continue
                try:
                    if self._probe_channel is None:
                        claimed.append((lease, self.start_channel_session(lease)))
                    else:
                        self._pending_probes[lease.channel_id] = self._probe_channel(lease)
                        self._active_leases[lease.channel_id] = lease
                except Exception as exc:
                    logger.warning("Failed to start channel session: %s", type(exc).__name__)
                    self.handle_channel_disconnect(lease.channel_id, error=exc)
                    continue
        self._sync_skip_reasons(now)
        return claimed

    def _is_backed_off(self, channel_id: str, now: float) -> bool:
        until = self._backoff_until.get(channel_id)
        return until is not None and now < until

    def _release_claimed_lease(
        self,
        channel_id: str,
        reason: str,
        *,
        skip_reason: str | None = None,
    ) -> None:
        try:
            kwargs: dict[str, Any] = {
                "channel_id": channel_id,
                "lease_owner": self._lease_owner,
                "live_status": "OFFLINE",
                "last_error": reason,
            }
            if isinstance(self.store, PostgresChannelStore) and skip_reason is not None:
                kwargs["skip_reason"] = skip_reason
            self.store.release_lease(**kwargs)
        except Exception:
            logger.warning("Failed to release channel lease")

    def compute_channel_backoff_sec(self, channel_id: str, exc: BaseException) -> float:
        """Return bounded exponential backoff for the channel's current failure count."""
        attempt = max(1, self._backoff_attempts.get(channel_id, 1))
        del exc
        return compute_backoff_sec(attempt, base_sec=2.0, max_sec=300.0)

    def handle_channel_disconnect(
        self,
        channel_id: str,
        *,
        error: BaseException | None = None,
        skip_reason: str | None = None,
    ) -> None:
        """Release a channel lease and schedule backoff when an error is present."""
        self._active_sessions.pop(channel_id, None)
        self._active_leases.pop(channel_id, None)
        future = self._pending_probes.pop(channel_id, None)
        if future is not None:
            future.cancel()
        live_status = "ERROR" if error is not None else "OFFLINE"
        last_error = type(error).__name__ if error is not None else None
        resolved_skip_reason = skip_reason if skip_reason is not None else SKIP_REASON_OFFLINE
        if error is not None:
            self._backoff_attempts[channel_id] = self._backoff_attempts.get(channel_id, 0) + 1
            backoff = self.compute_channel_backoff_sec(channel_id, error)
            self._backoff_until[channel_id] = self._clock() + backoff
            if skip_reason is None:
                resolved_skip_reason = (
                    SKIP_REASON_BACKOFF if isinstance(error, RateLimitBackoffError) else SKIP_REASON_POLL_ERROR
                )
        else:
            self._backoff_attempts.pop(channel_id, None)
            self._backoff_until.pop(channel_id, None)
        try:
            kwargs: dict[str, Any] = {
                "channel_id": channel_id,
                "lease_owner": self._lease_owner,
                "live_status": live_status,
                "last_error": last_error,
            }
            if isinstance(self.store, PostgresChannelStore):
                kwargs["skip_reason"] = resolved_skip_reason
            self.store.release_lease(**kwargs)
        except Exception:
            logger.warning("Failed to release channel lease")

    def renew_active_leases(
        self,
        on_lost: Callable[[str], None] | None = None,
        on_disabled: Callable[[str], bool] | None = None,
    ) -> list[str]:
        """Renew every active lease and return channels whose lease was genuinely lost."""
        lost: list[str] = []
        for channel_id in list(self._active_leases):
            try:
                renewed = self.store.renew_lease(
                    channel_id=channel_id,
                    lease_owner=self._lease_owner,
                    lease_ttl_sec=self._lease_ttl_sec,
                )
            except Exception:
                renewed = False
            if not renewed:
                disabled_fn = getattr(self.store, "is_channel_disabled", None)
                is_disabled = False
                if callable(disabled_fn):
                    try:
                        is_disabled = bool(
                            disabled_fn(channel_id=channel_id, lease_owner=self._lease_owner)
                        )
                    except Exception:
                        is_disabled = False
                if is_disabled:
                    if on_disabled is not None and on_disabled(channel_id):
                        continue
                    self.handle_channel_disconnect(
                        channel_id,
                        error=None,
                        skip_reason=SKIP_REASON_DISABLED,
                    )
                    continue
                lost.append(channel_id)
                if on_lost is not None:
                    on_lost(channel_id)
                self.handle_channel_disconnect(channel_id, error=LeaseLost("Live channel lease renewal failed."))
        return lost

    def stop(self) -> None:
        self._stopping.set()

    def release_all(self) -> None:
        """Release this replica's leases after stopping its capture tasks."""
        for channel_id in list(self._active_leases):
            self.handle_channel_disconnect(channel_id)

    def run_forever(self) -> None:
        """Poll for channels and renew leases at the <= 5s reload cadence."""
        while not self._stopping.is_set():
            try:
                self.poll_once()
            except Exception as exc:
                logger.warning("Channel poll failed: %s", type(exc).__name__)
            try:
                self.renew_active_leases()
            except Exception as exc:
                logger.warning("Lease renewal failed: %s", type(exc).__name__)
            self._stopping.wait(self._reload_interval_sec)
