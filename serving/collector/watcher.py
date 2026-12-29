"""PostgreSQL SKIP LOCKED channel leasing, concurrency cap, and reconnect lifecycle."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from threading import Event
from time import monotonic
from typing import Any, Protocol
from uuid import uuid4

from sqlalchemy import Connection, text

from serving.common.config import Settings
from serving.common.storage import normalize_uuid_str

from .tiktok import compute_backoff_sec

logger = logging.getLogger(__name__)

CLAIM_CHANNELS_SQL = """
SELECT id, unique_id, display_name, poll_interval_sec, lease_owner, lease_expires_at
FROM channels
WHERE enabled = TRUE
  AND (
      lease_expires_at IS NULL
      OR lease_expires_at < NOW()
      OR lease_owner = :lease_owner
  )
  AND (last_checked_at IS NULL OR last_checked_at + make_interval(secs => poll_interval_sec) <= NOW())
ORDER BY (lease_owner = :lease_owner) NULLS FIRST, last_checked_at NULLS FIRST, id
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
    updated_at = NOW()
WHERE id = :channel_id AND lease_owner = :lease_owner
"""

_MARK_LEASED_SQL = """
UPDATE channels
SET lease_owner = :lease_owner,
    lease_expires_at = NOW() + make_interval(secs => :lease_ttl_sec),
    last_checked_at = NOW(),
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
    updated_at = NOW()
WHERE id = :channel_id
"""

_CLEAR_CHANNEL_SESSION_SQL = """
UPDATE channels
SET active_session_id = NULL,
    live_status = :live_status,
    last_error = :last_error,
    updated_at = NOW()
WHERE id = :channel_id
"""

_LOCK_LEASE_SQL = """
SELECT id FROM channels
WHERE id = :channel_id AND enabled = TRUE AND lease_owner = :lease_owner
  AND lease_expires_at > clock_timestamp()
FOR UPDATE
"""

_LOCK_SESSION_SQL = _LOCK_LEASE_SQL.replace("FOR UPDATE", "  AND active_session_id = :session_id\nFOR UPDATE")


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
            connection.execute(text(_MARK_CHANNEL_RECORDING_SQL), {
                "channel_id": lease.channel_id, "session_id": session_id,
            })

    def claim_channels(self, *, lease_owner: str, limit: int, lease_ttl_sec: int) -> list[ChannelLease]:
        if limit <= 0:
            return []
        if not isinstance(lease_owner, str) or not lease_owner.strip():
            raise ValueError("lease_owner must be a non-empty string")
        if isinstance(lease_ttl_sec, bool) or not isinstance(lease_ttl_sec, int) or lease_ttl_sec <= 0:
            raise ValueError("lease_ttl_sec must be a positive integer")
        with self._engine.begin() as connection:
            rows = (
                connection.execute(
                    text(CLAIM_CHANNELS_SQL),
                    {"lease_owner": lease_owner, "limit": limit},
                )
                .mappings()
                .all()
            )
            leases: list[ChannelLease] = []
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
                    )
                )
        return leases

    def renew_lease(self, *, channel_id: str, lease_owner: str, lease_ttl_sec: int) -> bool:
        with self._engine.begin() as connection:
            result = connection.execute(
                text(RENEW_LEASE_SQL),
                {"channel_id": channel_id, "lease_owner": lease_owner, "lease_ttl_sec": lease_ttl_sec},
            )
            return result.rowcount > 0

    def release_lease(
        self,
        *,
        channel_id: str,
        lease_owner: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
    ) -> None:
        with self._engine.begin() as connection:
            connection.execute(
                text(RELEASE_LEASE_SQL),
                {
                    "channel_id": channel_id,
                    "lease_owner": lease_owner,
                    "live_status": live_status,
                    "last_error": last_error,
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
    ) -> None:
        with self._engine.begin() as connection:
            connection.execute(
                text(_CLEAR_CHANNEL_SESSION_SQL),
                {"channel_id": channel_id, "live_status": live_status, "last_error": last_error},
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
        except Exception:
            self._active_sessions.pop(lease.channel_id, None)
            self._active_leases.pop(lease.channel_id, None)
            raise
        return session_id

    def poll_once(self) -> list[tuple[ChannelLease, str]]:
        """Claim available channels up to the concurrency cap and start sessions."""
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

        available = max(0, self._max_concurrent - len(self._active_leases))
        if available <= 0:
            return claimed
        leases = self.store.claim_channels(
            lease_owner=self._lease_owner,
            limit=available,
            lease_ttl_sec=self._lease_ttl_sec,
        )
        now = self._clock()
        for lease in leases:
            if lease.channel_id in self._active_leases:
                continue
            if self._is_backed_off(lease.channel_id, now):
                self._release_claimed_lease(lease.channel_id, "channel in backoff")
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
        return claimed

    def _is_backed_off(self, channel_id: str, now: float) -> bool:
        until = self._backoff_until.get(channel_id)
        return until is not None and now < until

    def _release_claimed_lease(self, channel_id: str, reason: str) -> None:
        try:
            self.store.release_lease(
                channel_id=channel_id,
                lease_owner=self._lease_owner,
                live_status="OFFLINE",
                last_error=reason,
            )
        except Exception:
            logger.warning("Failed to release channel lease")

    def compute_channel_backoff_sec(self, channel_id: str, exc: BaseException) -> float:
        """Return bounded exponential backoff for the channel's current failure count."""
        attempt = max(1, self._backoff_attempts.get(channel_id, 1))
        del exc
        return compute_backoff_sec(attempt, base_sec=2.0, max_sec=300.0)

    def handle_channel_disconnect(self, channel_id: str, *, error: BaseException | None = None) -> None:
        """Release a channel lease and schedule backoff when an error is present."""
        self._active_sessions.pop(channel_id, None)
        self._active_leases.pop(channel_id, None)
        future = self._pending_probes.pop(channel_id, None)
        if future is not None:
            future.cancel()
        live_status = "ERROR" if error is not None else "OFFLINE"
        last_error = type(error).__name__ if error is not None else None
        if error is not None:
            self._backoff_attempts[channel_id] = self._backoff_attempts.get(channel_id, 0) + 1
            backoff = self.compute_channel_backoff_sec(channel_id, error)
            self._backoff_until[channel_id] = self._clock() + backoff
        else:
            self._backoff_attempts.pop(channel_id, None)
            self._backoff_until.pop(channel_id, None)
        try:
            self.store.release_lease(
                channel_id=channel_id,
                lease_owner=self._lease_owner,
                live_status=live_status,
                last_error=last_error,
            )
        except Exception:
            logger.warning("Failed to release channel lease")

    def renew_active_leases(self, on_lost: Callable[[str], None] | None = None) -> list[str]:
        """Renew every active lease and return channels whose lease was lost."""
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
