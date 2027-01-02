"""Independent Phase 2 verification suite for ``serving/collector/`` and Live Replay.

Covers AC 1 through AC 9 from the Phase 2 specification:
- ChannelWatcher PostgreSQL ``FOR UPDATE SKIP LOCKED`` leasing, concurrency cap, hot-reload, and reconnect
- TikTokLive v7+ resilience (``add_listener``, candidate order, ``safe_teardown_client``, backoff, ``DEVICE_BLOCKED``)
- EventSynchronizer clock sync (``timestamp_iso - recording.started_at``), dedup, shopping snapshot, zero-PII 5s counts
- RollingSegmentRecorder real-FFmpeg 10s ``.ts``, ``ffprobe`` bounds, 12s overlapped ``.flac``, 5s JPEG ``_frames.tar``
- LiveReplayRunner deterministic ``1x``/``4x``/``max`` replay, ``is_final_segment``, and single-fault input rejections
- CLI entrypoints, obsolete ``serving/ingest/`` removal, Dockerfile, boundary isolation, and Phase 2 checklists
"""

from __future__ import annotations

import ast
import asyncio
import importlib
import io
import json
import logging
import re
import struct
import subprocess
import sys
import tarfile
from collections.abc import Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from uuid import UUID, uuid4

import pytest

from serving.common.config import Settings
from serving.common.events import (
    ActiveShoppingSnapshot,
    MediaSegmentEvent,
    PipelineDlqEvent,
    dlq_key,
    media_segment_key,
)
from serving.common.kafka import MAX_EVENT_BYTES, TOPIC_MEDIA_SEGMENTS, TOPIC_PIPELINE_DLQ, publish_event
from serving.common.storage import (
    build_s3_uri,
    frame_entry_name,
    normalize_uuid_str,
    session_audio_flac_key,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
COLLECTOR_DIR = REPO_ROOT / "serving" / "collector"


# ---------------------------------------------------------------------------
# Lazy target-module loaders (keeps collection clean in Phase 1 RED)
# ---------------------------------------------------------------------------


def _load_mod(name: str) -> ModuleType:
    return importlib.import_module(name)


def _sync_mod() -> ModuleType:
    return _load_mod("serving.collector.sync")


def _tiktok_mod() -> ModuleType:
    return _load_mod("serving.collector.tiktok")


def _recorder_mod() -> ModuleType:
    return _load_mod("serving.collector.recorder")


def _watcher_mod() -> ModuleType:
    return _load_mod("serving.collector.watcher")


def _replay_mod() -> ModuleType:
    return _load_mod("serving.collector.replay")


def _worker_mod() -> ModuleType:
    return _load_mod("serving.collector.worker")


# ---------------------------------------------------------------------------
# Pure-Python JPEG header parser (avoids optional Pillow dependency)
# ---------------------------------------------------------------------------


def _parse_jpeg_dimensions(data: bytes) -> tuple[int, int]:
    """Validate JPEG SOI/EOI markers and return (width, height) from SOF marker."""
    assert data.startswith(b"\xff\xd8"), "JPEG must start with SOI marker 0xFFD8"
    assert b"\xff\xd9" in data[-64:], "JPEG must end with EOI marker 0xFFD9"
    pos = 2
    length = len(data)
    sof_markers = {
        0xC0,
        0xC1,
        0xC2,
        0xC3,
        0xC5,
        0xC6,
        0xC7,
        0xC9,
        0xCA,
        0xCB,
        0xCD,
        0xCE,
        0xCF,
    }
    while pos + 4 <= length:
        if data[pos] != 0xFF:
            pos += 1
            continue
        while pos < length and data[pos] == 0xFF:
            pos += 1
        if pos >= length:
            break
        marker = data[pos]
        pos += 1
        if marker in (0xD8, 0xD9, 0x01) or 0xD0 <= marker <= 0xD7:
            continue
        if pos + 2 > length:
            break
        seg_len = struct.unpack(">H", data[pos : pos + 2])[0]
        if marker in sof_markers:
            if pos + 7 > length:
                break
            height, width = struct.unpack(">HH", data[pos + 3 : pos + 7])
            return width, height
        pos += seg_len
    raise AssertionError("No JPEG SOF frame header found")


# ---------------------------------------------------------------------------
# Test doubles for external I/O boundaries (S3, Kafka, SQLAlchemy, ChannelStore)
# ---------------------------------------------------------------------------


class FakeS3Client:
    """In-memory S3 double supporting ``put_object`` and ``upload_file``."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.content_types: dict[tuple[str, str], str | None] = {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes | str, ContentType: str | None = None, **_: Any) -> dict:
        payload = Body.encode("utf-8") if isinstance(Body, str) else bytes(Body)
        self.objects[(Bucket, Key)] = payload
        self.content_types[(Bucket, Key)] = ContentType
        return {"ETag": '"fake-etag"'}

    def upload_file(self, Filename: str, Bucket: str, Key: str, ExtraArgs: Mapping[str, Any] | None = None) -> None:
        data = Path(Filename).read_bytes()
        self.objects[(Bucket, Key)] = data
        self.content_types[(Bucket, Key)] = (ExtraArgs or {}).get("ContentType")

    def upload_fileobj(
        self, Fileobj: io.BufferedIOBase, Bucket: str, Key: str, ExtraArgs: Mapping[str, Any] | None = None
    ) -> None:
        data = Fileobj.read()
        self.objects[(Bucket, Key)] = bytes(data)
        self.content_types[(Bucket, Key)] = (ExtraArgs or {}).get("ContentType")

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        return {"Bucket": Bucket}

    def create_bucket(self, *, Bucket: str) -> dict[str, Any]:
        return {"Bucket": Bucket}


class FakeKafkaProducer:
    """In-memory Kafka producer double compatible with ``serving.common.kafka.publish_event``."""

    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []
        self.poll_calls = 0
        self.flush_calls = 0

    def produce(
        self,
        topic: str,
        *,
        key: bytes | str | None = None,
        value: bytes | str | None = None,
        on_delivery: Any = None,
        **_: Any,
    ) -> None:
        raw_key = key.decode("utf-8") if isinstance(key, bytes) else key
        raw_value = value.encode("utf-8") if isinstance(value, str) else (value or b"")
        self.messages.append({"topic": topic, "key": raw_key, "value": raw_value})
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, _timeout: float = 0) -> int:
        self.poll_calls += 1
        return 0

    def flush(self, _timeout: float = 15.0) -> int:
        self.flush_calls += 1
        return 0


class _FakeResult:
    def __init__(self, rows: list[dict[str, Any]] | None = None, rowcount: int = 1) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    def mappings(self) -> _FakeResult:
        return self

    def all(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def first(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None

    def scalar(self) -> Any:
        if not self._rows:
            return None
        first_row = self._rows[0]
        return next(iter(first_row.values())) if isinstance(first_row, dict) else first_row


class RecordingFakeEngine:
    """Recording SQLAlchemy-like engine double for verifying SQL statements and params."""

    def __init__(self, query_rows: list[dict[str, Any]] | None = None) -> None:
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.query_rows = query_rows or []

    def _execute(self, statement: Any, params: Mapping[str, Any] | None = None) -> _FakeResult:
        sql_text = str(statement)
        bound = dict(params or {})
        self.executed.append((sql_text, bound))
        if "FOR UPDATE SKIP LOCKED" in sql_text.upper():
            limit = int(bound.get("limit", len(self.query_rows)))
            return _FakeResult(self.query_rows[: max(0, limit)], rowcount=min(limit, len(self.query_rows)))
        return _FakeResult([], rowcount=1)

    @contextmanager
    def begin(self) -> Any:
        conn = _RecordingFakeConnection(self)
        yield conn

    @contextmanager
    def connect(self) -> Any:
        conn = _RecordingFakeConnection(self)
        yield conn


class _RecordingFakeConnection:
    def __init__(self, engine: RecordingFakeEngine) -> None:
        self._engine = engine

    def execute(self, statement: Any, params: Mapping[str, Any] | None = None) -> _FakeResult:
        return self._engine._execute(statement, params)

    def commit(self) -> None:
        return None


class InMemoryChannelStore:
    """In-memory ``ChannelStoreProtocol`` simulating ``FOR UPDATE SKIP LOCKED`` row locks."""

    def __init__(self, channels: list[dict[str, Any]]) -> None:
        self.channels: dict[str, dict[str, Any]] = {
            c["channel_id"]: {
                "enabled": True,
                "live_status": "OFFLINE",
                "poll_interval_sec": 30,
                "lease_owner": None,
                "lease_expires_at": None,
                "active_session_id": None,
                "last_error": None,
                **c,
            }
            for c in channels
        }
        self.claim_calls: list[dict[str, Any]] = []
        self.created_sessions: list[dict[str, Any]] = []
        self.released_leases: list[dict[str, Any]] = []
        self.cleared_sessions: list[dict[str, Any]] = []
        self.now_utc = datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC)

    def claim_channels(self, *, lease_owner: str, limit: int, lease_ttl_sec: int) -> list[Any]:
        watcher_mod = _watcher_mod()
        self.claim_calls.append({"lease_owner": lease_owner, "limit": limit, "lease_ttl_sec": lease_ttl_sec})
        if limit <= 0:
            return []
        claimed: list[Any] = []
        for ch in self.channels.values():
            if len(claimed) >= limit:
                break
            if not ch["enabled"]:
                continue
            expires = ch["lease_expires_at"]
            owner = ch["lease_owner"]
            if owner is not None and owner != lease_owner and expires is not None and expires >= self.now_utc:
                continue
            ch["lease_owner"] = lease_owner
            ch["lease_expires_at"] = self.now_utc + timedelta(seconds=lease_ttl_sec)
            claimed.append(
                watcher_mod.ChannelLease(
                    channel_id=ch["channel_id"],
                    unique_id=ch["unique_id"],
                    display_name=ch.get("display_name"),
                    poll_interval_sec=ch["poll_interval_sec"],
                    lease_owner=lease_owner,
                    lease_expires_at=ch["lease_expires_at"],
                )
            )
        return claimed

    def renew_lease(self, *, channel_id: str, lease_owner: str, lease_ttl_sec: int) -> bool:
        ch = self.channels.get(channel_id)
        if not ch or ch["lease_owner"] != lease_owner:
            return False
        ch["lease_expires_at"] = self.now_utc + timedelta(seconds=lease_ttl_sec)
        return True

    def release_lease(
        self,
        *,
        channel_id: str,
        lease_owner: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
    ) -> None:
        ch = self.channels.get(channel_id)
        if ch and ch["lease_owner"] == lease_owner:
            ch["lease_owner"] = None
            ch["lease_expires_at"] = None
            ch["live_status"] = live_status
            ch["last_error"] = last_error
        self.released_leases.append(
            {
                "channel_id": channel_id,
                "lease_owner": lease_owner,
                "live_status": live_status,
                "last_error": last_error,
            }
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
        self.created_sessions.append(
            {
                "session_id": session_id,
                "channel_id": channel_id,
                "source_mode": source_mode,
                "room_id": room_id,
                "room_title": room_title,
                "ws_status": ws_status,
            }
        )
        return session_id

    def mark_channel_recording(self, *, channel_id: str, session_id: str) -> None:
        ch = self.channels[channel_id]
        ch["active_session_id"] = session_id
        ch["live_status"] = "RECORDING"

    def clear_channel_session(
        self,
        *,
        channel_id: str,
        live_status: str = "OFFLINE",
        last_error: str | None = None,
    ) -> None:
        ch = self.channels[channel_id]
        ch["active_session_id"] = None
        ch["live_status"] = live_status
        ch["last_error"] = last_error
        self.cleared_sessions.append(
            {"channel_id": channel_id, "live_status": live_status, "last_error": last_error}
        )


# ---------------------------------------------------------------------------
# Synthetic FFmpeg fixture & event factory (zero real streamer/viewer PII)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def synthetic_video_22s(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Generate a deterministic 22s synthetic MP4 with video + 48 kHz audio."""
    work_dir = tmp_path_factory.mktemp("synthetic_media")
    output_mp4 = work_dir / "synthetic_live_22s.mp4"
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=640x360:rate=25:duration=22",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:sample_rate=48000:duration=22",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-g",
        "25",
        "-keyint_min",
        "25",
        "-sc_threshold",
        "0",
        "-c:a",
        "aac",
        "-ar",
        "48000",
        "-ac",
        "2",
        str(output_mp4),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"Synthetic FFmpeg generation failed: {proc.stderr}"
    assert output_mp4.is_file() and output_mp4.stat().st_size > 0
    return output_mp4


def _make_synthetic_events_by_segment(
    recording_started_at: str = "2026-12-29T10:00:00Z",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Build per-segment synthetic Webcast events with drifted elapsed_sec, dup msg_id, shopping pins, and PII."""
    base = datetime.fromisoformat(recording_started_at.replace("Z", "+00:00"))

    def iso(offset_sec: float) -> str:
        return (base + timedelta(seconds=offset_sec)).isoformat().replace("+00:00", "Z")

    seg0 = [
        # Pre-roll pinned product (before t=0) in camelCase protobuf JSON shape
        {
            "msg_id": "msg-pin-preroll",
            "type": "shopping",
            "timestamp_iso": iso(-1.5),
            "elapsed_sec": 0.0,
            "raw": {
                "productSnapShot": {
                    "productId": "synth_prod_001",
                    "title": "Synthetic Cotton Shirt",
                    "priceInfo": {"priceText": "99.000d"},
                }
            },
        },
        # Comment at true synced_sec = 6.5 (frame 1), with drifted elapsed_sec = 3.7 (would falsely hit frame 0)
        {
            "msg_id": "msg-comment-001",
            "type": "comment",
            "timestamp_iso": iso(6.5),
            "elapsed_sec": 3.7,
            "data": {
                "comment": "chốt đơn mã 01 giá bao nhiêu freeship",
                "username": "pii_viewer_alpha",
                "nickname": "PII Secret Viewer Name",
                "user_id": "880011223344",
                "unique_id": "pii_unique_alpha",
            },
        },
        # Duplicate of msg-comment-001 (must be dropped)
        {
            "msg_id": "msg-comment-001",
            "type": "comment",
            "timestamp_iso": iso(6.5),
            "elapsed_sec": 3.7,
            "data": {
                "comment": "chốt đơn mã 01 giá bao nhiêu freeship",
                "username": "pii_viewer_alpha",
                "nickname": "PII Secret Viewer Name",
                "user_id": "880011223344",
                "unique_id": "pii_unique_alpha",
            },
        },
        # Like using real TikTok data.count shape at t=2.0 (frame 0)
        {
            "msg_id": "msg-like-001",
            "type": "like",
            "timestamp_iso": iso(2.0),
            "elapsed_sec": 0.0,
            "data": {"count": 25, "username": "pii_liker_beta", "user_id": "7700112233"},
        },
        # Streakable gift still streaking (must NOT add diamonds)
        {
            "msg_id": "msg-gift-streaking",
            "type": "gift",
            "timestamp_iso": iso(7.0),
            "data": {
                "diamond_count": 50,
                "repeat_count": 3,
                "streakable": True,
                "streaking": True,
                "repeat_end": 0,
                "username": "pii_gifter_gamma",
            },
        },
        # Streakable gift streak ended (must add 50 * 3 = 150 diamonds)
        {
            "msg_id": "msg-gift-ended",
            "type": "gift",
            "timestamp_iso": iso(7.2),
            "data": {
                "diamond_count": 50,
                "repeat_count": 3,
                "streakable": True,
                "streaking": False,
                "repeat_end": 1,
                "username": "pii_gifter_gamma",
            },
        },
        # Non-streaking gift (must add 20 * 2 = 40 diamonds)
        {
            "msg_id": "msg-gift-instant",
            "type": "gift",
            "timestamp_iso": iso(7.5),
            "data": {
                "diamond_count": 20,
                "repeat_count": 2,
                "streakable": False,
                "username": "pii_gifter_delta",
            },
        },
    ]
    seg1 = [
        # Share, follow, join, viewer_count at t=12.2 (frame 2, segment 1)
        {
            "msg_id": "msg-share-001",
            "type": "share",
            "timestamp_iso": iso(12.2),
            "data": {"username": "pii_sharer_eps"},
        },
        {
            "msg_id": "msg-follow-001",
            "type": "follow",
            "timestamp_iso": iso(12.4),
            "data": {"username": "pii_follower_zeta"},
        },
        {
            "msg_id": "msg-join-001",
            "type": "join",
            "timestamp_iso": iso(12.6),
            "data": {"username": "pii_joiner_eta"},
        },
        {
            "msg_id": "msg-viewer-001",
            "type": "viewer",
            "timestamp_iso": iso(12.8),
            "data": {"viewer_count": 412},
        },
    ]
    seg2 = [
        # Second product pin at t=21.0 (frame 4, segment 2) in snake_case shape
        {
            "msg_id": "msg-pin-seg2",
            "type": "shopping",
            "timestamp_iso": iso(21.0),
            "data": {
                "product_id": "synth_prod_002",
                "title": "Synthetic Denim Jacket",
                "price_text": "199.000d",
            },
        },
    ]
    return seg0, seg1, seg2


def _make_synthetic_events(recording_started_at: str = "2026-12-29T10:00:00Z") -> list[dict[str, Any]]:
    """Return flattened synthetic Webcast events across all segments for replay files."""
    seg0, seg1, seg2 = _make_synthetic_events_by_segment(recording_started_at)
    return [*seg0, *seg1, *seg2]


PII_SENTINELS = (
    "pii_viewer_alpha",
    "PII Secret Viewer Name",
    "880011223344",
    "pii_unique_alpha",
    "pii_liker_beta",
    "7700112233",
    "pii_gifter_gamma",
    "pii_gifter_delta",
    "pii_sharer_eps",
    "pii_follower_zeta",
    "pii_joiner_eta",
)


# ===========================================================================
# AC 1 & AC 2: ChannelWatcher PostgreSQL SKIP LOCKED Leasing & Reconnect Rule
# ===========================================================================


def test_ac1_claim_channels_sql_enforces_skip_locked_and_lease_filters() -> None:
    watcher_mod = _watcher_mod()
    normalized = " ".join(watcher_mod.CLAIM_CHANNELS_SQL.upper().split())

    assert "SELECT" in normalized
    assert "FROM CHANNELS" in normalized
    assert "FOR UPDATE SKIP LOCKED" in normalized
    assert "ENABLED" in normalized
    assert "LEASE_EXPIRES_AT IS NULL" in normalized
    assert "LEASE_EXPIRES_AT" in normalized and "NOW()" in normalized
    assert "LEASE_OWNER" in normalized
    assert "LIMIT" in normalized
    assert watcher_mod.RENEW_LEASE_SQL.strip()
    assert watcher_mod.RELEASE_LEASE_SQL.strip()


def test_ac1_postgres_channel_store_executes_skip_locked_and_respects_zero_limit() -> None:
    watcher_mod = _watcher_mod()
    ch_id = str(uuid4())
    expires = datetime(2026, 12, 29, 10, 5, 0, tzinfo=UTC)
    engine = RecordingFakeEngine(
        query_rows=[
            {
                "id": ch_id,
                "channel_id": ch_id,
                "unique_id": "synthetic_shop_01",
                "display_name": "Synthetic Shop 01",
                "poll_interval_sec": 30,
                "lease_owner": "collector-replica-1",
                "lease_expires_at": expires,
            }
        ]
    )
    store = watcher_mod.PostgresChannelStore(engine)

    # Zero-slot boundary must not claim channels
    assert store.claim_channels(lease_owner="collector-replica-1", limit=0, lease_ttl_sec=90) == []

    leases = store.claim_channels(lease_owner="collector-replica-1", limit=2, lease_ttl_sec=90)
    assert len(leases) == 1
    assert leases[0].channel_id == ch_id
    assert leases[0].unique_id == "synthetic_shop_01"
    assert any("FOR UPDATE SKIP LOCKED" in sql.upper() for sql, _ in engine.executed)
    claim_params = [params for sql, params in engine.executed if "FOR UPDATE SKIP LOCKED" in sql.upper()][0]
    assert claim_params["lease_owner"] == "collector-replica-1"
    assert 2 in claim_params.values()

    assert store.renew_lease(channel_id=ch_id, lease_owner="collector-replica-1", lease_ttl_sec=90) is True
    store.release_lease(channel_id=ch_id, lease_owner="collector-replica-1", live_status="OFFLINE")
    sid = str(uuid4())
    assert store.create_session(session_id=sid, channel_id=ch_id, source_mode="live") == sid
    store.mark_channel_recording(channel_id=ch_id, session_id=sid)
    store.clear_channel_session(channel_id=ch_id, live_status="OFFLINE")


def test_ac1_channel_watcher_enforces_concurrency_cap_hot_reload_and_multi_replica_isolation() -> None:
    watcher_mod = _watcher_mod()
    ch1, ch2, ch3 = str(uuid4()), str(uuid4()), str(uuid4())
    store = InMemoryChannelStore(
        [
            {"channel_id": ch1, "unique_id": "synthetic_ch_1"},
            {"channel_id": ch2, "unique_id": "synthetic_ch_2"},
            {"channel_id": ch3, "unique_id": "synthetic_ch_3"},
        ]
    )
    settings = Settings(collector_max_concurrent_channels=2, collector_reload_interval_sec=5)
    started_1: list[tuple[str, str]] = []
    started_2: list[tuple[str, str]] = []

    watcher_1 = watcher_mod.ChannelWatcher(
        settings=settings,
        store=store,
        session_runner=lambda lease, sid: started_1.append((lease.channel_id, sid)),
        lease_owner="collector-1",
    )
    watcher_2 = watcher_mod.ChannelWatcher(
        settings=settings,
        store=store,
        session_runner=lambda lease, sid: started_2.append((lease.channel_id, sid)),
        lease_owner="collector-2",
    )

    assert watcher_1.reload_interval_sec <= 5
    assert callable(getattr(watcher_1, "run_forever", None))

    claimed_1 = watcher_1.poll_once()
    assert len(claimed_1) == 2
    assert len(watcher_1.active_session_ids) == 2
    assert store.claim_calls[0]["limit"] == 2

    # Capacity reached: second poll on watcher_1 must claim 0 additional channels
    assert watcher_1.poll_once() == []
    assert len(watcher_1.active_session_ids) == 2

    # Second replica shares store: skips locked channels and claims only the remaining 1 channel
    claimed_2 = watcher_2.poll_once()
    assert len(claimed_2) == 1
    assert claimed_2[0][0].channel_id == ch3
    assert set(watcher_1.active_session_ids).isdisjoint(set(watcher_2.active_session_ids))

    # Hot-reload: add a 4th enabled channel to store, disconnect ch1, next poll claims ch4 immediately
    ch4 = str(uuid4())
    store.channels[ch4] = {
        "channel_id": ch4,
        "unique_id": "synthetic_ch_4",
        "enabled": True,
        "live_status": "OFFLINE",
        "poll_interval_sec": 30,
        "lease_owner": None,
        "lease_expires_at": None,
        "active_session_id": None,
        "last_error": None,
    }
    watcher_1.handle_channel_disconnect(ch1)
    assert ch1 not in watcher_1.active_session_ids
    reclaimed = watcher_1.poll_once()
    assert len(reclaimed) == 1
    assert store.claim_calls[-1]["limit"] == 1


def test_ac1_reload_interval_enforced_at_most_five_seconds() -> None:
    watcher_mod = _watcher_mod()
    store = InMemoryChannelStore([])
    # Single-fault boundary: settings with collector_reload_interval_sec > 5 must either clamp <= 5 or reject
    high_reload_settings = Settings(collector_reload_interval_sec=15, collector_lease_ttl_sec=90)
    try:
        watcher = watcher_mod.ChannelWatcher(
            settings=high_reload_settings,
            store=store,
            session_runner=lambda lease, sid: None,
        )
    except ValueError:
        return
    assert watcher.reload_interval_sec <= 5


def test_ac2_reconnect_allocates_brand_new_lowercase_uuid_session_id() -> None:
    watcher_mod = _watcher_mod()
    ch1 = str(uuid4())
    store = InMemoryChannelStore([{"channel_id": ch1, "unique_id": "synthetic_reconnect_ch"}])
    settings = Settings(collector_max_concurrent_channels=2, collector_reload_interval_sec=5)
    runs: list[tuple[str, str]] = []

    watcher = watcher_mod.ChannelWatcher(
        settings=settings,
        store=store,
        session_runner=lambda lease, sid: runs.append((lease.channel_id, sid)),
        lease_owner="collector-reconnect",
    )

    first_batch = watcher.poll_once()
    assert len(first_batch) == 1
    s1 = first_batch[0][1]
    assert s1 == normalize_uuid_str(s1, "session_id")
    assert UUID(s1).version == 4

    watcher.handle_channel_disconnect(ch1)
    assert ch1 not in watcher.active_session_ids

    second_batch = watcher.poll_once()
    assert len(second_batch) == 1
    s2 = second_batch[0][1]
    assert s2 == normalize_uuid_str(s2, "session_id")
    assert UUID(s2).version == 4
    assert s2 != s1
    assert [row["session_id"] for row in store.created_sessions] == [s1, s2]


def test_ac3_channel_watcher_backoff_isolates_rate_limited_channel() -> None:
    watcher_mod = _watcher_mod()
    tiktok_mod = _tiktok_mod()
    ch1, ch2 = str(uuid4()), str(uuid4())
    store = InMemoryChannelStore(
        [
            {"channel_id": ch1, "unique_id": "synthetic_rate_limited"},
            {"channel_id": ch2, "unique_id": "synthetic_healthy"},
        ]
    )
    now = [1000.0]
    watcher = watcher_mod.ChannelWatcher(
        settings=Settings(collector_max_concurrent_channels=2),
        store=store,
        session_runner=lambda lease, sid: None,
        lease_owner="collector-backoff",
        clock=lambda: now[0],
    )

    err = tiktok_mod.RateLimitBackoffError("429 SignatureRateLimitError")
    watcher.handle_channel_disconnect(ch1, error=err)
    b1 = watcher.compute_channel_backoff_sec(ch1, err)
    watcher.handle_channel_disconnect(ch1, error=err)
    b2 = watcher.compute_channel_backoff_sec(ch1, err)
    assert b1 > 0
    assert b2 > b1
    assert b2 <= 300.0

    # ch1 is backed off, while healthy ch2 still gets claimed
    claimed = watcher.poll_once()
    claimed_ids = [lease.channel_id for lease, _ in claimed]
    assert ch2 in claimed_ids
    assert ch1 not in claimed_ids

    # After clock advances past backoff window, ch1 becomes eligible again
    now[0] += max(b2, 300.0) + 10.0
    reclaimed = watcher.poll_once()
    assert any(lease.channel_id == ch1 for lease, _ in reclaimed)


# ===========================================================================
# AC 3 & AC 4: TikTokLive v7+ Resilience, Candidates, Teardown & DEVICE_BLOCKED
# ===========================================================================


def test_ac3_register_listeners_uses_add_listener_never_on_decorator() -> None:
    tiktok_mod = _tiktok_mod()

    class _FakeCommentEvent:
        pass

    class _FakeLikeEvent:
        pass

    class _FakeClient:
        def __init__(self) -> None:
            self.registered: list[tuple[type[Any], Any]] = []

        def add_listener(self, event_cls: type[Any], handler: Any) -> None:
            self.registered.append((event_cls, handler))

        def on(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("Forbidden @client.on decorator API must never be called")

    adapter = tiktok_mod.TikTokLiveAdapter(
        "synthetic_creator",
        event_classes={"comment": _FakeCommentEvent, "like": _FakeLikeEvent},
    )
    client = _FakeClient()
    handlers = {"comment": lambda ev: ev, "like": lambda ev: ev}
    names = adapter.register_listeners(client, handlers)

    assert set(names) == {"comment", "like"}
    assert len(client.registered) == 2
    assert (_FakeCommentEvent, handlers["comment"]) in client.registered
    assert (_FakeLikeEvent, handlers["like"]) in client.registered


def test_ac3_extract_stream_candidates_orders_sdk_then_flv_then_hls_and_deduplicates() -> None:
    tiktok_mod = _tiktok_mod()
    shared_flv = "https://cdn.example.invalid/live/origin_shared.flv"
    sdk_payload = json.dumps(
        {
            "data": {
                "origin": {"main": {"flv": shared_flv, "hls": "https://cdn.example.invalid/live/sdk_origin.m3u8"}},
                "uhd": {"main": {"flv": "https://cdn.example.invalid/live/sdk_uhd.flv"}},
            }
        }
    )
    room_info = {
        "stream_url": {
            "live_core_sdk_data": {"pull_data": {"stream_data": sdk_payload}},
            "flv_pull_url": {
                "FULL_HD1": shared_flv,  # Duplicate of live_core_sdk_data entry
                "HD1": "https://cdn.example.invalid/live/flv_hd1.flv",
            },
            "rtmp_pull_url": "https://cdn.example.invalid/live/flv_rtmp_fallback.flv",
            "hls_pull_url_map": {"FULL_HD1": "https://cdn.example.invalid/live/hls_fhd.m3u8"},
            "hls_pull_url": "https://cdn.example.invalid/live/hls_default.m3u8",
        }
    }

    candidates = tiktok_mod.extract_stream_candidates(room_info)
    assert len(candidates) >= 5

    urls = [c.url for c in candidates]
    assert len(urls) == len(set(urls)), "Candidate URLs must be deduplicated"

    source_rank = {"live_core_sdk_data": 0, "flv": 1, "hls": 2}
    ranks = [source_rank[c.source] for c in candidates]
    assert ranks == sorted(ranks), (
        f"Expected live_core_sdk_data -> flv -> hls order, got {[c.source for c in candidates]}"
    )
    assert candidates[0].source == "live_core_sdk_data"
    assert any(c.source == "flv" for c in candidates)
    assert any(c.source == "hls" for c in candidates)

    # Malformed SDK JSON single-fault: must not crash and still return flv/hls candidates
    malformed = {
        "stream_url": {
            "live_core_sdk_data": {"pull_data": {"stream_data": "{not-valid-json"}},
            "flv_pull_url": {"HD1": "https://cdn.example.invalid/live/only_flv.flv"},
            "hls_pull_url": "https://cdn.example.invalid/live/only_hls.m3u8",
        }
    }
    fallback_candidates = tiktok_mod.extract_stream_candidates(malformed)
    assert [c.source for c in fallback_candidates] == ["flv", "hls"]
    assert tiktok_mod.extract_stream_candidates({}) == []


def test_ac3_safe_teardown_client_order_fallback_and_error_swallowing() -> None:
    tiktok_mod = _tiktok_mod()

    # Case 1: standard disconnect(close_client=False) then web.close()
    calls: list[str] = []

    class _FakeWeb:
        async def close(self) -> None:
            calls.append("web.close")

    class _GoodClient:
        web = _FakeWeb()

        async def disconnect(self, *, close_client: bool = True) -> None:
            calls.append(f"disconnect(close_client={close_client})")

    asyncio.run(tiktok_mod.safe_teardown_client(_GoodClient()))
    assert calls == ["disconnect(close_client=False)", "web.close"]

    # Case 2: disconnect() without close_client kwarg falls back safely
    fallback_calls: list[str] = []

    class _LegacyClient:
        class web:
            @staticmethod
            async def close() -> None:
                fallback_calls.append("web.close")

        async def disconnect(self) -> None:
            fallback_calls.append("disconnect()")

    asyncio.run(tiktok_mod.safe_teardown_client(_LegacyClient()))
    assert fallback_calls == ["disconnect()", "web.close"]

    # Case 3: errors during disconnect/web.close never propagate
    class _BrokenClient:
        class web:
            @staticmethod
            async def close() -> None:
                raise RuntimeError("web close failed")

        async def disconnect(self, *, close_client: bool = True) -> None:
            raise RuntimeError("disconnect failed")

    asyncio.run(tiktok_mod.safe_teardown_client(_BrokenClient()))
    asyncio.run(tiktok_mod.safe_teardown_client(None))


def test_ac3_backoff_math_and_error_classifiers() -> None:
    tiktok_mod = _tiktok_mod()

    b1 = tiktok_mod.compute_backoff_sec(1, base_sec=2.0, max_sec=300.0)
    b2 = tiktok_mod.compute_backoff_sec(2, base_sec=2.0, max_sec=300.0)
    b3 = tiktok_mod.compute_backoff_sec(3, base_sec=2.0, max_sec=300.0)
    b_cap = tiktok_mod.compute_backoff_sec(50, base_sec=2.0, max_sec=300.0)
    assert 0 < b1 < b2 < b3 <= 300.0
    assert b_cap == 300.0

    SignatureRateLimitError = type("SignatureRateLimitError", (Exception,), {})
    AgeRestrictedError = type("AgeRestrictedError", (Exception,), {})

    assert tiktok_mod.is_rate_limit_error(tiktok_mod.RateLimitBackoffError("429"))
    assert tiktok_mod.is_rate_limit_error(SignatureRateLimitError("rate limited"))
    assert not tiktok_mod.is_rate_limit_error(ValueError("unrelated"))

    assert tiktok_mod.is_age_restricted_error(tiktok_mod.AgeRestrictedStreamError("18+"))
    assert tiktok_mod.is_age_restricted_error(AgeRestrictedError("age restricted"))
    assert not tiktok_mod.is_age_restricted_error(ValueError("unrelated"))

    assert tiktok_mod.is_device_blocked_error(tiktok_mod.DeviceBlockedError("DEVICE_BLOCKED"))
    assert tiktok_mod.is_device_blocked_error(RuntimeError("WebSocket rejected: DEVICE_BLOCKED"))
    assert not tiktok_mod.is_device_blocked_error(RuntimeError("temporary timeout"))


def test_ac3_ac4_tiktok_adapter_device_blocked_rate_limit_and_secret_hygiene(caplog: pytest.LogCaptureFixture) -> None:
    tiktok_mod = _tiktok_mod()
    SignatureRateLimitError = type("SignatureRateLimitError", (Exception,), {})
    AgeRestrictedError = type("AgeRestrictedError", (Exception,), {})

    teardown_log: list[str] = []

    class _DeviceBlockedClient:
        class web:
            @staticmethod
            async def close() -> None:
                teardown_log.append("web.close")

        def add_listener(self, event_cls: type[Any], handler: Any) -> None:
            return None

        async def connect(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("Webcast closed with DEVICE_BLOCKED")

        async def start(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("Webcast closed with DEVICE_BLOCKED")

        async def disconnect(self, *, close_client: bool = True) -> None:
            teardown_log.append(f"disconnect(close_client={close_client})")

    sign_secret = "synth-sign-key-never-log-999"
    cookie_secret = "synth-tiktok-cookie-never-log-888"
    blocked_reasons: list[str] = []

    with caplog.at_level(logging.DEBUG):
        adapter = tiktok_mod.TikTokLiveAdapter(
            "synthetic_creator",
            sign_api_key=sign_secret,
            tiktok_sessionid=cookie_secret,
            client_factory=lambda **_: _DeviceBlockedClient(),
            event_classes={},
        )
        ws_status = asyncio.run(
            adapter.run_ws_listener(
                room_id="123456",
                on_event=lambda ev: None,
                on_device_blocked=lambda reason: blocked_reasons.append(reason),
            )
        )

    assert ws_status == "DEGRADED"
    assert len(blocked_reasons) == 1
    assert "DEVICE_BLOCKED" in blocked_reasons[0].upper()
    assert teardown_log == ["disconnect(close_client=False)", "web.close"]
    assert sign_secret not in repr(adapter)
    assert cookie_secret not in repr(adapter)
    assert sign_secret not in caplog.text
    assert cookie_secret not in caplog.text

    # Rate limit and age restricted classification on check_is_live
    def _make_err_client(exc_type: type[Exception], closed_log: list[str]) -> Any:
        class _ErrClient:
            class web:
                @staticmethod
                async def close() -> None:
                    closed_log.append("web.close")

            async def is_live(self) -> bool:
                raise exc_type("synthetic failure")

            async def disconnect(self, *, close_client: bool = True) -> None:
                closed_log.append("disconnect")

        return _ErrClient()

    for exc_cls, expected_cls in (
        (SignatureRateLimitError, tiktok_mod.RateLimitBackoffError),
        (AgeRestrictedError, tiktok_mod.AgeRestrictedStreamError),
    ):
        closed: list[str] = []
        err_adapter = tiktok_mod.TikTokLiveAdapter(
            "synthetic_creator",
            client_factory=lambda _exc=exc_cls, _closed=closed, **_: _make_err_client(_exc, _closed),
        )
        with pytest.raises(expected_cls):
            asyncio.run(err_adapter.check_is_live())
        assert "web.close" in closed


def test_phase1_ac1_run_ws_listener_live_end_event_returns_live_ended_without_on_disconnect() -> None:
    tiktok_mod = _tiktok_mod()

    class _FakeLiveEndEvent:
        pass

    class _FakeControlEvent:
        def __init__(self, action: int) -> None:
            self.action = action

    class _FakeConnectEvent:
        pass

    teardown_log: list[str] = []

    class _FakeWeb:
        async def close(self) -> None:
            teardown_log.append("web.close")

    class _FakeClient:
        def __init__(self) -> None:
            self.web = _FakeWeb()
            self.listeners: dict[type[Any], list[Any]] = {}

        def add_listener(self, event_cls: type[Any], handler: Any) -> None:
            self.listeners.setdefault(event_cls, []).append(handler)

        async def start(self, *args: Any, **kwargs: Any) -> None:
            for handler in self.listeners.get(_FakeLiveEndEvent, []):
                res = handler(_FakeLiveEndEvent())
                if asyncio.iscoroutine(res):
                    await res

        async def disconnect(self, *, close_client: bool = True) -> None:
            teardown_log.append(f"disconnect(close_client={close_client})")

    adapter = tiktok_mod.TikTokLiveAdapter(
        "synthetic_creator",
        client_factory=lambda **_: _FakeClient(),
        event_classes={
            "live_end": _FakeLiveEndEvent,
            "control": _FakeControlEvent,
            "connect": _FakeConnectEvent,
        },
    )
    live_end_calls: list[str] = []
    disconnect_calls: list[str] = []
    status = asyncio.run(
        adapter.run_ws_listener(
            room_id="123456",
            on_event=lambda _ev: None,
            on_live_end=lambda: live_end_calls.append("ended"),
            on_disconnect=lambda: disconnect_calls.append("disconnected"),
        )
    )
    assert status == "LIVE_ENDED"
    assert live_end_calls == ["ended"]
    assert disconnect_calls == []
    assert teardown_log == ["disconnect(close_client=False)", "web.close"]

    # Optional on_live_end=None also returns LIVE_ENDED cleanly
    teardown_log.clear()
    status_no_cb = asyncio.run(
        adapter.run_ws_listener(
            room_id="123456",
            on_event=lambda _ev: None,
        )
    )
    assert status_no_cb == "LIVE_ENDED"
    assert teardown_log == ["disconnect(close_client=False)", "web.close"]


@pytest.mark.parametrize(
    ("action", "expected_status", "expected_live_end", "expected_disconnect"),
    [
        (3, "LIVE_ENDED", 1, 0),
        (1, "DISCONNECTED", 0, 1),
    ],
)
def test_phase1_ac1_run_ws_listener_control_event_finish_vs_pause(
    action: int,
    expected_status: str,
    expected_live_end: int,
    expected_disconnect: int,
) -> None:
    tiktok_mod = _tiktok_mod()

    class _FakeLiveEndEvent:
        pass

    class _FakeControlEvent:
        def __init__(self, act: int) -> None:
            self.action = act

    class _FakeConnectEvent:
        pass

    teardown_log: list[str] = []

    class _FakeWeb:
        async def close(self) -> None:
            teardown_log.append("web.close")

    class _FakeClient:
        def __init__(self) -> None:
            self.web = _FakeWeb()
            self.listeners: dict[type[Any], list[Any]] = {}

        def add_listener(self, event_cls: type[Any], handler: Any) -> None:
            self.listeners.setdefault(event_cls, []).append(handler)

        async def start(self, *args: Any, **kwargs: Any) -> None:
            for handler in self.listeners.get(_FakeConnectEvent, []):
                res = handler(_FakeConnectEvent())
                if asyncio.iscoroutine(res):
                    await res
            for handler in self.listeners.get(_FakeControlEvent, []):
                res = handler(_FakeControlEvent(action))
                if asyncio.iscoroutine(res):
                    await res

        async def disconnect(self, *, close_client: bool = True) -> None:
            teardown_log.append(f"disconnect(close_client={close_client})")

    adapter = tiktok_mod.TikTokLiveAdapter(
        "synthetic_creator",
        client_factory=lambda **_: _FakeClient(),
        event_classes={
            "live_end": _FakeLiveEndEvent,
            "control": _FakeControlEvent,
            "connect": _FakeConnectEvent,
        },
    )
    connect_calls: list[str] = []
    live_end_calls: list[str] = []
    disconnect_calls: list[str] = []

    status = asyncio.run(
        adapter.run_ws_listener(
            room_id="123456",
            on_event=lambda _ev: None,
            on_connect=lambda: connect_calls.append("connected"),
            on_live_end=lambda: live_end_calls.append("ended"),
            on_disconnect=lambda: disconnect_calls.append("disconnected"),
        )
    )
    assert status == expected_status
    assert len(connect_calls) == 1
    assert len(live_end_calls) == expected_live_end
    assert len(disconnect_calls) == expected_disconnect
    assert teardown_log == ["disconnect(close_client=False)", "web.close"]


def test_phase1_ac1_run_ws_listener_typed_errors_and_teardown() -> None:
    tiktok_mod = _tiktok_mod()
    SignatureRateLimitError = type("SignatureRateLimitError", (Exception,), {})
    AgeRestrictedError = type("AgeRestrictedError", (Exception,), {})

    def _run_case(exc_cls: type[Exception], expected_cls: type[Exception]) -> None:
        teardown_log: list[str] = []

        class _ErrWeb:
            async def close(self) -> None:
                teardown_log.append("web.close")

        class _ErrClient:
            def __init__(self) -> None:
                self.web = _ErrWeb()

            def add_listener(self, event_cls: type[Any], handler: Any) -> None:
                return None

            async def start(self, *args: Any, **kwargs: Any) -> None:
                raise exc_cls("synthetic failure")

            async def disconnect(self, *, close_client: bool = True) -> None:
                teardown_log.append(f"disconnect(close_client={close_client})")

        adapter = tiktok_mod.TikTokLiveAdapter(
            "synthetic_creator",
            client_factory=lambda **_: _ErrClient(),
            event_classes={},
        )
        live_end_calls: list[str] = []
        with pytest.raises(expected_cls):
            asyncio.run(
                adapter.run_ws_listener(
                    room_id="123456",
                    on_event=lambda _ev: None,
                    on_live_end=lambda: live_end_calls.append("ended"),
                )
            )
        assert live_end_calls == []
        assert teardown_log == ["disconnect(close_client=False)", "web.close"]

    for exc_cls, expected_cls in (
        (SignatureRateLimitError, tiktok_mod.RateLimitBackoffError),
        (AgeRestrictedError, tiktok_mod.AgeRestrictedStreamError),
    ):
        _run_case(exc_cls, expected_cls)


# ===========================================================================
# AC 5 & AC 6: Clock Sync, Dedup, ActiveShoppingSnapshot & Zero-PII 5s Counts
# ===========================================================================


def test_ac5_clock_sync_ignores_drifted_elapsed_sec_and_handles_timezones() -> None:
    sync_mod = _sync_mod()
    started = "2026-12-29T10:00:00Z"

    assert sync_mod.compute_synced_sec("2026-12-29T10:00:06.500Z", started) == pytest.approx(6.5)
    assert sync_mod.compute_synced_sec("2026-12-29T17:00:06.500+07:00", started) == pytest.approx(6.5)
    assert sync_mod.compute_synced_sec("2026-12-29T09:59:58.000Z", started) == pytest.approx(-2.0)

    synchronizer = sync_mod.EventSynchronizer(started)
    drifted_comment = {
        "msg_id": "msg-drift-check",
        "type": "comment",
        "timestamp_iso": "2026-12-29T10:00:06.500Z",
        "elapsed_sec": 3.7,  # Drifted by -2.8s into frame 0
        "data": {"comment": "xin gia"},
    }
    frames, snapshot, synced_events = synchronizer.build_segment_frames(
        0,
        0.0,
        10.0,
        [drifted_comment],
        ws_status="CONNECTED",
    )
    assert snapshot is None
    assert [f.frame_index for f in frames] == [0, 1]
    assert frames[0].comments_count == 0
    assert frames[1].comments_count == 1
    assert len(synced_events) == 1


def test_ac5_dedup_bounded_and_active_shopping_snapshot_all_shapes() -> None:
    sync_mod = _sync_mod()
    started = "2026-12-29T10:00:00Z"

    # Both snake_case and camelCase TikTok protobuf shopping event shapes
    snake_ev = {
        "type": "shopping",
        "data": {"product_id": "prod_snake_1", "title": "Synthetic Dress", "price_text": "120.000d"},
    }
    camel_v1 = {
        "type": "shopping",
        "raw": {
            "productSnapShot": {
                "productId": "prod_camel_2",
                "title": "Synthetic Bag",
                "priceInfo": {"priceText": "150.000d"},
            }
        },
    }
    camel_v2 = {
        "type": "shopping",
        "raw": {
            "oecLiveShoppingMessageV2": {
                "commerceInfo": {
                    "popCardInfo": {
                        "popProductId": "prod_v2_3",
                        "title": "Synthetic Shoes",
                        "priceText": "250.000d",
                    }
                }
            }
        },
    }
    invalid_empty_id = {"type": "shopping", "data": {"product_id": "", "title": "Broken", "price_text": "0d"}}

    s1 = sync_mod.extract_active_shopping_snapshot(snake_ev, 12.4)
    s2 = sync_mod.extract_active_shopping_snapshot(camel_v1, -2.0)
    s3 = sync_mod.extract_active_shopping_snapshot(camel_v2, 24.0)
    assert isinstance(s1, ActiveShoppingSnapshot) and s1.product_id == "prod_snake_1" and s1.pinned_at_sec == 12.4
    assert isinstance(s2, ActiveShoppingSnapshot) and s2.product_id == "prod_camel_2" and s2.pinned_at_sec == 0.0
    assert isinstance(s3, ActiveShoppingSnapshot) and s3.product_id == "prod_v2_3" and s3.pinned_at_sec == 24.0
    assert sync_mod.extract_active_shopping_snapshot(invalid_empty_id, 5.0) is None

    # Deduplication & cross-segment snapshot persistence
    synchronizer = sync_mod.EventSynchronizer(started, max_seen_msg_ids=3)
    assert synchronizer.active_shopping_snapshot is None
    join_m1 = {"msg_id": "m1", "type": "join", "timestamp_iso": "2026-12-29T10:00:01Z"}
    assert synchronizer.ingest_event(join_m1) is not None
    assert synchronizer.ingest_event(join_m1) is None
    # Evict m1 by inserting 3 newer distinct msg_ids
    for idx in (2, 3, 4):
        ev = {"msg_id": f"m{idx}", "type": "join", "timestamp_iso": "2026-12-29T10:00:02Z"}
        assert synchronizer.ingest_event(ev) is not None
    join_m1_reborn = {"msg_id": "m1", "type": "join", "timestamp_iso": "2026-12-29T10:00:03Z"}
    assert synchronizer.ingest_event(join_m1_reborn) is not None

    # Segment 0 pins product -> Segment 1 with zero events retains active_shopping_snapshot
    sync2 = sync_mod.EventSynchronizer(started)
    _, snap0, _ = sync2.build_segment_frames(
        0,
        0.0,
        10.0,
        [{"msg_id": "pin0", "timestamp_iso": "2026-12-29T09:59:58Z", **camel_v1}],
        ws_status="CONNECTED",
    )
    assert snap0 is not None and snap0.product_id == "prod_camel_2"
    _, snap1, _ = sync2.build_segment_frames(1, 10.0, 20.0, [], ws_status="CONNECTED")
    assert snap1 is not None and snap1.product_id == "prod_camel_2"


def test_ac5_ac6_anonymous_5s_counters_gift_streaks_midpoint_contiguity_and_zero_pii() -> None:
    sync_mod = _sync_mod()
    started = "2026-12-29T10:00:00Z"
    seg0_events, seg1_events, seg2_events = _make_synthetic_events_by_segment(started)

    assert isinstance(sync_mod.SALES_KEYWORDS, tuple) and len(sync_mod.SALES_KEYWORDS) > 0
    assert sync_mod.count_sales_keywords("chốt đơn mã 01 giá bao nhiêu freeship") >= 1
    assert sync_mod.count_sales_keywords("hello everyone nice weather") == 0

    # Contiguous midpoint frame indices across irregular segment bounds
    idx_seg0 = sync_mod.compute_segment_frame_indices(0.0, 10.04, frame_sec=5, segment_index=0)
    idx_seg1 = sync_mod.compute_segment_frame_indices(10.04, 20.08, frame_sec=5, segment_index=1)
    idx_seg2 = sync_mod.compute_segment_frame_indices(20.08, 25.2, frame_sec=5, segment_index=2, is_final_segment=True)
    all_indices = idx_seg0 + idx_seg1 + idx_seg2
    assert all_indices == [0, 1, 2, 3, 4]

    # Exact midpoint boundary: 12.5 belongs exclusively to the segment where actual_start_sec <= 12.5 < actual_end_sec
    left = sync_mod.compute_segment_frame_indices(0.0, 12.5, frame_sec=5, segment_index=0)
    right = sync_mod.compute_segment_frame_indices(12.5, 22.5, frame_sec=5, segment_index=1)
    assert left == [0, 1]
    assert right == [2, 3]

    synchronizer = sync_mod.EventSynchronizer(started)
    seg0_frames, snap0, _ = synchronizer.build_segment_frames(0, 0.0, 10.04, seg0_events, ws_status="CONNECTED")
    seg1_frames, snap1, _ = synchronizer.build_segment_frames(1, 10.04, 20.08, seg1_events, ws_status="CONNECTED")
    seg2_frames, snap2, _ = synchronizer.build_segment_frames(
        2, 20.08, 25.2, seg2_events, ws_status="CONNECTED", is_final_segment=True
    )

    assert [f.frame_index for f in seg0_frames] == [0, 1]
    assert seg0_frames[0].likes_count == 25
    assert seg0_frames[1].comments_count == 1  # Duplicate msg-comment-001 dropped
    assert seg0_frames[1].sales_keywords_count >= 1
    assert seg0_frames[1].gift_diamonds == 190  # 150 (streak end) + 40 (non-streaking); streaking=True excluded
    assert all(f.has_chat is True for f in seg0_frames)
    assert snap0 is not None and snap0.product_id == "synth_prod_001"

    assert [f.frame_index for f in seg1_frames] == [2, 3]
    assert seg1_frames[0].shares_count == 1
    assert seg1_frames[0].follows_count == 1
    assert seg1_frames[0].joins_count == 1
    assert seg1_frames[0].viewer_count == 412
    assert snap1 is not None and snap1.product_id == "synth_prod_001"

    assert [f.frame_index for f in seg2_frames] == [4]
    assert seg2_frames[0].shopping_events_count == 1
    assert snap2 is not None and snap2.product_id == "synth_prod_002"

    # Zero viewer PII in serialized Kafka MediaSegmentEvent bytes
    sid = str(uuid4())
    producer = FakeKafkaProducer()
    ev = MediaSegmentEvent(
        session_id=sid,
        source_mode="live",
        ws_status="CONNECTED",
        segment_index=0,
        is_final_segment=False,
        actual_start_sec=0.0,
        actual_end_sec=10.04,
        audio_start_sec=0.0,
        audio_end_sec=10.04,
        audio_overlap_sec=0.0,
        video_ts_uri=build_s3_uri("highlight-lake", session_segment_ts_key(sid, 0)),
        audio_flac_uri=build_s3_uri("highlight-lake", session_audio_flac_key(sid, 0)),
        frames_tar_uri=build_s3_uri("highlight-lake", session_frames_tar_key(sid, 0)),
        events_jsonl_uri=build_s3_uri("highlight-lake", session_events_jsonl_key(sid, 0)),
        active_shopping_snapshot=snap0,
        frames_5s=seg0_frames,
    )
    payload_bytes = publish_event(producer, TOPIC_MEDIA_SEGMENTS, media_segment_key(sid, 0, 6), ev)
    assert len(payload_bytes) <= MAX_EVENT_BYTES
    payload_text = payload_bytes.decode("utf-8")
    for pii in PII_SENTINELS:
        assert pii not in payload_text


# ===========================================================================
# AC 4 & AC 7: RollingSegmentRecorder Real FFmpeg Integration & Degradation
# ===========================================================================


def test_ac7_build_rolling_segment_cmd_enforces_stream_copy_and_segment_flags(tmp_path: Path) -> None:
    recorder_mod = _recorder_mod()
    pattern = tmp_path / "seg_%05d.ts"
    cmd = recorder_mod.build_rolling_segment_cmd(
        "https://stream.example.invalid/live.flv",
        pattern,
        seg_duration_sec=10,
        input_args=("-reconnect", "1"),
    )

    assert cmd[0] == "ffmpeg"
    assert "-c" in cmd and cmd[cmd.index("-c") + 1] == "copy"
    assert "-f" in cmd and cmd[cmd.index("-f") + 1] == "segment"
    assert "-segment_time" in cmd and cmd[cmd.index("-segment_time") + 1] == "10"
    assert "-reset_timestamps" in cmd and cmd[cmd.index("-reset_timestamps") + 1] == "0"
    assert cmd.index("-reconnect") < cmd.index("-i")
    assert str(pattern) == cmd[-1]


def test_ac7_rolling_segment_recorder_real_ffmpeg_end_to_end(synthetic_video_22s: Path, tmp_path: Path) -> None:
    recorder_mod = _recorder_mod()
    settings = Settings()
    sid = str(uuid4())
    started_at = "2026-12-29T10:00:00Z"

    seg_dir = tmp_path / "segments"
    seg_dir.mkdir()
    cmd = recorder_mod.build_rolling_segment_cmd(synthetic_video_22s, seg_dir / "seg_%05d.ts", seg_duration_sec=10)
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"FFmpeg rolling segment failed: {proc.stderr}"
    ts_files = sorted(seg_dir.glob("seg_*.ts"))
    assert len(ts_files) == 3

    s3 = FakeS3Client()
    producer = FakeKafkaProducer()
    db_engine = RecordingFakeEngine()
    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=settings,
        recording_started_at=started_at,
        s3_client=s3,
        kafka_producer=producer,
        db_engine=db_engine,
        ws_status="CONNECTED",
        has_chat_enabled=True,
        work_dir=tmp_path / "work",
    )

    events_by_seg = _make_synthetic_events_by_segment(started_at)
    artifacts = []
    for idx, ts_path in enumerate(ts_files):
        is_final = idx == len(ts_files) - 1
        seg_events = events_by_seg[idx] if idx < len(events_by_seg) else []
        artifact = recorder.process_closed_segment(idx, ts_path, seg_events, is_final_segment=is_final)
        artifacts.append(artifact)

    # 1. Exact ffprobe bounds continuity
    assert artifacts[0].actual_start_sec == 0.0
    prev_end = 0.0
    all_frame_indices: list[int] = []
    for idx, art in enumerate(artifacts):
        probed_ts = recorder_mod.probe_media(ts_files[idx])
        assert probed_ts.has_video is True
        assert probed_ts.has_audio is True
        assert art.actual_start_sec == pytest.approx(prev_end, abs=1e-6)
        assert art.actual_end_sec == round(art.actual_start_sec + probed_ts.duration_sec, 3)
        assert art.actual_start_sec < art.actual_end_sec
        prev_end = art.actual_end_sec

        # 2. Overlapped 16 kHz mono FLAC verification
        if idx == 0:
            assert art.audio_overlap_sec == 0.0
            assert art.audio_start_sec == 0.0
        else:
            expected_start = round(max(0.0, art.actual_start_sec - settings.audio_overlap_sec), 3)
            assert art.audio_start_sec == expected_start
            assert art.audio_overlap_sec == pytest.approx(art.actual_start_sec - expected_start, abs=0.05)
        assert art.audio_end_sec == art.actual_end_sec

        flac_key = session_audio_flac_key(sid, idx)
        flac_bytes = s3.objects[(settings.minio_bucket, flac_key)]
        flac_check_path = tmp_path / f"check_{idx}.flac"
        flac_check_path.write_bytes(flac_bytes)
        probed_flac = recorder_mod.probe_media(flac_check_path)
        assert probed_flac.audio_codec == "flac"
        assert probed_flac.sample_rate_hz == 16000
        assert probed_flac.channels == 1
        expected_audio_dur = art.audio_end_sec - art.audio_start_sec
        assert abs(probed_flac.duration_sec - expected_audio_dur) <= 0.35

        # 3. 5s JPEG frame tar verification (IMAGES_PER_FRAME=1, width <= 480)
        tar_key = session_frames_tar_key(sid, idx)
        tar_bytes = s3.objects[(settings.minio_bucket, tar_key)]
        with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:*") as tf:
            members = [m for m in tf.getmembers() if m.isfile()]
            expected_names = [frame_entry_name(f.frame_index) for f in art.event.frames_5s]
            assert [m.name for m in members] == expected_names
            for member in members:
                extracted = tf.extractfile(member)
                assert extracted is not None
                jpeg_bytes = extracted.read()
                width, height = _parse_jpeg_dimensions(jpeg_bytes)
                assert 0 < width <= 480
                assert height > 0

        all_frame_indices.extend(f.frame_index for f in art.event.frames_5s)

        # 4. All 4 MinIO artifacts uploaded under sessions/<session_id>/
        for key in (
            session_segment_ts_key(sid, idx),
            flac_key,
            tar_key,
            session_events_jsonl_key(sid, idx),
        ):
            assert (settings.minio_bucket, key) in s3.objects

        # 5. Kafka event contract, partition key, and zero-PII
        msg = producer.messages[idx]
        assert msg["topic"] == TOPIC_MEDIA_SEGMENTS
        assert msg["key"] == media_segment_key(sid, idx, settings.kafka_segment_partitions)
        assert len(msg["value"]) <= MAX_EVENT_BYTES
        parsed = MediaSegmentEvent.model_validate_json(msg["value"])
        assert parsed.schema_version == "2.0"
        assert parsed.segment_index == idx
        assert parsed.is_final_segment == (idx == len(ts_files) - 1)
        payload_text = msg["value"].decode("utf-8")
        for pii in PII_SENTINELS:
            assert pii not in payload_text

    # Contiguous gapless 5s frame indices across segments
    assert all_frame_indices == list(range(len(all_frame_indices)))
    assert len(all_frame_indices) >= 4

    # 6. DB telemetry: media_segments upsert (COLLECTED), sessions STREAMING update, pipeline_metrics collect_segment
    executed_sql = [(sql.upper(), params) for sql, params in db_engine.executed]
    assert any(
        "INTO MEDIA_SEGMENTS" in sql and params.get("status") == "COLLECTED" for sql, params in executed_sql
    )
    assert any(
        "UPDATE SESSIONS" in sql and ("STREAMING" in sql or params.get("status") == "STREAMING")
        for sql, params in executed_sql
    )
    assert any(
        "INTO PIPELINE_METRICS" in sql and params.get("stage") == "collect_segment" for sql, params in executed_sql
    )


def test_ac4_recorder_device_blocked_degrades_ws_while_continuing_capture(
    synthetic_video_22s: Path, tmp_path: Path
) -> None:
    recorder_mod = _recorder_mod()
    settings = Settings()
    sid = str(uuid4())
    seg_dir = tmp_path / "segs"
    seg_dir.mkdir()
    cmd = recorder_mod.build_rolling_segment_cmd(synthetic_video_22s, seg_dir / "seg_%05d.ts", seg_duration_sec=10)
    assert subprocess.run(cmd, capture_output=True, check=False).returncode == 0
    ts_files = sorted(seg_dir.glob("seg_*.ts"))

    s3 = FakeS3Client()
    producer = FakeKafkaProducer()
    db_engine = RecordingFakeEngine()
    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=settings,
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=s3,
        kafka_producer=producer,
        db_engine=db_engine,
        ws_status="CONNECTED",
        has_chat_enabled=True,
        work_dir=tmp_path / "work",
    )

    art0 = recorder.process_closed_segment(0, ts_files[0], [], is_final_segment=False)
    assert art0.event.ws_status == "CONNECTED"
    assert all(f.has_chat is True for f in art0.event.frames_5s)

    recorder.mark_ws_degraded("DEVICE_BLOCKED")
    assert recorder.ws_status == "DEGRADED"
    assert recorder.has_chat_enabled is False
    assert any(
        "UPDATE SESSIONS" in sql.upper() and ("DEGRADED" in sql.upper() or params.get("ws_status") == "DEGRADED")
        for sql, params in db_engine.executed
    )

    art1 = recorder.process_closed_segment(1, ts_files[1], [], is_final_segment=False)
    assert art1.event.ws_status == "DEGRADED"
    assert all(f.has_chat is False for f in art1.event.frames_5s)
    assert (settings.minio_bucket, session_segment_ts_key(sid, 1)) in s3.objects
    assert (settings.minio_bucket, session_audio_flac_key(sid, 1)) in s3.objects


def test_phase1_ac2_recorder_mark_ws_connected_restores_state_and_updates_db(
    synthetic_video_22s: Path, tmp_path: Path
) -> None:
    recorder_mod = _recorder_mod()
    settings = Settings()
    sid = str(uuid4())
    seg_dir = tmp_path / "segs_recover"
    seg_dir.mkdir()
    cmd = recorder_mod.build_rolling_segment_cmd(synthetic_video_22s, seg_dir / "seg_%05d.ts", seg_duration_sec=10)
    assert subprocess.run(cmd, capture_output=True, check=False).returncode == 0
    ts_files = sorted(seg_dir.glob("seg_*.ts"))

    s3 = FakeS3Client()
    producer = FakeKafkaProducer()
    db_engine = RecordingFakeEngine()
    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=settings,
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=s3,
        kafka_producer=producer,
        db_engine=db_engine,
        ws_status="CONNECTED",
        has_chat_enabled=True,
        work_dir=tmp_path / "work",
    )

    recorder.mark_ws_degraded("WS_DISCONNECTED")
    art0 = recorder.process_closed_segment(0, ts_files[0], [], is_final_segment=False)
    assert art0.event.ws_status == "DEGRADED"
    assert all(f.has_chat is False for f in art0.event.frames_5s)

    db_engine.executed.clear()
    recorder.mark_ws_connected()
    assert recorder.ws_status == "CONNECTED"
    assert recorder.has_chat_enabled is True
    assert any(
        "UPDATE SESSIONS" in sql.upper()
        and ("CONNECTED" in sql.upper() or params.get("ws_status") == "CONNECTED")
        and ("ERROR_MESSAGE = NULL" in " ".join(sql.upper().split()) or params.get("error_message") is None)
        for sql, params in db_engine.executed
    )

    art1 = recorder.process_closed_segment(1, ts_files[1], [], is_final_segment=False)
    assert art1.event.ws_status == "CONNECTED"
    assert all(f.has_chat is True for f in art1.event.frames_5s)


def test_phase1_ac2_recorder_mark_ws_connected_propagates_lease_lost_and_swallows_db_error(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    recorder_mod = _recorder_mod()
    watcher_mod = _watcher_mod()

    class _RaisingBeginEngine:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        @contextmanager
        def begin(self) -> Any:
            raise self._exc
            yield

    # Single-fault 1: LeaseLost propagates out of mark_ws_connected()
    rec_lease = recorder_mod.RollingSegmentRecorder(
        session_id=str(uuid4()),
        source_mode="live",
        settings=Settings(),
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        db_engine=_RaisingBeginEngine(watcher_mod.LeaseLost("lease lost by competing worker")),
        ws_status="DEGRADED",
        has_chat_enabled=False,
        work_dir=tmp_path / "work_lease",
    )
    with pytest.raises(watcher_mod.LeaseLost):
        rec_lease.mark_ws_connected()

    # Single-fault 2: transient DB error is swallowed and logged without crashing
    rec_db_err = recorder_mod.RollingSegmentRecorder(
        session_id=str(uuid4()),
        source_mode="live",
        settings=Settings(),
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        db_engine=_RaisingBeginEngine(RuntimeError("transient postgres connection reset")),
        ws_status="DEGRADED",
        has_chat_enabled=False,
        work_dir=tmp_path / "work_db_err",
    )
    with caplog.at_level(logging.WARNING):
        rec_db_err.mark_ws_connected()

    assert rec_db_err.ws_status == "CONNECTED"
    assert rec_db_err.has_chat_enabled is True
    assert len(caplog.records) >= 1


def test_phase1_ac2_recorder_process_closed_segment_snapshots_ws_state_atomically(
    synthetic_video_22s: Path, tmp_path: Path
) -> None:
    recorder_mod = _recorder_mod()
    settings = Settings()
    sid = str(uuid4())
    seg_dir = tmp_path / "segs_atomic"
    seg_dir.mkdir()
    cmd = recorder_mod.build_rolling_segment_cmd(synthetic_video_22s, seg_dir / "seg_%05d.ts", seg_duration_sec=10)
    assert subprocess.run(cmd, capture_output=True, check=False).returncode == 0
    ts_files = sorted(seg_dir.glob("seg_*.ts"))

    recorder_holder: list[Any] = []

    class _DegradingDuringUploadS3(FakeS3Client):
        def __init__(self) -> None:
            super().__init__()
            self._triggered = False

        def upload_file(self, Filename: str, Bucket: str, Key: str, ExtraArgs: Mapping[str, Any] | None = None) -> None:
            if not self._triggered and recorder_holder:
                self._triggered = True
                recorder_holder[0].mark_ws_degraded("MID_SEGMENT_DEGRADE")
            super().upload_file(Filename, Bucket, Key, ExtraArgs=ExtraArgs)

    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=settings,
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=_DegradingDuringUploadS3(),
        kafka_producer=FakeKafkaProducer(),
        db_engine=RecordingFakeEngine(),
        ws_status="CONNECTED",
        has_chat_enabled=True,
        work_dir=tmp_path / "work_atomic",
    )
    recorder_holder.append(recorder)

    art0 = recorder.process_closed_segment(0, ts_files[0], [], is_final_segment=False)
    assert art0.event.ws_status == "CONNECTED"
    assert all(f.has_chat is True for f in art0.event.frames_5s)

    art1 = recorder.process_closed_segment(1, ts_files[1], [], is_final_segment=False)
    assert art1.event.ws_status == "DEGRADED"
    assert all(f.has_chat is False for f in art1.event.frames_5s)


def test_ac7_media_error_and_timeout_single_fault_handling(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    recorder_mod = _recorder_mod()

    # Missing file -> MediaError
    with pytest.raises(recorder_mod.MediaError):
        recorder_mod.probe_media(tmp_path / "does_not_exist.ts")

    # Corrupt file -> MediaError
    corrupt = tmp_path / "corrupt.ts"
    corrupt.write_bytes(b"not-a-valid-mpegts-stream")
    with pytest.raises(recorder_mod.MediaError):
        recorder_mod.probe_media(corrupt)

    # Subprocess timeout -> MediaTimeoutError (subclass of MediaError)
    def _raise_timeout(*args: Any, **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired(cmd=["ffprobe"], timeout=0.01)

    monkeypatch.setattr(subprocess, "run", _raise_timeout)
    policy = recorder_mod.MediaSubprocessPolicy(ffprobe_timeout_sec=0.01, max_retries=0, retry_backoff_sec=0.0)
    with pytest.raises(recorder_mod.MediaTimeoutError):
        recorder_mod.probe_media(corrupt, policy=policy)
    monkeypatch.undo()

    # Permanent segment processing failure on corrupt ts raises MediaError and if DLQ emitted validates as Claim-Check
    sid = str(uuid4())
    producer = FakeKafkaProducer()
    recorder = recorder_mod.RollingSegmentRecorder(
        session_id=sid,
        source_mode="live",
        settings=Settings(),
        recording_started_at="2026-12-29T10:00:00Z",
        s3_client=FakeS3Client(),
        kafka_producer=producer,
        work_dir=tmp_path / "dlq_work",
        policy=recorder_mod.MediaSubprocessPolicy(max_retries=0, retry_backoff_sec=0.0),
    )
    with pytest.raises(recorder_mod.MediaError):
        recorder.process_closed_segment(0, corrupt, [])
    dlq_msgs = [m for m in producer.messages if m["topic"] == TOPIC_PIPELINE_DLQ]
    for msg in dlq_msgs:
        assert msg["key"] == dlq_key(sid)
        dlq_event = PipelineDlqEvent.model_validate_json(msg["value"])
        assert dlq_event.stage == "collect_segment"


# ===========================================================================
# AC 8: LiveReplayRunner (1x, 4x, max, is_final_segment & Input Validation)
# ===========================================================================


@pytest.mark.parametrize(
    ("raw_speed", "expected"),
    [
        ("max", None),
        ("MAX", None),
        ("1x", 1.0),
        ("4x", 4.0),
        ("2.5", 2.5),
        (4.0, 4.0),
    ],
)
def test_ac8_parse_replay_speed_valid_inputs(raw_speed: str | float, expected: float | None) -> None:
    replay_mod = _replay_mod()
    assert replay_mod.parse_replay_speed(raw_speed) == expected


@pytest.mark.parametrize("bad_speed", ["0x", 0.0, -1.0, "-4x", "fast", "", float("nan"), float("inf")])
def test_ac8_parse_replay_speed_single_fault_rejections(bad_speed: str | float) -> None:
    replay_mod = _replay_mod()
    with pytest.raises(ValueError):
        replay_mod.parse_replay_speed(bad_speed)


def test_ac8_live_replay_runner_max_with_events_and_session_json(
    synthetic_video_22s: Path, tmp_path: Path
) -> None:
    replay_mod = _replay_mod()
    settings = Settings()
    started_at = "2026-12-29T10:00:00Z"

    events_path = tmp_path / "events.jsonl"
    raw_lines = "\n".join(json.dumps(e) for e in _make_synthetic_events(started_at)) + "\n"
    events_path.write_text(raw_lines, encoding="utf-8")
    session_json_path = tmp_path / "session.json"
    session_json_path.write_text(json.dumps({"recording": {"started_at": started_at}}), encoding="utf-8")

    s3 = FakeS3Client()
    producer = FakeKafkaProducer()
    sleeps: list[float] = []
    runner = replay_mod.LiveReplayRunner(
        settings=settings,
        s3_client=s3,
        kafka_producer=producer,
        sleep_fn=sleeps.append,
    )

    result = runner.run(
        synthetic_video_22s,
        events_path=events_path,
        session_json_path=session_json_path,
        speed="max",
        work_dir=tmp_path / "replay_max",
    )

    assert result.source_mode == "replay"
    assert result.ws_status == "REPLAY"
    assert result.total_segments == 3
    assert result.total_frames >= 4
    assert result.duration_sec > 20.0
    assert sleeps == []
    assert len(result.events_emitted) == result.total_segments
    assert [e.is_final_segment for e in result.events_emitted] == [False, False, True]
    assert all(e.source_mode == "replay" and e.ws_status == "REPLAY" for e in result.events_emitted)
    assert all(f.has_chat is True for e in result.events_emitted for f in e.frames_5s)

    # Zero viewer PII across all emitted replay events
    for msg in producer.messages:
        assert msg["topic"] == TOPIC_MEDIA_SEGMENTS
        text = msg["value"].decode("utf-8")
        for pii in PII_SENTINELS:
            assert pii not in text


def test_ac8_live_replay_runner_without_events_sets_has_chat_false(
    synthetic_video_22s: Path, tmp_path: Path
) -> None:
    replay_mod = _replay_mod()
    runner = replay_mod.LiveReplayRunner(
        settings=Settings(),
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        sleep_fn=lambda _: None,
    )

    result = runner.run(
        synthetic_video_22s,
        events_path=None,
        speed="max",
        work_dir=tmp_path / "replay_no_events",
    )
    assert result.ws_status == "REPLAY"
    assert result.events_emitted[-1].is_final_segment is True
    assert all(f.has_chat is False for e in result.events_emitted for f in e.frames_5s)


def test_ac8_live_replay_runner_pacing_1x_vs_4x(synthetic_video_22s: Path, tmp_path: Path) -> None:
    replay_mod = _replay_mod()
    settings = Settings()

    sleeps_4x: list[float] = []
    runner_4x = replay_mod.LiveReplayRunner(
        settings=settings,
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        sleep_fn=sleeps_4x.append,
    )
    res_4x = runner_4x.run(synthetic_video_22s, speed="4x", work_dir=tmp_path / "pace_4x")

    sleeps_1x: list[float] = []
    runner_1x = replay_mod.LiveReplayRunner(
        settings=settings,
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        sleep_fn=sleeps_1x.append,
    )
    res_1x = runner_1x.run(synthetic_video_22s, speed="1x", work_dir=tmp_path / "pace_1x")

    assert res_1x.total_segments == res_4x.total_segments
    assert len(sleeps_4x) in {res_4x.total_segments - 1, res_4x.total_segments}
    assert len(sleeps_1x) == len(sleeps_4x)
    assert all(s > 0 for s in sleeps_4x)
    for idx, sleep_sec in enumerate(sleeps_4x):
        seg_dur = res_4x.events_emitted[idx].actual_end_sec - res_4x.events_emitted[idx].actual_start_sec
        assert sleep_sec == pytest.approx(seg_dur / 4.0, abs=0.2)
    assert sum(sleeps_1x) == pytest.approx(4.0 * sum(sleeps_4x), rel=0.05)


def test_ac8_live_replay_runner_single_fault_rejections(synthetic_video_22s: Path, tmp_path: Path) -> None:
    replay_mod = _replay_mod()
    runner = replay_mod.LiveReplayRunner(
        settings=Settings(),
        s3_client=FakeS3Client(),
        kafka_producer=FakeKafkaProducer(),
        sleep_fn=lambda _: None,
    )

    # Fault 1: missing video file (all other args valid)
    with pytest.raises((FileNotFoundError, ValueError)):
        runner.run(tmp_path / "missing_video.mp4", speed="max")

    # Fault 2: invalid speed (video file valid)
    with pytest.raises(ValueError):
        runner.run(synthetic_video_22s, speed="invalid-speed")

    # Fault 3: nonexistent events_path explicitly supplied (video & speed valid)
    with pytest.raises(FileNotFoundError):
        runner.run(synthetic_video_22s, events_path=tmp_path / "missing_events.jsonl", speed="max")

    # Fault 4: invalid session_id (video & speed valid)
    with pytest.raises(ValueError):
        runner.run(synthetic_video_22s, speed="max", session_id="not-a-uuid")


# ===========================================================================
# Entrypoint Parity (CLI + Package Exports) & AC 9 (Cleanup, Dockerfile, Docs)
# ===========================================================================


def test_entrypoints_package_exports_and_cli_help() -> None:
    pkg = _load_mod("serving.collector")
    worker_mod = _worker_mod()
    replay_mod = _replay_mod()

    for symbol in (
        "ChannelWatcher",
        "EventSynchronizer",
        "LiveReplayRunner",
        "RollingSegmentRecorder",
        "TikTokLiveAdapter",
    ):
        assert hasattr(pkg, symbol), f"serving.collector must export {symbol}"

    assert hasattr(worker_mod, "CollectorWorker")
    assert callable(getattr(worker_mod, "main", None))
    assert callable(getattr(replay_mod, "main", None))

    for mod_name in ("serving.collector.replay", "serving.collector.worker"):
        proc = subprocess.run(
            [sys.executable, "-m", mod_name, "--help"],
            capture_output=True,
            text=True,
            check=False,
            cwd=str(REPO_ROOT),
        )
        assert proc.returncode == 0, f"{mod_name} --help failed: {proc.stderr}"
        assert "usage" in proc.stdout.lower()


def test_ac9_obsolete_ingest_removed_and_collector_dockerfile_present() -> None:
    assert not (REPO_ROOT / "serving" / "ingest").exists(), "Obsolete serving/ingest/ must be deleted in Phase 2"
    assert not (REPO_ROOT / "tests" / "test_ingest_and_chunking.py").exists(), (
        "Obsolete tests/test_ingest_and_chunking.py must be deleted in Phase 2"
    )

    dockerfile = COLLECTOR_DIR / "Dockerfile"
    assert dockerfile.is_file(), "serving/collector/Dockerfile must exist"
    content = dockerfile.read_text(encoding="utf-8")
    assert "python:3.11" in content or "python:3.12" in content
    assert "ffmpeg" in content.lower()
    assert "serving.collector.worker" in content


def test_ac9_collector_module_boundaries_and_lazy_tiktoklive_import() -> None:
    required_files = (
        "__init__.py",
        "sync.py",
        "tiktok.py",
        "recorder.py",
        "watcher.py",
        "replay.py",
        "worker.py",
    )
    for filename in required_files:
        assert (COLLECTOR_DIR / filename).is_file(), f"Missing required module serving/collector/{filename}"

    banned_roots = {"crawler", "labeling", "training"}
    for py_file in sorted(COLLECTOR_DIR.rglob("*.py")):
        source = py_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in banned_roots, f"Forbidden import {alias.name} in {py_file}"
                    assert not alias.name.startswith("serving.ingest"), f"Legacy ingest import in {py_file}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in banned_roots, f"Forbidden import from {node.module} in {py_file}"
                assert not node.module.startswith("serving.ingest"), f"Legacy ingest import in {py_file}"

        # Top-level statements must NOT unconditionally import TikTokLive
        for top_node in tree.body:
            if isinstance(top_node, ast.Import):
                for alias in top_node.names:
                    assert not alias.name.startswith("TikTokLive"), f"Top-level TikTokLive import in {py_file}"
            elif isinstance(top_node, ast.ImportFrom) and top_node.module:
                assert not top_node.module.startswith("TikTokLive"), f"Top-level TikTokLive import in {py_file}"

    tiktok_src = (COLLECTOR_DIR / "tiktok.py").read_text(encoding="utf-8")
    assert re.search(r"@\w+\.on\b", tiktok_src) is None, "Must never use @client.on decorator in tiktok.py"


def test_ac9_phase2_checklists_checked_off_preserving_phase1() -> None:
    tasks_text = (REPO_ROOT / "docs" / "features" / "live-collection-and-sync" / "tasks.md").read_text(encoding="utf-8")
    assert len(re.findall(r"^- \[ \]", tasks_text, flags=re.MULTILINE)) == 0, (
        "All Phase 2 items in docs/features/live-collection-and-sync/tasks.md must be checked off"
    )
    assert len(re.findall(r"^- \[x\]", tasks_text, flags=re.MULTILINE)) >= 7

    plan_text = (REPO_ROOT / "docs" / "specs" / "delivery-plan.md").read_text(encoding="utf-8")
    phase1_match = re.search(r"## Phase 1:.*?(?=\n## Phase 2:)", plan_text, flags=re.DOTALL)
    phase2_match = re.search(r"## Phase 2:.*?(?=\n## Phase 3:)", plan_text, flags=re.DOTALL)
    assert phase1_match is not None and phase2_match is not None
    assert len(re.findall(r"^- \[x\]", phase1_match.group(0), flags=re.MULTILINE)) == 5
    assert len(re.findall(r"^- \[ \]", phase2_match.group(0), flags=re.MULTILINE)) == 0
    assert len(re.findall(r"^- \[x\]", phase2_match.group(0), flags=re.MULTILINE)) == 5


def test_probe_media_prefers_video_duration_and_falls_back_for_audio_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder_mod = importlib.import_module("serving.collector.recorder")
    sample_ts = tmp_path / "seg.ts"
    sample_ts.write_bytes(b"placeholder")
    sample_flac = tmp_path / "seg.flac"
    sample_flac.write_bytes(b"placeholder")

    def _fake_ts_run(*_args, **_kwargs):
        payload = {
            "format": {"duration": "10.049300"},
            "streams": [
                {
                    "codec_type": "video",
                    "codec_name": "h264",
                    "duration": "9.999300",
                    "disposition": {"attached_pic": 0},
                },
                {
                    "codec_type": "audio",
                    "codec_name": "aac",
                    "duration": "10.022700",
                    "sample_rate": "44100",
                    "channels": 2,
                },
            ],
        }
        return subprocess.CompletedProcess(
            args=["ffprobe"],
            returncode=0,
            stdout=json.dumps(payload).encode(),
            stderr=b"",
        )

    monkeypatch.setattr(recorder_mod, "_run_media_command", _fake_ts_run)
    ts_probe = recorder_mod.probe_media(sample_ts)
    assert ts_probe.duration_sec == pytest.approx(9.9993, abs=1e-6)
    assert ts_probe.has_video is True and ts_probe.has_audio is True

    def _fake_flac_run(*_args, **_kwargs):
        payload = {
            "format": {"duration": "11.936300"},
            "streams": [
                {"codec_type": "audio", "codec_name": "flac", "sample_rate": "16000", "channels": 1},
            ],
        }
        return subprocess.CompletedProcess(
            args=["ffprobe"],
            returncode=0,
            stdout=json.dumps(payload).encode(),
            stderr=b"",
        )

    monkeypatch.setattr(recorder_mod, "_run_media_command", _fake_flac_run)
    flac_probe = recorder_mod.probe_media(sample_flac)
    assert flac_probe.duration_sec == pytest.approx(11.9363, abs=1e-6)
    assert flac_probe.has_video is False and flac_probe.has_audio is True
