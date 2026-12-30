"""Fan out committed Kafka pipeline events and reconcile v2 DB state over SSE."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import TracebackType
from typing import Any
from uuid import uuid4

from anyio import to_thread
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from starlette.concurrency import run_in_threadpool

from serving.api.deps import ApiResources
from serving.common.events import ClipCutEvent, ClipsReadyEvent, HighlightSeedEvent

logger = logging.getLogger(__name__)
_CONNECT_SNAPSHOT = text("SELECT pg_current_snapshot()::text")
_PG_COMMIT_TS_ENABLED = text("SHOW track_commit_timestamp")

_CHANNEL_COLUMNS = """
    SELECT id AS channel_id, unique_id, display_name, enabled, live_status,
           active_session_id, last_error, updated_at
"""
_CHANNELS = text(_CHANNEL_COLUMNS + "FROM channels ORDER BY created_at DESC, id DESC")
_PG_CHANNELS = text(
    _CHANNEL_COLUMNS
    + ", NOT pg_visible_in_snapshot(channels.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM channels ORDER BY created_at DESC, id DESC",
)
_PG_COMMIT_TS_CHANNELS = text(
    _CHANNEL_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(channels.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM channels ORDER BY created_at DESC, id DESC",
)

_SESSION_COLUMNS = """
    SELECT sessions.id AS session_id, sessions.channel_id, sessions.source_mode,
           sessions.status, sessions.ws_status, sessions.total_segments,
           sessions.processed_segments, sessions.processed_minutes,
           sessions.highlights_finalized, sessions.error_message, sessions.updated_at,
           (SELECT COUNT(*) FROM clips WHERE clips.session_id = sessions.id) AS clip_count
"""
_SESSIONS = text(_SESSION_COLUMNS + "FROM sessions")
_PG_SESSIONS = text(
    _SESSION_COLUMNS
    + ", NOT pg_visible_in_snapshot(sessions.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM sessions",
)
_PG_COMMIT_TS_SESSIONS = text(
    _SESSION_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(sessions.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM sessions",
)

_SEED_COLUMNS = """
    SELECT id AS seed_id, session_id, run_start_frame, run_end_frame, seed_frame,
           seed_sec, run_frame_count, confidence, model_version, status, created_at
"""
_SEEDS = text(_SEED_COLUMNS + "FROM highlight_seeds ORDER BY created_at ASC, seed_frame ASC, id ASC")
_PG_SEEDS = text(
    _SEED_COLUMNS
    + ", NOT pg_visible_in_snapshot("
    + "highlight_seeds.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM highlight_seeds ORDER BY created_at ASC, seed_frame ASC, id ASC",
)
_PG_COMMIT_TS_SEEDS = text(
    _SEED_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(highlight_seeds.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM highlight_seeds ORDER BY created_at ASC, seed_frame ASC, id ASC",
)

_CLIP_COLUMNS = """
    SELECT clips.id AS clip_id, clips.session_id, clips.highlight_id, clips.cut_status,
           clips.cut_mode, clips.actual_start_sec, clips.actual_end_sec, clips.duration_sec,
           clips.vlm_status, clips.product_name, clips.price_text, clips.promo_text,
           clips.product_image_uri, clips.review_status, clips.review_note, clips.reviewed_at,
           clips.created_at, clips.updated_at, highlights.batch_seq
"""
_CLIPS = text(
    _CLIP_COLUMNS
    + "FROM clips JOIN highlights ON highlights.id = clips.highlight_id "
    + "ORDER BY highlights.batch_seq ASC, clips.created_at ASC, clips.id ASC",
)
_PG_CLIPS = text(
    _CLIP_COLUMNS
    + ", NOT pg_visible_in_snapshot(clips.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM clips JOIN highlights ON highlights.id = clips.highlight_id "
    + "ORDER BY highlights.batch_seq ASC, clips.created_at ASC, clips.id ASC",
)
_PG_COMMIT_TS_CLIPS = text(
    _CLIP_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(clips.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM clips JOIN highlights ON highlights.id = clips.highlight_id "
    + "ORDER BY highlights.batch_seq ASC, clips.created_at ASC, clips.id ASC",
)

_UPLOAD_COLUMNS = """
    SELECT id AS upload_id, channel_id, status, bytes_received, total_bytes,
           session_id, error_message, updated_at
"""
_UPLOADS = text(_UPLOAD_COLUMNS + "FROM upload_sessions")
_PG_UPLOADS = text(
    _UPLOAD_COLUMNS
    + ", NOT pg_visible_in_snapshot("
    + "upload_sessions.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM upload_sessions",
)
_PG_COMMIT_TS_UPLOADS = text(
    _UPLOAD_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(upload_sessions.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM upload_sessions",
)

_EXPORT_COLUMNS = """
    SELECT id AS job_id, scope, status, total_clips, processed_clips,
           file_size_bytes, expires_at, error_message, updated_at
"""
_EXPORTS = text(_EXPORT_COLUMNS + "FROM export_jobs")
_PG_EXPORTS = text(
    _EXPORT_COLUMNS
    + ", NOT pg_visible_in_snapshot("
    + "export_jobs.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM export_jobs",
)
_PG_COMMIT_TS_EXPORTS = text(
    _EXPORT_COLUMNS
    + ", COALESCE(pg_xact_commit_timestamp(export_jobs.xmin) >= :connected_at, FALSE) AS committed_after_connect "
    + "FROM export_jobs",
)

RelayEvent = HighlightSeedEvent | ClipCutEvent | ClipsReadyEvent


@dataclass(frozen=True)
class _RelayItem:
    event: RelayEvent | None = None
    resync_reason: str | None = None


@dataclass(frozen=True)
class _ChannelSnapshot:
    payload: dict[str, Any]
    updated_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _SessionSnapshot:
    payload: dict[str, Any]
    updated_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _SeedSnapshot:
    payload: dict[str, Any]
    session_id: str
    seed_id: str
    created_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _ClipSnapshot:
    payload: dict[str, Any]
    review_payload: dict[str, Any]
    session_id: str
    clip_id: str
    cut_status: str
    vlm_status: str
    created_at: datetime
    updated_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _UploadSnapshot:
    payload: dict[str, Any]
    updated_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _ExportSnapshot:
    payload: dict[str, Any]
    status: str
    updated_at: datetime
    committed_after_connect: bool | None = None


@dataclass(frozen=True)
class _FullSnapshot:
    channels: dict[str, _ChannelSnapshot]
    sessions: dict[str, _SessionSnapshot]
    seeds: tuple[_SeedSnapshot, ...]
    clips: tuple[_ClipSnapshot, ...]
    uploads: dict[str, _UploadSnapshot] = field(default_factory=dict)
    exports: dict[str, _ExportSnapshot] = field(default_factory=dict)


def _timestamp(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed


def _parse_kafka_event(raw_value: Any, topic: str | None, resources: ApiResources) -> RelayEvent | None:
    if isinstance(raw_value, (bytes, bytearray)):
        raw_text = raw_value.decode("utf-8", errors="strict")
    elif isinstance(raw_value, str):
        raw_text = raw_value
    else:
        return None
    settings = resources.settings
    if topic == settings.kafka_topic_highlights_seeds:
        return HighlightSeedEvent.model_validate_json(raw_text)
    if topic == settings.kafka_topic_clips_cut:
        return ClipCutEvent.model_validate_json(raw_text)
    if topic == settings.kafka_topic_clips_ready:
        return ClipsReadyEvent.model_validate_json(raw_text)
    parsed = json.loads(raw_text)
    if not isinstance(parsed, dict):
        return None
    if "seed_id" in parsed:
        return HighlightSeedEvent.model_validate(parsed)
    if "clip_minio_uri" in parsed:
        return ClipCutEvent.model_validate(parsed)
    return ClipsReadyEvent.model_validate(parsed)


class KafkaRelay:
    """Run one consumer per API process across seeds, cut clips, and VLM ready topics."""

    def __init__(self, resources: ApiResources) -> None:
        self.resources = resources
        self.subscribers: set[asyncio.Queue[_RelayItem]] = set()
        self.task: asyncio.Task[None] | None = None
        self.stop = asyncio.Event()

    async def __aenter__(self) -> KafkaRelay:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None,
    ) -> None:
        self.stop.set()
        if self.task is not None:
            await self.task

    @asynccontextmanager
    async def subscribe(self) -> AsyncIterator[asyncio.Queue[_RelayItem]]:
        queue: asyncio.Queue[_RelayItem] = asyncio.Queue(maxsize=64)
        self.subscribers.add(queue)
        if self.task is None:
            self.task = asyncio.create_task(self._run())
        try:
            yield queue
        finally:
            self.subscribers.discard(queue)

    async def _run(self) -> None:
        resources = self.resources
        settings = resources.settings
        topics = [
            settings.kafka_topic_highlights_seeds,
            settings.kafka_topic_clips_cut,
            settings.kafka_topic_clips_ready,
        ]
        while not self.stop.is_set():
            consumer = None
            try:
                consumer = await run_in_threadpool(
                    resources.kafka_consumer_factory,
                    settings,
                    f"api-sse-{uuid4()}",
                    topics,
                    **{"isolation.level": "read_committed", "auto.offset.reset": "latest"},
                )
                while not self.stop.is_set():
                    message = await run_in_threadpool(consumer.poll, 0.25)
                    if message is None:
                        continue
                    if message.error():
                        logger.debug("SSE Kafka poll unavailable; database reconciliation remains active")
                        continue
                    topic_attr = getattr(message, "topic", None)
                    topic_name = topic_attr() if callable(topic_attr) else None
                    try:
                        event = _parse_kafka_event(message.value(), topic_name, resources)
                    except (ValidationError, TypeError, ValueError):
                        logger.warning("Ignoring an invalid SSE Kafka payload")
                        continue
                    if event is None:
                        continue
                    item = _RelayItem(event=event)
                    for queue in list(self.subscribers):
                        if queue.full():
                            while not queue.empty():
                                with suppress(asyncio.QueueEmpty):
                                    queue.get_nowait()
                            queue.put_nowait(_RelayItem(resync_reason="queue_overflow"))
                        else:
                            queue.put_nowait(item)
            except Exception:
                logger.warning("SSE Kafka consumer unavailable; database reconciliation remains active", exc_info=True)
            finally:
                if consumer is not None:
                    try:
                        await run_in_threadpool(consumer.close)
                    except Exception:
                        logger.warning("SSE Kafka consumer could not close", exc_info=True)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=2)
            except TimeoutError:
                pass


def _capture_connect_snapshot(resources: ApiResources) -> str | None:
    if resources.db_engine.dialect.name != "postgresql":
        return None
    with resources.db_engine.begin() as connection:
        connection.execute(text("SET LOCAL statement_timeout = 2000"))
        return str(connection.execute(_CONNECT_SNAPSHOT).scalar_one())


def _build_channels(rows: Iterable[Any]) -> dict[str, _ChannelSnapshot]:
    channels: dict[str, _ChannelSnapshot] = {}
    for row in rows:
        record = dict(row)
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        channel_id = str(record["channel_id"])
        record["channel_id"] = channel_id
        record["enabled"] = bool(record["enabled"])
        if record["active_session_id"] is not None:
            record["active_session_id"] = str(record["active_session_id"])
        channels[channel_id] = _ChannelSnapshot(
            payload=record,
            updated_at=updated_at,
            committed_after_connect=None if committed is None else bool(committed),
        )
    return channels


def _build_sessions(rows: Iterable[Any]) -> dict[str, _SessionSnapshot]:
    sessions: dict[str, _SessionSnapshot] = {}
    for row in rows:
        record = dict(row)
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        session_id = str(record["session_id"])
        record["session_id"] = session_id
        if record["channel_id"] is not None:
            record["channel_id"] = str(record["channel_id"])
        record["highlights_finalized"] = bool(record["highlights_finalized"])
        record["processed_minutes"] = float(record["processed_minutes"] or 0.0)
        sessions[session_id] = _SessionSnapshot(
            payload=record,
            updated_at=updated_at,
            committed_after_connect=None if committed is None else bool(committed),
        )
    return sessions


def _build_seeds(rows: Iterable[Any]) -> tuple[_SeedSnapshot, ...]:
    items: list[_SeedSnapshot] = []
    for row in rows:
        record = dict(row)
        created_at = _timestamp(record.pop("created_at"))
        committed = record.pop("committed_after_connect", None)
        seed_id = str(record["seed_id"])
        session_id = str(record["session_id"])
        record["seed_id"] = seed_id
        record["session_id"] = session_id
        items.append(
            _SeedSnapshot(
                payload=record,
                session_id=session_id,
                seed_id=seed_id,
                created_at=created_at,
                committed_after_connect=None if committed is None else bool(committed),
            ),
        )
    return tuple(items)


def _build_clips(rows: Iterable[Any]) -> tuple[_ClipSnapshot, ...]:
    items: list[_ClipSnapshot] = []
    for row in rows:
        record = dict(row)
        created_at = _timestamp(record.pop("created_at"))
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        product_image_uri = record.pop("product_image_uri", None)
        review_status = str(record.pop("review_status", None) or "UNREVIEWED")
        review_note = record.pop("review_note", None)
        raw_reviewed_at = record.pop("reviewed_at", None)
        reviewed_at = _timestamp(raw_reviewed_at).isoformat() if raw_reviewed_at is not None else None
        clip_id = str(record["clip_id"])
        session_id = str(record["session_id"])
        highlight_id = str(record["highlight_id"])
        cut_status = str(record["cut_status"])
        vlm_status = str(record["vlm_status"])
        record["clip_id"] = clip_id
        record["session_id"] = session_id
        record["highlight_id"] = highlight_id
        record["stream_url"] = None if cut_status == "FAILED" else f"/api/v1/clips/{clip_id}/stream"
        record["download_url"] = None if cut_status == "FAILED" else f"/api/v1/clips/{clip_id}/download"
        record["image_url"] = (
            f"/api/v1/clips/{clip_id}/product-image"
            if vlm_status == "READY" and product_image_uri
            else None
        )
        review_payload = {
            "clip_id": clip_id,
            "session_id": session_id,
            "review_status": review_status,
            "review_note": review_note,
            "reviewed_at": reviewed_at,
        }
        items.append(
            _ClipSnapshot(
                payload=record,
                review_payload=review_payload,
                session_id=session_id,
                clip_id=clip_id,
                cut_status=cut_status,
                vlm_status=vlm_status,
                created_at=created_at,
                updated_at=updated_at,
                committed_after_connect=None if committed is None else bool(committed),
            ),
        )
    return tuple(items)


def _build_uploads(rows: Iterable[Any]) -> dict[str, _UploadSnapshot]:
    uploads: dict[str, _UploadSnapshot] = {}
    for row in rows:
        record = dict(row)
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        upload_id = str(record["upload_id"])
        record["upload_id"] = upload_id
        if record["channel_id"] is not None:
            record["channel_id"] = str(record["channel_id"])
        if record["session_id"] is not None:
            record["session_id"] = str(record["session_id"])
        record["bytes_received"] = int(record["bytes_received"] or 0)
        record["total_bytes"] = int(record["total_bytes"] or 0)
        uploads[upload_id] = _UploadSnapshot(
            payload=record,
            updated_at=updated_at,
            committed_after_connect=None if committed is None else bool(committed),
        )
    return uploads


def _build_exports(rows: Iterable[Any]) -> dict[str, _ExportSnapshot]:
    exports: dict[str, _ExportSnapshot] = {}
    for row in rows:
        record = dict(row)
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        job_id = str(record["job_id"])
        status = str(record["status"])
        raw_expires = record.pop("expires_at", None)
        expires_at = _timestamp(raw_expires).isoformat() if raw_expires is not None else None
        record["job_id"] = job_id
        record["total_clips"] = int(record["total_clips"] or 0)
        record["processed_clips"] = int(record["processed_clips"] or 0)
        record["file_size_bytes"] = (
            int(record["file_size_bytes"]) if record["file_size_bytes"] is not None else None
        )
        record["expires_at"] = expires_at
        record["download_url"] = f"/api/v1/exports/{job_id}/download" if status == "READY" else None
        exports[job_id] = _ExportSnapshot(
            payload=record,
            status=status,
            updated_at=updated_at,
            committed_after_connect=None if committed is None else bool(committed),
        )
    return exports


def _poll_snapshot(
    resources: ApiResources,
    connect_snapshot: str | None = None,
    connected_at: datetime | None = None,
) -> tuple[_FullSnapshot, bool]:
    if resources.db_engine.dialect.name == "postgresql":
        with resources.db_engine.begin() as connection:
            connection.execute(text("SET LOCAL TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
            connection.execute(text("SET LOCAL statement_timeout = 5000"))
            if connect_snapshot is not None:
                params = {"snap": connect_snapshot}
                return _FullSnapshot(
                    channels=_build_channels(connection.execute(_PG_CHANNELS, params).mappings()),
                    sessions=_build_sessions(connection.execute(_PG_SESSIONS, params).mappings()),
                    seeds=_build_seeds(connection.execute(_PG_SEEDS, params).mappings()),
                    clips=_build_clips(connection.execute(_PG_CLIPS, params).mappings()),
                    uploads=_build_uploads(connection.execute(_PG_UPLOADS, params).mappings()),
                    exports=_build_exports(connection.execute(_PG_EXPORTS, params).mappings()),
                ), True
            if connected_at is not None and connection.execute(_PG_COMMIT_TS_ENABLED).scalar_one() == "on":
                params = {"connected_at": connected_at}
                return _FullSnapshot(
                    channels=_build_channels(connection.execute(_PG_COMMIT_TS_CHANNELS, params).mappings()),
                    sessions=_build_sessions(connection.execute(_PG_COMMIT_TS_SESSIONS, params).mappings()),
                    seeds=_build_seeds(connection.execute(_PG_COMMIT_TS_SEEDS, params).mappings()),
                    clips=_build_clips(connection.execute(_PG_COMMIT_TS_CLIPS, params).mappings()),
                    uploads=_build_uploads(connection.execute(_PG_COMMIT_TS_UPLOADS, params).mappings()),
                    exports=_build_exports(connection.execute(_PG_COMMIT_TS_EXPORTS, params).mappings()),
                ), True
            return _FullSnapshot(
                channels=_build_channels(connection.execute(_CHANNELS).mappings()),
                sessions=_build_sessions(connection.execute(_SESSIONS).mappings()),
                seeds=_build_seeds(connection.execute(_SEEDS).mappings()),
                clips=_build_clips(connection.execute(_CLIPS).mappings()),
                uploads=_build_uploads(connection.execute(_UPLOADS).mappings()),
                exports=_build_exports(connection.execute(_EXPORTS).mappings()),
            ), False
    with resources.db_engine.connect() as connection:
        return _FullSnapshot(
            channels=_build_channels(connection.execute(_CHANNELS).mappings()),
            sessions=_build_sessions(connection.execute(_SESSIONS).mappings()),
            seeds=_build_seeds(connection.execute(_SEEDS).mappings()),
            clips=_build_clips(connection.execute(_CLIPS).mappings()),
            uploads=_build_uploads(connection.execute(_UPLOADS).mappings()),
            exports=_build_exports(connection.execute(_EXPORTS).mappings()),
        ), False


def _frame(event: str, payload: dict[str, Any], *, event_id: str | None = None) -> str:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    prefix = f"id: {event_id}\n" if event_id is not None else ""
    return f"{prefix}event: {event}\ndata: {body}\n\n"


def _is_new(committed: bool | None, stamp: datetime, *, connected_at: datetime) -> bool:
    return committed if committed is not None else stamp >= connected_at


def _reconcile_snapshot(
    current: _FullSnapshot,
    previous_channels: dict[str, dict[str, Any]],
    previous_sessions: dict[str, dict[str, Any]],
    acknowledged: dict[str, str],
    seen_seeds: dict[str, set[str]],
    seen_cut_clips: dict[str, set[str]],
    seen_enriched_clips: dict[str, set[str]],
    *,
    initialized: bool,
    connected_at: datetime,
    previous_uploads: dict[str, dict[str, Any]] | None = None,
    previous_exports: dict[str, dict[str, Any]] | None = None,
    previous_reviews: dict[str, dict[str, Any]] | None = None,
) -> list[str]:
    frames: list[str] = []
    prev_uploads = previous_uploads or {}
    prev_exports = previous_exports or {}
    prev_reviews = previous_reviews or {}

    for channel_id, entry in current.channels.items():
        if not initialized:
            if _is_new(entry.committed_after_connect, entry.updated_at, connected_at=connected_at):
                frames.append(_frame("channel.status", entry.payload))
        elif entry.payload != previous_channels.get(channel_id):
            frames.append(_frame("channel.status", entry.payload))

    for seed in current.seeds:
        seen = seen_seeds.setdefault(seed.session_id, set())
        if seed.seed_id in seen:
            continue
        seen.add(seed.seed_id)
        if not initialized and not _is_new(seed.committed_after_connect, seed.created_at, connected_at=connected_at):
            continue
        frames.append(_frame("session.seed_detected", seed.payload))

    for clip in current.clips:
        cut_seen = seen_cut_clips.setdefault(clip.session_id, set())
        enriched_seen = seen_enriched_clips.setdefault(clip.session_id, set())
        if not initialized:
            if clip.clip_id not in cut_seen:
                cut_seen.add(clip.clip_id)
                if _is_new(clip.committed_after_connect, clip.created_at, connected_at=connected_at):
                    frames.append(_frame("session.clip_cut", clip.payload))
            if clip.vlm_status in {"READY", "FAILED"} and clip.clip_id not in enriched_seen:
                enriched_seen.add(clip.clip_id)
                if _is_new(clip.committed_after_connect, clip.updated_at, connected_at=connected_at):
                    frames.append(_frame("session.clip_enriched", clip.payload))
            if clip.review_payload["review_status"] != "UNREVIEWED" and _is_new(
                clip.committed_after_connect, clip.updated_at, connected_at=connected_at
            ):
                frames.append(_frame("clip.reviewed", clip.review_payload))
        else:
            if clip.clip_id not in cut_seen:
                cut_seen.add(clip.clip_id)
                frames.append(_frame("session.clip_cut", clip.payload))
            if clip.vlm_status in {"READY", "FAILED"} and clip.clip_id not in enriched_seen:
                enriched_seen.add(clip.clip_id)
                frames.append(_frame("session.clip_enriched", clip.payload))
            if clip.clip_id in prev_reviews and clip.review_payload != prev_reviews[clip.clip_id]:
                frames.append(_frame("clip.reviewed", clip.review_payload))
            elif clip.clip_id not in prev_reviews and clip.review_payload["review_status"] != "UNREVIEWED":
                frames.append(_frame("clip.reviewed", clip.review_payload))

    for upload_id, entry in current.uploads.items():
        if not initialized:
            is_new = (
                entry.committed_after_connect
                if entry.committed_after_connect is not None
                else entry.updated_at > connected_at
            )
            if is_new:
                frames.append(_frame("upload.progress", entry.payload))
        elif entry.payload != prev_uploads.get(upload_id):
            frames.append(_frame("upload.progress", entry.payload))

    for job_id, entry in current.exports.items():
        event_name = "export.ready" if entry.status in {"READY", "FAILED"} else "export.progress"
        if not initialized:
            is_new = (
                entry.committed_after_connect
                if entry.committed_after_connect is not None
                else entry.updated_at > connected_at
            )
            if is_new:
                frames.append(_frame(event_name, entry.payload))
        elif entry.payload != prev_exports.get(job_id):
            frames.append(_frame(event_name, entry.payload))

    for session_id, entry in current.sessions.items():
        state = entry.payload
        status = state["status"]
        terminal = status in {"READY", "PARTIAL", "FAILED"}
        if not initialized:
            should_emit = _is_new(entry.committed_after_connect, entry.updated_at, connected_at=connected_at)
            if terminal:
                already_acked = acknowledged.get(session_id) == status
                acknowledged[session_id] = status
                if should_emit and not already_acked:
                    frames.append(_frame("session.failed" if status == "FAILED" else "session.completed", state))
            elif should_emit:
                frames.append(_frame("session.progress", state))
        else:
            if not terminal and state != previous_sessions.get(session_id):
                frames.append(_frame("session.progress", state))
            if terminal and acknowledged.get(session_id) != status:
                acknowledged[session_id] = status
                frames.append(_frame("session.failed" if status == "FAILED" else "session.completed", state))

    for removed_id in previous_sessions.keys() - current.sessions.keys():
        acknowledged.pop(removed_id, None)
        seen_seeds.pop(removed_id, None)
        seen_cut_clips.pop(removed_id, None)
        seen_enriched_clips.pop(removed_id, None)

    return frames


def _kafka_item_to_frames(
    item: _RelayItem,
    acknowledged: dict[str, str],
    seen_seeds: dict[str, set[str]],
    seen_cut_clips: dict[str, set[str]],
    seen_enriched_clips: dict[str, set[str]],
) -> list[str]:
    if item.resync_reason is not None:
        return [_frame("session.resync", {"reason": item.resync_reason})]
    event = item.event
    if event is None:
        return []
    session_id = event.session_id
    if isinstance(event, HighlightSeedEvent):
        seen = seen_seeds.setdefault(session_id, set())
        if event.seed_id in seen:
            return []
        seen.add(event.seed_id)
        return [_frame("session.seed_detected", event.model_dump(mode="json"))]
    if isinstance(event, ClipCutEvent):
        seen = seen_cut_clips.setdefault(session_id, set())
        if event.clip_id in seen:
            return []
        seen.add(event.clip_id)
        payload = {
            **event.model_dump(mode="json", include={
                "session_id", "clip_id", "highlight_id", "batch_seq", "start_sec", "end_sec", "seed_sec",
            }),
            "cut_status": "READY",
            "vlm_status": "PENDING",
            "stream_url": f"/api/v1/clips/{event.clip_id}/stream",
            "download_url": f"/api/v1/clips/{event.clip_id}/download",
        }
        return [_frame("session.clip_cut", payload)]
    if isinstance(event, ClipsReadyEvent):
        frames: list[str] = []
        if event.clip_count > 0 and event.clip_id is not None:
            enriched = seen_enriched_clips.setdefault(session_id, set())
            if event.clip_id not in enriched:
                enriched.add(event.clip_id)
                payload = {
                    **event.model_dump(mode="json", include={
                        "session_id", "clip_id", "highlight_id", "batch_seq", "status",
                        "vlm_status", "product_name", "price_text", "clip_count",
                    }),
                    "image_url": (
                        f"/api/v1/clips/{event.clip_id}/product-image"
                        if event.vlm_status == "READY"
                        else None
                    ),
                }
                frames.append(_frame("session.clip_enriched", payload))
        if event.is_final_batch and session_id not in acknowledged:
            acknowledged[session_id] = event.status
            frames.append(
                _frame(
                    "session.completed",
                    {
                        "session_id": session_id,
                        "status": event.status,
                        "batch_seq": event.batch_seq,
                        "clip_count": event.clip_count,
                    },
                ),
            )
        return frames
    return []


async def stream_sessions(
    resources: ApiResources,
    relay: KafkaRelay,
    *,
    last_event_id: str | None = None,
) -> AsyncIterator[str]:
    """Push 2-phase clip, seed, channel, and session updates over SSE."""
    connected_at = datetime.now(UTC)
    if resources.db_engine.dialect.name == "sqlite":
        connected_at = connected_at.replace(microsecond=0)

    previous_channels: dict[str, dict[str, Any]] = {}
    previous_sessions: dict[str, dict[str, Any]] = {}
    previous_uploads: dict[str, dict[str, Any]] = {}
    previous_exports: dict[str, dict[str, Any]] = {}
    previous_reviews: dict[str, dict[str, Any]] = {}
    acknowledged: dict[str, str] = {}
    seen_seeds: dict[str, set[str]] = {}
    seen_cut_clips: dict[str, set[str]] = {}
    seen_enriched_clips: dict[str, set[str]] = {}
    event_seq = 0

    def with_id(raw_frame: str) -> str:
        nonlocal event_seq
        event_seq += 1
        return f"id: {event_seq}\n{raw_frame}" if not raw_frame.startswith("id: ") else raw_frame

    loop = asyncio.get_running_loop()
    next_poll = loop.time()
    next_ping = next_poll + 15
    initialized = False
    initial_poll_failed = False
    connect_snapshot: str | None = None
    poll_task: asyncio.Task[tuple[_FullSnapshot, bool]] | None = None
    queue_task: asyncio.Task[_RelayItem] | None = None

    async def poll_once() -> tuple[_FullSnapshot, bool]:
        return await to_thread.run_sync(
            _poll_snapshot, resources, connect_snapshot, connected_at, abandon_on_cancel=True,
        )

    async with relay.subscribe() as queue:
        if resources.db_engine.dialect.name == "postgresql":
            try:
                connect_snapshot = await asyncio.wait_for(
                    to_thread.run_sync(_capture_connect_snapshot, resources, abandon_on_cancel=True),
                    timeout=1.0,
                )
            except (TimeoutError, SQLAlchemyError):
                connect_snapshot = None
                logger.debug("SSE connect snapshot unavailable", exc_info=True)
        snapshot_unavailable = resources.db_engine.dialect.name == "postgresql" and connect_snapshot is None
        yield ": connected\n\n"
        if last_event_id and last_event_id.strip():
            yield with_id(_frame("session.resync", {"reason": "last_event_id", "last_event_id": last_event_id.strip()}))
        try:
            while True:
                now = loop.time()
                if poll_task is None and now >= next_poll:
                    poll_task = asyncio.create_task(poll_once())
                if queue_task is None:
                    queue_task = asyncio.create_task(queue.get())
                if now >= next_ping:
                    yield ": heartbeat\n\n"
                    next_ping = now + 15
                    continue
                wait_until = next_ping if poll_task is not None else min(next_poll, next_ping)
                timeout = max(0.0, wait_until - loop.time())
                pending: set[asyncio.Task[Any]] = {queue_task}
                if poll_task is not None:
                    pending.add(poll_task)
                done, _ = await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    continue
                if poll_task is not None and poll_task in done:
                    finished_poll = poll_task
                    poll_task = None
                    next_poll = loop.time() + max(resources.sse_poll_interval_sec, 0.01)
                    try:
                        current, visibility_exact = finished_poll.result()
                    except SQLAlchemyError:
                        if not initialized:
                            initial_poll_failed = True
                        logger.debug("SSE database poll unavailable", exc_info=True)
                    else:
                        for raw_frame in _reconcile_snapshot(
                            current,
                            previous_channels,
                            previous_sessions,
                            acknowledged,
                            seen_seeds,
                            seen_cut_clips,
                            seen_enriched_clips,
                            initialized=initialized,
                            connected_at=connected_at,
                            previous_uploads=previous_uploads,
                            previous_exports=previous_exports,
                            previous_reviews=previous_reviews,
                        ):
                            yield with_id(raw_frame)
                        if not initialized and not visibility_exact and (snapshot_unavailable or initial_poll_failed):
                            yield with_id(_frame("session.resync", {"reason": "snapshot_unavailable"}))
                        previous_channels = {cid: entry.payload for cid, entry in current.channels.items()}
                        previous_sessions = {sid: entry.payload for sid, entry in current.sessions.items()}
                        previous_uploads = {uid: entry.payload for uid, entry in current.uploads.items()}
                        previous_exports = {jid: entry.payload for jid, entry in current.exports.items()}
                        previous_reviews = {clip.clip_id: clip.review_payload for clip in current.clips}
                        initialized = True
                if queue_task is not None and queue_task in done:
                    item = queue_task.result()
                    queue_task = None
                    for raw_frame in _kafka_item_to_frames(
                        item, acknowledged, seen_seeds, seen_cut_clips, seen_enriched_clips,
                    ):
                        yield with_id(raw_frame)
        finally:
            for task in (poll_task, queue_task):
                if task is not None and not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await task
