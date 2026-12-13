"""Fan out committed cutter events and reconcile job state through PostgreSQL."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Any
from uuid import uuid4

from anyio import to_thread
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from starlette.concurrency import run_in_threadpool

from serving.api.deps import ApiResources
from serving.common.events import ClipsReadyEvent

logger = logging.getLogger(__name__)
_CONNECT_SNAPSHOT = text("SELECT pg_current_snapshot()::text")
_SNAPSHOT_COLUMNS = """
    SELECT jobs.id AS job_id, jobs.status, jobs.total_chunks, jobs.processed_chunks,
           jobs.error_message, jobs.highlights_finalized, jobs.updated_at,
           (SELECT COUNT(*) FROM clips WHERE clips.job_id = jobs.id) AS clip_count,
           (SELECT MAX(clips.created_at) FROM clips WHERE clips.job_id = jobs.id) AS latest_clip_at
"""
_SNAPSHOT = text(_SNAPSHOT_COLUMNS + "FROM jobs")
_PG_SNAPSHOT = text(
    _SNAPSHOT_COLUMNS
    + ", NOT pg_visible_in_snapshot(jobs.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect, "
    + "COALESCE((SELECT BOOL_OR(NOT pg_visible_in_snapshot(clips.xmin::text::xid8, CAST(:snap AS pg_snapshot))) "
    + "FROM clips WHERE clips.job_id = jobs.id), FALSE) AS clip_committed_after_connect "
    + "FROM jobs",
)
_CLIPS_COLUMNS = """
    SELECT clips.id AS clip_id, clips.job_id, clips.created_at, highlights.batch_seq
"""
_CLIPS = text(
    _CLIPS_COLUMNS
    + "FROM clips JOIN highlights ON highlights.id = clips.highlight_id "
    + "ORDER BY highlights.batch_seq ASC, clips.created_at ASC, clips.id ASC",
)
_PG_CLIPS = text(
    _CLIPS_COLUMNS
    + ", NOT pg_visible_in_snapshot(clips.xmin::text::xid8, CAST(:snap AS pg_snapshot)) AS committed_after_connect "
    + "FROM clips JOIN highlights ON highlights.id = clips.highlight_id "
    + "ORDER BY highlights.batch_seq ASC, clips.created_at ASC, clips.id ASC",
)

@dataclass(frozen=True)
class _ClipInfo:
    """Persisted clip metadata used to populate DB-fallback clip notifications."""

    clip_id: str
    batch_seq: int
    created_at: datetime
    committed_after_connect: bool | None = None

@dataclass(frozen=True)
class _Snapshot:
    """One job's subscriber-facing state plus commit visibility metadata."""

    payload: dict[str, Any]
    updated_at: datetime
    committed_after_connect: bool | None = None
    clip_committed_after_connect: bool | None = None
    latest_clip_at: datetime | None = None
    clips: tuple[_ClipInfo, ...] = ()

@dataclass(frozen=True)
class _Baseline:
    """Latest successful DB snapshot state shared across SSE subscribers."""

    previous: dict[str, dict[str, Any]]
    clip_counts: dict[str, int]
    acknowledged: dict[str, str]
    seen_clip_ids: dict[str, set[str]]

def _timestamp(value: Any) -> datetime:
    """Normalize a dialect-specific timestamp value to an aware UTC datetime."""
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed

class KafkaRelay:
    """Run one consumer per API process, regardless of how many browsers are open."""

    def __init__(self, resources: ApiResources) -> None:
        self.resources = resources
        self.subscribers: set[asyncio.Queue[ClipsReadyEvent]] = set()
        self.task: asyncio.Task[None] | None = None
        self.stop = asyncio.Event()
        self.last_baseline: _Baseline | None = None
        self._warm_task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> "KafkaRelay":
        self._warm_task = asyncio.create_task(self._warm_baseline())
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None,
    ) -> None:
        self.stop.set()
        if self._warm_task is not None:
            if not self._warm_task.done():
                self._warm_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._warm_task
        if self.task is not None:
            await self.task

    async def _warm_baseline(self) -> None:
        """Warm the shared baseline without failing or blocking startup."""
        await asyncio.sleep(0.05)
        if self.last_baseline is not None:
            return
        try:
            snapshot = await asyncio.wait_for(
                to_thread.run_sync(_snapshot, self.resources, None, abandon_on_cancel=True),
                timeout=1.0,
            )
        except (TimeoutError, SQLAlchemyError):
            logger.debug("SSE startup baseline warm unavailable", exc_info=True)
        else:
            if self.last_baseline is None:
                self.update_baseline(snapshot)

    def update_baseline(self, snapshot: dict[str, _Snapshot]) -> None:
        """Record the latest successful snapshot so reconnects during capture failures avoid replaying history."""
        self.last_baseline = _Baseline(
            previous={job_id: dict(entry.payload) for job_id, entry in snapshot.items()},
            clip_counts={
                job_id: max(entry.payload["clip_count"], len(entry.clips))
                for job_id, entry in snapshot.items()
            },
            acknowledged={
                job_id: entry.payload["status"]
                for job_id, entry in snapshot.items()
                if entry.payload["status"] in {"READY", "FAILED"}
            },
            seen_clip_ids={
                job_id: {clip.clip_id for clip in entry.clips}
                for job_id, entry in snapshot.items()
            },
        )

    def copy_baseline(
        self,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, int], dict[str, str], dict[str, set[str]]] | None:
        """Return an isolated copy of the latest baseline for a new SSE stream."""
        if self.last_baseline is None:
            return None
        return (
            {job_id: dict(payload) for job_id, payload in self.last_baseline.previous.items()},
            dict(self.last_baseline.clip_counts),
            dict(self.last_baseline.acknowledged),
            {job_id: set(clip_ids) for job_id, clip_ids in self.last_baseline.seen_clip_ids.items()},
        )

    @asynccontextmanager
    async def subscribe(self) -> AsyncIterator[asyncio.Queue[ClipsReadyEvent]]:
        queue: asyncio.Queue[ClipsReadyEvent] = asyncio.Queue(maxsize=64)
        self.subscribers.add(queue)
        if self.task is None:
            self.task = asyncio.create_task(self._run())
        try:
            yield queue
        finally:
            self.subscribers.remove(queue)

    async def _run(self) -> None:
        resources = self.resources
        while not self.stop.is_set():
            consumer = None
            try:
                consumer = await run_in_threadpool(
                    resources.kafka_consumer_factory, resources.settings, f"api-sse-{uuid4()}",
                    [resources.settings.kafka_topic_clips_ready],
                    **{"isolation.level": "read_committed", "auto.offset.reset": "latest"},
                )
                while not self.stop.is_set():
                    message = await run_in_threadpool(consumer.poll, 0.25)
                    if message is None:
                        continue
                    if message.error():
                        logger.debug("SSE Kafka poll unavailable; database reconciliation remains active")
                        continue
                    try:
                        event = ClipsReadyEvent.model_validate_json(message.value())
                    except (ValidationError, TypeError):
                        logger.warning("Ignoring an invalid clips-ready event")
                        continue
                    for queue in self.subscribers:
                        if queue.full():
                            queue.get_nowait()
                        queue.put_nowait(event)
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
    """Capture an MVCC snapshot at subscribe time without touching the jobs table."""
    if resources.db_engine.dialect.name != "postgresql":
        return None
    with resources.db_engine.begin() as connection:
        connection.execute(text("SET LOCAL statement_timeout = 2000"))
        return str(connection.execute(_CONNECT_SNAPSHOT).scalar_one())


def _rows_to_clips(rows: Iterable[Any]) -> dict[str, tuple[_ClipInfo, ...]]:
    grouped: dict[str, list[_ClipInfo]] = {}
    for row in rows:
        job_id = str(row["job_id"])
        committed = row["committed_after_connect"] if "committed_after_connect" in row else None
        grouped.setdefault(job_id, []).append(
            _ClipInfo(
                clip_id=str(row["clip_id"]),
                batch_seq=int(row["batch_seq"]),
                created_at=_timestamp(row["created_at"]),
                committed_after_connect=None if committed is None else bool(committed),
            ),
        )
    return {job_id: tuple(items) for job_id, items in grouped.items()}


def _rows_to_snapshot(rows: Iterable[Any], clip_rows: Iterable[Any] = ()) -> dict[str, _Snapshot]:
    clips_by_job = _rows_to_clips(clip_rows)
    snapshot: dict[str, _Snapshot] = {}
    for row in rows:
        record = dict(row)
        updated_at = _timestamp(record.pop("updated_at"))
        committed = record.pop("committed_after_connect", None)
        clip_committed = record.pop("clip_committed_after_connect", None)
        latest_clip_raw = record.pop("latest_clip_at", None)
        job_id = str(record["job_id"])
        record["job_id"] = job_id
        record["highlights_finalized"] = bool(record["highlights_finalized"])
        snapshot[job_id] = _Snapshot(
            payload=record,
            updated_at=updated_at,
            committed_after_connect=None if committed is None else bool(committed),
            clip_committed_after_connect=None if clip_committed is None else bool(clip_committed),
            latest_clip_at=None if latest_clip_raw is None else _timestamp(latest_clip_raw),
            clips=clips_by_job.get(job_id, ()),
        )
    return snapshot


def _snapshot(resources: ApiResources, connect_snapshot: str | None = None) -> dict[str, _Snapshot]:
    if resources.db_engine.dialect.name == "postgresql":
        with resources.db_engine.begin() as connection:
            connection.execute(text("SET LOCAL TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
            connection.execute(text("SET LOCAL statement_timeout = 5000"))
            if connect_snapshot is not None:
                return _rows_to_snapshot(
                    connection.execute(_PG_SNAPSHOT, {"snap": connect_snapshot}).mappings(),
                    connection.execute(_PG_CLIPS, {"snap": connect_snapshot}).mappings(),
                )
            return _rows_to_snapshot(
                connection.execute(_SNAPSHOT).mappings(),
                connection.execute(_CLIPS).mappings(),
            )
    with resources.db_engine.connect() as connection:
        return _rows_to_snapshot(
            connection.execute(_SNAPSHOT).mappings(),
            connection.execute(_CLIPS).mappings(),
        )

def _frame(event: str, payload: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"

def _clips_updated_frames(state: dict[str, Any], new_clips: list[_ClipInfo]) -> list[str]:
    if not new_clips:
        return [_frame("job.clips_updated", {**state, "batch_seq": None, "new_clip_ids": []})]
    grouped: dict[int, list[str]] = {}
    for clip in sorted(new_clips, key=lambda item: item.batch_seq):
        grouped.setdefault(clip.batch_seq, []).append(clip.clip_id)
    return [
        _frame("job.clips_updated", {**state, "batch_seq": batch_seq, "new_clip_ids": clip_ids})
        for batch_seq, clip_ids in grouped.items()
    ]


def _clip_is_new(clip: _ClipInfo, *, connected_at: datetime) -> bool:
    if clip.committed_after_connect is not None:
        return clip.committed_after_connect
    return clip.created_at >= connected_at


def _reconcile_snapshot(
    current: dict[str, _Snapshot],
    previous: dict[str, dict[str, Any]],
    clip_counts: dict[str, int],
    acknowledged: dict[str, str],
    *,
    initialized: bool,
    connected_at: datetime,
    seen_clip_ids: dict[str, set[str]] | None = None,
) -> list[str]:
    frames: list[str] = []
    seen_map = seen_clip_ids if seen_clip_ids is not None else {}
    for job_id, entry in current.items():
        state = entry.payload
        old = previous.get(job_id)
        status, count = state["status"], state["clip_count"]
        prior_count = clip_counts.get(job_id, 0)
        seen = seen_map.setdefault(job_id, set())
        terminal = status in {"READY", "FAILED"}
        if not initialized:
            should_emit = (
                entry.committed_after_connect
                if entry.committed_after_connect is not None
                else entry.updated_at >= connected_at
            )

            if entry.clips:
                new_clips = [
                    clip for clip in entry.clips
                    if clip.clip_id not in seen and _clip_is_new(clip, connected_at=connected_at)
                ]
                seen.update(clip.clip_id for clip in entry.clips)
                clip_should_emit = bool(new_clips)
            else:
                new_clips = []
                if entry.clip_committed_after_connect is not None:
                    clip_should_emit = entry.clip_committed_after_connect
                else:
                    clip_should_emit = entry.latest_clip_at is not None and entry.latest_clip_at >= connected_at

            if terminal:
                already_acked = acknowledged.get(job_id) == status
                acknowledged[job_id] = status
                if should_emit and not already_acked:
                    frames.append(_frame("job.completed" if status == "READY" else "job.failed", state))
            else:
                if should_emit:
                    frames.append(_frame("job.progress", state))
                if clip_should_emit and (new_clips or count > prior_count):
                    frames.extend(_clips_updated_frames(state, new_clips))
        else:
            new_clips = [clip for clip in entry.clips if clip.clip_id not in seen]
            seen.update(clip.clip_id for clip in new_clips)
            if not terminal and state != old:
                frames.append(_frame("job.progress", state))
            if status != "READY" and (new_clips or (not entry.clips and count > prior_count)):
                frames.extend(_clips_updated_frames(state, new_clips))
            if terminal and acknowledged.get(job_id) != status:
                acknowledged[job_id] = status
                frames.append(_frame("job.completed" if status == "READY" else "job.failed", state))
        clip_counts[job_id] = max(prior_count, count, len(seen))
    for removed_id in previous.keys() - current.keys():
        clip_counts.pop(removed_id, None)
        acknowledged.pop(removed_id, None)
        seen_map.pop(removed_id, None)
    return frames


async def stream_jobs(resources: ApiResources, relay: KafkaRelay) -> AsyncIterator[str]:
    """Send live deltas without blocking connection setup, heartbeats, or Kafka delivery on DB reads."""
    connected_at = datetime.now(UTC) - timedelta(seconds=2)
    previous: dict[str, dict[str, Any]] = {}
    clip_counts: dict[str, int] = {}
    acknowledged: dict[str, str] = {}
    seen_clip_ids: dict[str, set[str]] = {}
    loop = asyncio.get_running_loop()
    next_poll = loop.time()
    next_ping = next_poll + 15
    initialized = False
    connect_snapshot: str | None = None
    poll_task: asyncio.Task[dict[str, _Snapshot]] | None = None
    queue_task: asyncio.Task[ClipsReadyEvent] | None = None

    async def poll_once() -> dict[str, _Snapshot]:
        return await to_thread.run_sync(_snapshot, resources, connect_snapshot, abandon_on_cancel=True)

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
        if connect_snapshot is None and (baseline := relay.copy_baseline()) is not None:
            previous, clip_counts, acknowledged, seen_clip_ids = baseline
            initialized = True
        yield ": connected\n\n"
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
                        current = finished_poll.result()
                    except SQLAlchemyError:
                        logger.debug("SSE database poll unavailable", exc_info=True)
                    else:
                        relay.update_baseline(current)
                        for frame in _reconcile_snapshot(
                            current, previous, clip_counts, acknowledged,
                            initialized=initialized,
                            connected_at=connected_at,
                            seen_clip_ids=seen_clip_ids,
                        ):
                            yield frame
                        previous = {job_id: entry.payload for job_id, entry in current.items()}
                        initialized = True
                if queue_task is not None and queue_task in done:
                    event = queue_task.result()
                    queue_task = None
                    job_id = event.job_id
                    if job_id in acknowledged:
                        continue
                    payload = event.model_dump(
                        mode="json", include={"job_id", "status", "batch_seq", "new_clip_ids", "clip_count"},
                    )
                    seen = seen_clip_ids.setdefault(job_id, set())
                    unseen_ids = [clip_id for clip_id in event.new_clip_ids if clip_id not in seen]
                    seen.update(unseen_ids)
                    prior_count = clip_counts.get(job_id, 0)
                    clip_counts[job_id] = max(prior_count, event.clip_count, len(seen))
                    if event.is_final_batch:
                        acknowledged[job_id] = "READY"
                        yield _frame("job.completed", payload)
                    elif unseen_ids or event.clip_count > prior_count:
                        if event.new_clip_ids:
                            payload["new_clip_ids"] = unseen_ids
                        yield _frame("job.clips_updated", payload)
        finally:
            for task in (poll_task, queue_task):
                if task is not None and not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await task
