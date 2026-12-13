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

@dataclass(frozen=True)
class _Snapshot:
    """One job's subscriber-facing state plus commit visibility metadata."""

    payload: dict[str, Any]
    updated_at: datetime
    committed_after_connect: bool | None = None
    clip_committed_after_connect: bool | None = None
    latest_clip_at: datetime | None = None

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

    async def __aenter__(self) -> "KafkaRelay":
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None,
    ) -> None:
        self.stop.set()
        if self.task is not None:
            await self.task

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


def _rows_to_snapshot(rows: Iterable[Any]) -> dict[str, _Snapshot]:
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
        )
    return snapshot


def _snapshot(resources: ApiResources, connect_snapshot: str | None = None) -> dict[str, _Snapshot]:
    if resources.db_engine.dialect.name == "postgresql":
        with resources.db_engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout = 5000"))
            if connect_snapshot is not None:
                return _rows_to_snapshot(connection.execute(_PG_SNAPSHOT, {"snap": connect_snapshot}).mappings())
            return _rows_to_snapshot(connection.execute(_SNAPSHOT).mappings())
    with resources.db_engine.connect() as connection:
        return _rows_to_snapshot(connection.execute(_SNAPSHOT).mappings())

def _frame(event: str, payload: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"

def _reconcile_snapshot(
    current: dict[str, _Snapshot],
    previous: dict[str, dict[str, Any]],
    clip_counts: dict[str, int],
    acknowledged: dict[str, str],
    *,
    initialized: bool,
    missing_baseline: bool,
    connected_at: datetime,
) -> list[str]:
    frames: list[str] = []
    for job_id, entry in current.items():
        state = entry.payload
        old = previous.get(job_id)
        status, count = state["status"], state["clip_count"]
        prior_count = clip_counts.get(job_id, 0)
        terminal = status in {"READY", "FAILED"}
        if not initialized:
            if entry.committed_after_connect is not None:
                should_emit = entry.committed_after_connect
            elif missing_baseline:
                should_emit = terminal or entry.updated_at >= connected_at
            else:
                should_emit = terminal and entry.updated_at >= connected_at

            if entry.clip_committed_after_connect is not None:
                clip_should_emit = entry.clip_committed_after_connect
            elif missing_baseline:
                clip_should_emit = True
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
                if clip_should_emit and count > prior_count:
                    frames.append(_frame("job.clips_updated", {**state, "batch_seq": None, "new_clip_ids": []}))
        else:
            if not terminal and state != old:
                frames.append(_frame("job.progress", state))
            if count > prior_count and status != "READY":
                frames.append(_frame("job.clips_updated", {**state, "batch_seq": None, "new_clip_ids": []}))
            if terminal and acknowledged.get(job_id) != status:
                acknowledged[job_id] = status
                frames.append(_frame("job.completed" if status == "READY" else "job.failed", state))
        clip_counts[job_id] = max(prior_count, count)
    for removed_id in previous.keys() - current.keys():
        clip_counts.pop(removed_id, None)
        acknowledged.pop(removed_id, None)
    return frames


async def stream_jobs(resources: ApiResources, relay: KafkaRelay) -> AsyncIterator[str]:
    """Send live deltas without blocking connection setup, heartbeats, or Kafka delivery on DB reads."""
    connected_at = datetime.now(UTC) - timedelta(seconds=2)
    previous: dict[str, dict[str, Any]] = {}
    clip_counts: dict[str, int] = {}
    acknowledged: dict[str, str] = {}
    loop = asyncio.get_running_loop()
    next_poll = loop.time()
    next_ping = next_poll + 15
    initialized = False
    initial_poll_failed = False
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
        missing_pg_baseline = resources.db_engine.dialect.name == "postgresql" and connect_snapshot is None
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
                        if not initialized:
                            initial_poll_failed = True
                        logger.debug("SSE database poll unavailable", exc_info=True)
                    else:
                        for frame in _reconcile_snapshot(
                            current, previous, clip_counts, acknowledged,
                            initialized=initialized,
                            missing_baseline=initial_poll_failed or missing_pg_baseline,
                            connected_at=connected_at,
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
                    prior_count = clip_counts.get(job_id, 0)
                    clip_counts[job_id] = max(prior_count, event.clip_count)
                    if event.is_final_batch:
                        acknowledged[job_id] = "READY"
                        yield _frame("job.completed", payload)
                    elif event.clip_count > prior_count:
                        yield _frame("job.clips_updated", payload)
        finally:
            for task in (poll_task, queue_task):
                if task is not None and not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError, Exception):
                        await task
