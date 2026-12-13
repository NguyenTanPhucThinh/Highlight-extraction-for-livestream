"""Fan out committed cutter events and reconcile job state through PostgreSQL."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Any
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from starlette.concurrency import run_in_threadpool

from serving.api.deps import ApiResources
from serving.common.events import ClipsReadyEvent

logger = logging.getLogger(__name__)
_SNAPSHOT = text("""
    SELECT id AS job_id, status, total_chunks, processed_chunks, error_message, highlights_finalized,
           updated_at,
           (SELECT COUNT(*) FROM clips WHERE clips.job_id = jobs.id) AS clip_count
    FROM jobs
""")

@dataclass(frozen=True)
class _Snapshot:
    """One job's subscriber-facing state plus the timestamp of its last change."""

    payload: dict[str, Any]
    updated_at: datetime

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

def _snapshot(resources: ApiResources) -> dict[str, _Snapshot]:
    with resources.db_engine.connect() as connection:
        snapshot: dict[str, _Snapshot] = {}
        for row in connection.execute(_SNAPSHOT).mappings():
            record = dict(row)
            updated_at = _timestamp(record.pop("updated_at"))
            job_id = str(record["job_id"])
            record["job_id"] = job_id
            record["highlights_finalized"] = bool(record["highlights_finalized"])
            snapshot[job_id] = _Snapshot(payload=record, updated_at=updated_at)
        return snapshot

def _frame(event: str, payload: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"

async def stream_jobs(resources: ApiResources, relay: KafkaRelay) -> AsyncIterator[str]:
    """Send live deltas, using persisted counts and statuses to deduplicate the two sources."""
    connected_at = datetime.now(UTC) - timedelta(seconds=2)
    previous: dict[str, dict[str, Any]] = {}
    clip_counts: dict[str, int] = {}
    acknowledged: dict[str, str] = {}
    initial_frames: list[str] = []
    loop = asyncio.get_running_loop()
    next_poll = loop.time()
    next_ping = next_poll + 15
    initialized = False
    async with relay.subscribe() as queue:
        try:
            baseline = await run_in_threadpool(_snapshot, resources)
        except SQLAlchemyError:
            logger.debug("SSE initial database snapshot unavailable", exc_info=True)
        else:
            previous = {job_id: entry.payload for job_id, entry in baseline.items()}
            clip_counts = {job_id: entry.payload["clip_count"] for job_id, entry in baseline.items()}
            for job_id, entry in baseline.items():
                status = entry.payload["status"]
                if status in {"READY", "FAILED"}:
                    acknowledged[job_id] = status
                    if entry.updated_at >= connected_at:
                        event_name = "job.completed" if status == "READY" else "job.failed"
                        initial_frames.append(_frame(event_name, entry.payload))
            initialized = True
        yield ": connected\n\n"
        for frame in initial_frames:
            yield frame
        while True:
            now = loop.time()
            if now >= next_poll:
                next_poll = now + max(resources.sse_poll_interval_sec, 0.01)
                try:
                    current = await run_in_threadpool(_snapshot, resources)
                except SQLAlchemyError:
                    logger.debug("SSE database poll unavailable", exc_info=True)
                else:
                    for job_id, entry in current.items():
                        state = entry.payload
                        old = previous.get(job_id)
                        status, count = state["status"], state["clip_count"]
                        prior_count = clip_counts.get(job_id, 0)
                        terminal = status in {"READY", "FAILED"}
                        if not initialized:
                            if entry.updated_at >= connected_at:
                                if terminal:
                                    acknowledged[job_id] = status
                                    yield _frame("job.completed" if status == "READY" else "job.failed", state)
                                else:
                                    yield _frame("job.progress", state)
                                    if count > prior_count:
                                        payload = {**state, "batch_seq": None, "new_clip_ids": []}
                                        yield _frame("job.clips_updated", payload)
                            elif terminal:
                                acknowledged[job_id] = status
                        else:
                            if not terminal and state != old:
                                yield _frame("job.progress", state)
                            if count > prior_count and status != "READY":
                                yield _frame("job.clips_updated", {**state, "batch_seq": None, "new_clip_ids": []})
                            if terminal and acknowledged.get(job_id) != status:
                                acknowledged[job_id] = status
                                yield _frame("job.completed" if status == "READY" else "job.failed", state)
                        clip_counts[job_id] = max(prior_count, count)
                    for removed_id in previous.keys() - current.keys():
                        clip_counts.pop(removed_id, None)
                        acknowledged.pop(removed_id, None)
                    previous = {job_id: entry.payload for job_id, entry in current.items()}
                    initialized = True
            if now >= next_ping:
                yield ": heartbeat\n\n"
                next_ping = now + 15
            try:
                event = await asyncio.wait_for(queue.get(), timeout=max(0, min(next_poll, next_ping) - loop.time()))
            except TimeoutError:
                continue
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
