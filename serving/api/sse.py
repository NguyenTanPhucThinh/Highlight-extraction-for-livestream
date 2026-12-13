"""Fan out committed cutter events and reconcile job state through PostgreSQL."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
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
           (SELECT COUNT(*) FROM clips WHERE clips.job_id = jobs.id) AS clip_count
    FROM jobs
""")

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

def _snapshot(resources: ApiResources) -> dict[str, dict[str, Any]]:
    with resources.db_engine.connect() as connection:
        return {
            str(row["job_id"]): {
                **row, "job_id": str(row["job_id"]), "highlights_finalized": bool(row["highlights_finalized"]),
            }
            for row in connection.execute(_SNAPSHOT).mappings()
        }

def _frame(event: str, payload: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"

async def stream_jobs(resources: ApiResources, relay: KafkaRelay) -> AsyncIterator[str]:
    """Send live deltas, using persisted counts and statuses to deduplicate the two sources."""
    previous: dict[str, dict[str, Any]] = {}
    clip_counts: dict[str, int] = {}
    terminals: dict[str, str] = {}
    loop = asyncio.get_running_loop()
    next_poll = loop.time()
    next_ping = next_poll + 15
    initialized = False
    async with relay.subscribe() as queue:
        yield ": connected\n\n"
        while True:
            now = loop.time()
            if now >= next_poll:
                next_poll = now + max(resources.sse_poll_interval_sec, 0.01)
                try:
                    current = await run_in_threadpool(_snapshot, resources)
                except SQLAlchemyError:
                    logger.debug("SSE database poll unavailable", exc_info=True)
                else:
                    for job_id, state in current.items():
                        old = previous.get(job_id)
                        status, count = state["status"], state["clip_count"]
                        prior_count = clip_counts.get(job_id, 0)
                        if not initialized and status in {"READY", "FAILED"}:
                            terminals.setdefault(job_id, status)
                        elif status not in {"READY", "FAILED"} and state != old:
                            yield _frame("job.progress", state)
                        if initialized and count > prior_count and status != "READY":
                            yield _frame("job.clips_updated", {**state, "batch_seq": None, "new_clip_ids": []})
                        clip_counts[job_id] = max(prior_count, count)
                        if status in {"READY", "FAILED"} and terminals.get(job_id) != status:
                            terminals[job_id] = status
                            yield _frame("job.completed" if status == "READY" else "job.failed", state)
                    for removed_id in previous.keys() - current.keys():
                        clip_counts.pop(removed_id, None)
                        terminals.pop(removed_id, None)
                    previous = current
                    initialized = True
            if now >= next_ping:
                yield ": heartbeat\n\n"
                next_ping = now + 15
            try:
                event = await asyncio.wait_for(queue.get(), timeout=max(0, min(next_poll, next_ping) - loop.time()))
            except TimeoutError:
                continue
            job_id = event.job_id
            if terminals.get(job_id) in {"READY", "FAILED"}:
                continue
            payload = event.model_dump(
                mode="json", include={"job_id", "status", "batch_seq", "new_clip_ids", "clip_count"},
            )
            prior_count = clip_counts.get(job_id, 0)
            clip_counts[job_id] = max(prior_count, event.clip_count)
            if event.is_final_batch:
                terminals[job_id] = "READY"
                yield _frame("job.completed", payload)
            elif event.clip_count > prior_count:
                yield _frame("job.clips_updated", payload)
