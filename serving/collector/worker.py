"""Run the live watchlist, WebSocket listeners, and rolling media capture."""

from __future__ import annotations

import argparse
import asyncio
import logging
import shutil
import signal
import subprocess
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from serving.common.config import Settings, get_settings
from serving.common.db import create_db_engine
from serving.common.kafka import create_producer, ensure_topics
from serving.common.storage import create_s3_client, ensure_bucket_and_cors

from .recorder import MediaError, MediaTimeoutError, RollingSegmentRecorder, build_rolling_segment_cmd
from .sync import compute_synced_sec
from .tiktok import StreamCandidate, TikTokLiveAdapter, extract_stream_candidates
from .watcher import ChannelLease, ChannelWatcher, PostgresChannelStore, PreparedCapture

logger = logging.getLogger(__name__)
_IO_TIMEOUT_SEC = 30
_SEGMENT_POLL_SEC = 0.25


@dataclass(frozen=True)
class _CaptureJob:
    session_id: str
    stop: Event
    future: Future[None]


async def _stop_capture(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    with suppress(ProcessLookupError):
        process.terminate()
    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except TimeoutError:
        with suppress(ProcessLookupError):
            process.kill()
        await process.wait()


class CollectorWorker:
    """Coordinate watchlist leases and independent live capture jobs."""

    def __init__(self, settings: Settings, db_engine: Engine, s3_client: Any, kafka_producer: Any) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self.kafka_producer = kafka_producer
        self._executor = ThreadPoolExecutor(max_workers=settings.collector_max_concurrent_channels)
        self._jobs: dict[str, _CaptureJob] = {}
        self._stopping = Event()
        self.watcher = ChannelWatcher(
            settings=settings,
            store=PostgresChannelStore(db_engine),
            probe_channel=lambda lease: self._executor.submit(lambda: asyncio.run(self._probe(lease))),
        )

    def stop(self) -> None:
        """Request a graceful shutdown of the worker and its capture jobs."""
        self._stopping.set()

    def run_forever(self) -> None:
        """Reload the watchlist and renew leases without blocking on capture."""
        try:
            while not self._stopping.is_set():
                for channel_id in self.watcher.renew_active_leases():
                    if job := self._jobs.get(channel_id):
                        job.stop.set()
                active = self.watcher.active_session_ids
                for channel_id, job in list(self._jobs.items()):
                    if not job.future.done():
                        continue
                    del self._jobs[channel_id]
                    error = job.future.exception()
                    if error is not None:
                        logger.warning("Live capture stopped: %s", type(error).__name__)
                    if active.get(channel_id) == job.session_id:
                        self.watcher.handle_channel_disconnect(channel_id, error=error)
                try:
                    self.watcher.poll_once()
                except Exception as exc:
                    logger.warning("Channel poll failed: %s", type(exc).__name__)
                self._stopping.wait(self.watcher.reload_interval_sec)
        finally:
            for job in self._jobs.values():
                job.stop.set()
            self._executor.shutdown(wait=True, cancel_futures=True)
            self.watcher.release_all()

    async def _probe(self, lease: ChannelLease) -> PreparedCapture | None:
        adapter = TikTokLiveAdapter(
            lease.unique_id,
            sign_api_key=self.settings.sign_api_key,
            tiktok_sessionid=self.settings.tiktok_sessionid,
        )
        live, room_id, room_info = await asyncio.wait_for(adapter.check_is_live(), timeout=_IO_TIMEOUT_SEC)
        if not live:
            return None
        candidates = extract_stream_candidates(room_info or {})
        if not candidates:
            raise MediaError("The live room did not provide a video stream.")
        title = (room_info or {}).get("title")

        def start(session_id: str) -> None:
            if lease.channel_id in self._jobs:
                raise MediaError("Prior capture is still stopping.")
            stop = Event()
            future = self._executor.submit(self._capture_session, session_id, adapter, room_id, candidates, stop)
            self._jobs[lease.channel_id] = _CaptureJob(session_id, stop, future)

        return PreparedCapture(start, room_id, title if isinstance(title, str) else None)

    def _capture_session(
        self,
        session_id: str,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        candidates: Sequence[StreamCandidate],
        stop: Event,
    ) -> None:
        failed = False
        try:
            for candidate in candidates:
                if stop.is_set():
                    return
                with TemporaryDirectory(prefix="live-collector-") as directory:
                    count = asyncio.run(
                        self._record_candidate(session_id, adapter, room_id, candidate, Path(directory), stop)
                    )
                if count > 0 or stop.is_set():
                    return
            raise MediaError("No live stream candidate produced a closed segment.")
        except Exception:
            failed = True
            raise
        finally:
            with self.db_engine.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE sessions SET ended_at = NOW(), updated_at = NOW(), "
                        "status = CASE WHEN total_segments = 0 THEN 'FAILED' "
                        "WHEN :failed THEN 'PARTIAL' ELSE status END, "
                        "ws_status = CASE WHEN ws_status = 'CONNECTED' THEN 'DISCONNECTED' ELSE ws_status END "
                        "WHERE id = :session_id AND status IN ('RECORDING', 'STREAMING')"
                    ),
                    {"session_id": session_id, "failed": failed},
                )

    async def _record_candidate(
        self,
        session_id: str,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        candidate: StreamCandidate,
        root: Path,
        stop: Event,
    ) -> int:
        def segment_path(index: int) -> Path:
            return root / f"seg_{index:05d}.ts"

        started_at = datetime.now(UTC)
        with self.db_engine.begin() as connection:
            connection.execute(
                text("UPDATE sessions SET started_at = :started_at WHERE id = :session_id"),
                {"session_id": session_id, "started_at": started_at},
            )
        recorder = RollingSegmentRecorder(
            session_id=session_id,
            source_mode="live",
            settings=self.settings,
            recording_started_at=started_at,
            s3_client=self.s3_client,
            kafka_producer=self.kafka_producer,
            db_engine=self.db_engine,
            work_dir=root / "artifacts",
        )
        pending_events: list[tuple[float, dict[str, Any]]] = []
        events_lock = Lock()

        def on_event(event: dict[str, Any]) -> None:
            timestamp = event.get("timestamp_iso")
            if not isinstance(timestamp, str):
                return
            try:
                offset = compute_synced_sec(timestamp, started_at)
            except ValueError:
                return
            with events_lock:
                pending_events.append((offset, event))

        def events_for_bounds(start: float, end: float) -> list[dict[str, Any]]:
            with events_lock:
                selected = [
                    event for offset, event in pending_events if offset < end and (start == 0 or offset >= start)
                ]
                pending_events[:] = [(offset, event) for offset, event in pending_events if offset >= end]
            return selected

        command = build_rolling_segment_cmd(
            candidate.url,
            root / "seg_%05d.ts",
            seg_duration_sec=self.settings.seg_duration_sec,
            input_args=("-rw_timeout", str(_IO_TIMEOUT_SEC * 1_000_000)),
        )
        process = await asyncio.create_subprocess_exec(*command, stderr=subprocess.DEVNULL)
        websocket = asyncio.create_task(adapter.run_ws_listener(room_id=room_id, on_event=on_event))
        index = 0
        ws_handled = False
        stopping = False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _IO_TIMEOUT_SEC + 2 * self.settings.seg_duration_sec
        try:
            while True:
                if websocket.done() and not ws_handled:
                    ws_handled = True
                    if websocket.result() == "DEGRADED":
                        await asyncio.to_thread(recorder.mark_ws_degraded)
                    else:
                        stopping = True
                if stopping or stop.is_set():
                    await _stop_capture(process)
                exited = process.returncode is not None
                current, following = segment_path(index), segment_path(index + 1)
                if current.is_file() and current.stat().st_size > 0 and (following.is_file() or exited):
                    is_final = exited and (not following.is_file() or following.stat().st_size == 0)
                    artifact = await asyncio.to_thread(
                        recorder.process_closed_segment,
                        index,
                        current,
                        is_final_segment=is_final,
                        events_for_bounds=events_for_bounds,
                    )
                    if index > 0:
                        segment_path(index - 1).unlink(missing_ok=True)
                    shutil.rmtree(artifact.local_flac_path.parent)
                    index += 1
                    deadline = loop.time() + _IO_TIMEOUT_SEC + 2 * self.settings.seg_duration_sec
                elif exited:
                    break
                elif loop.time() >= deadline:
                    if index == 0:
                        return 0
                    raise MediaTimeoutError("Live stream stopped producing closed segments.")
                else:
                    await asyncio.sleep(_SEGMENT_POLL_SEC)
        finally:
            await _stop_capture(process)
            websocket.cancel()
            await asyncio.gather(websocket, return_exceptions=True)
        return index


def main(argv: Sequence[str] | None = None) -> int:
    """Run the collector service using the environment configuration."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args(argv)
    settings = get_settings()
    logging.basicConfig(level=settings.log_level.upper())
    ensure_topics(settings)
    s3_client = create_s3_client(settings)
    ensure_bucket_and_cors(settings, s3_client)
    producer = create_producer(settings)
    engine = create_db_engine(settings)
    worker = CollectorWorker(settings, engine, s3_client, producer)
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: worker.stop())
    try:
        worker.run_forever()
    finally:
        try:
            producer.flush(10)
        finally:
            engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
