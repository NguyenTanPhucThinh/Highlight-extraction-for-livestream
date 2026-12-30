"""Run the live watchlist, WebSocket listeners, and rolling media capture."""

from __future__ import annotations

import argparse
import asyncio
import heapq
import logging
import os
import shutil
import signal
import subprocess
from collections import deque
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from serving.common.config import Settings, get_settings
from serving.common.db import create_db_engine
from serving.common.kafka import create_producer, ensure_topics
from serving.common.storage import create_s3_client, ensure_bucket_and_cors

from .media_proxy import ProxyTransportState, live_media_proxy, resolve_live_addresses, validate_live_url
from .recorder import (
    MediaError,
    MediaTimeoutError,
    ProbeResult,
    RollingSegmentRecorder,
    build_rolling_segment_cmd,
    finish_session,
    probe_media,
    record_collection_failure,
)
from .sync import TimedEvent, normalize_event, segment_event_horizon
from .tiktok import StreamCandidate, TikTokLiveAdapter, extract_stream_candidates
from .watcher import (
    SKIP_REASON_DISABLED,
    ChannelLease,
    ChannelWatcher,
    LeaseLost,
    PostgresChannelStore,
    PreparedCapture,
    SessionFence,
)

logger = logging.getLogger(__name__)
_IO_TIMEOUT_SEC = 30
_SEGMENT_POLL_SEC = 0.05
_CHAT_GRACE_SEC = 0.5
_MAX_PENDING_EVENTS = 50_000
_LIVE_PROTOCOLS = "http,https,tcp,tls,crypto,httpproxy"


@dataclass(frozen=True)
class _CaptureControl:
    stop: Event
    lease_lost: Event

    def check_lease(self) -> None:
        if self.lease_lost.is_set():
            raise LeaseLost("Live channel lease was lost.")


@dataclass(frozen=True)
class _CaptureJob:
    session_id: str
    control: _CaptureControl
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


async def _watch_progress(reader: asyncio.StreamReader, first_frame: asyncio.Future[datetime]) -> None:
    while line := await reader.readline():
        if not first_frame.done() and line.startswith(b"frame="):
            value = line.partition(b"=")[2].strip()
            if value.isdigit() and int(value) > 0:
                first_frame.set_result(datetime.now(UTC))


class CollectorWorker:
    """Coordinate watchlist leases and independent live capture jobs."""

    def __init__(
        self, settings: Settings, db_engine: Engine, s3_client: Any, kafka_producer: Any,
        *, allow_loopback_media: bool = False,
    ) -> None:
        self.settings = settings
        self.db_engine = db_engine
        self.s3_client = s3_client
        self.kafka_producer = kafka_producer
        self._allow_loopback_media = allow_loopback_media
        self._executor = ThreadPoolExecutor(max_workers=max(64, int(settings.collector_max_concurrent_channels)))
        self._jobs: dict[str, _CaptureJob] = {}
        self._stopping = Event()
        self._store = PostgresChannelStore(db_engine)
        self.watcher = ChannelWatcher(
            settings=settings,
            store=self._store,
            probe_channel=lambda lease: self._executor.submit(lambda: asyncio.run(self._probe(lease))),
        )

    def stop(self) -> None:
        """Request a graceful shutdown of the worker and its capture jobs."""
        self._stopping.set()

    def _sync_requested_stops(self) -> None:
        """Signal active captures whose session was moved to FINALIZING by an operator stop."""
        if not self._jobs or self.db_engine is None:
            return
        try:
            with self.db_engine.connect() as connection:
                stopping_ids = {
                    str(row[0])
                    for row in connection.execute(text("SELECT id FROM sessions WHERE status = 'FINALIZING'"))
                }
        except Exception as exc:
            logger.warning("Failed to poll session stop requests: %s", type(exc).__name__)
            return
        for job in self._jobs.values():
            if job.session_id in stopping_ids:
                job.control.stop.set()

    def run_forever(self) -> None:
        """Reload the watchlist and renew leases without blocking on capture."""
        try:
            while not self._stopping.is_set():
                self.watcher.renew_active_leases(
                    self._signal_lease_lost,
                    on_disabled=self._signal_graceful_stop,
                )
                self._sync_requested_stops()
                active = self.watcher.active_session_ids
                for channel_id, job in list(self._jobs.items()):
                    if not job.future.done():
                        continue
                    del self._jobs[channel_id]
                    error = job.future.exception()
                    if error is not None:
                        logger.warning("Live capture stopped: %s", type(error).__name__)
                    if active.get(channel_id) == job.session_id:
                        skip_reason = None
                        if error is None and self._store.is_channel_disabled(
                            channel_id=channel_id,
                            lease_owner=self.watcher.lease_owner,
                        ):
                            skip_reason = SKIP_REASON_DISABLED
                        self.watcher.handle_channel_disconnect(
                            channel_id, error=error, skip_reason=skip_reason,
                        )
                try:
                    self.watcher.poll_once()
                except Exception as exc:
                    logger.warning("Channel poll failed: %s", type(exc).__name__)
                self._stopping.wait(self.watcher.reload_interval_sec)
        finally:
            for job in self._jobs.values():
                job.control.stop.set()
            self._executor.shutdown(wait=True, cancel_futures=True)
            self.watcher.release_all()

    def _signal_lease_lost(self, channel_id: str) -> None:
        if job := self._jobs.get(channel_id):
            job.control.lease_lost.set()

    def _signal_graceful_stop(self, channel_id: str) -> bool:
        if job := self._jobs.get(channel_id):
            job.control.stop.set()
            return True
        return False

    async def _probe(self, lease: ChannelLease) -> PreparedCapture | None:
        adapter = TikTokLiveAdapter(
            lease.unique_id,
            sign_api_key=self.settings.sign_api_key,
            tiktok_sessionid=self.settings.tiktok_sessionid,
        )
        live, room_id, room_info = await asyncio.wait_for(adapter.check_is_live(), timeout=_IO_TIMEOUT_SEC)
        if not live:
            return None
        candidates = extract_stream_candidates(room_info or {}, allow_loopback=self._allow_loopback_media)
        if not candidates:
            raise MediaError("The live room did not provide a video stream.")
        title = (room_info or {}).get("title")

        def start(session_id: str) -> None:
            if lease.channel_id in self._jobs:
                raise MediaError("Prior capture is still stopping.")
            control = _CaptureControl(Event(), Event())
            fence = SessionFence(self._store, lease.channel_id, self.watcher.lease_owner, session_id)
            future = self._executor.submit(self._capture_session, fence, adapter, room_id, candidates, control)
            self._jobs[lease.channel_id] = _CaptureJob(session_id, control, future)

        return PreparedCapture(start, room_id, title if isinstance(title, str) else None)

    def _capture_session(
        self,
        fence: SessionFence,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        candidates: Sequence[StreamCandidate],
        control: _CaptureControl,
    ) -> None:
        error = None
        try:
            for candidate in candidates:
                control.check_lease()
                if control.stop.is_set():
                    return
                with TemporaryDirectory(prefix="live-collector-") as directory:
                    count = asyncio.run(
                        self._record_candidate(fence, adapter, room_id, candidate, Path(directory), control)
                    )
                if count > 0 or control.stop.is_set():
                    return
            raise MediaError("No live stream candidate produced a closed segment.")
        except Exception as exc:
            error = exc
            raise
        finally:
            finish_session(self.db_engine, fence.session_id, error=error)

    async def _record_candidate(
        self,
        fence: SessionFence,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        candidate: StreamCandidate,
        root: Path,
        control: _CaptureControl,
    ) -> int:
        url = validate_live_url(candidate.url, allow_loopback=self._allow_loopback_media)
        try:
            await asyncio.wait_for(
                resolve_live_addresses(url, allow_loopback=self._allow_loopback_media), _IO_TIMEOUT_SEC,
            )
        except (OSError, ValueError):
            return 0
        transport = ProxyTransportState()
        async with live_media_proxy(allow_loopback=self._allow_loopback_media, state=transport) as proxy:
            command = build_rolling_segment_cmd(
                candidate.url,
                root / "seg_%05d.ts",
                seg_duration_sec=self.settings.seg_duration_sec,
                input_args=(
                    "-protocol_whitelist", _LIVE_PROTOCOLS,
                    "-format_whitelist", "flv,hls,mpegts,mov,aac,mp3",
                    "-rw_timeout", str(_IO_TIMEOUT_SEC * 1_000_000),
                    *(("-tls_verify", "1") if url.scheme == "https" else ()),
                    "-stats_period", "0.05", "-progress", "pipe:1",
                ),
                output_args=("-flush_packets", "1"),
            )
            environment = {key: value for key, value in os.environ.items() if not key.lower().endswith("_proxy")}
            environment["http_proxy"] = proxy
            control.check_lease()
            with fence.transaction():
                process = await asyncio.create_subprocess_exec(
                    *command, stdout=asyncio.subprocess.PIPE, stderr=subprocess.DEVNULL, env=environment,
                )
            return await self._drain_capture(process, fence, adapter, room_id, root, control, transport)

    async def _drain_capture(
        self,
        process: asyncio.subprocess.Process,
        fence: SessionFence,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        root: Path,
        control: _CaptureControl,
        transport: ProxyTransportState,
    ) -> int:
        def segment_path(index: int) -> Path:
            return root / f"seg_{index:05d}.ts"

        loop = asyncio.get_running_loop()
        first_frame: asyncio.Future[datetime] = loop.create_future()
        assert process.stdout is not None
        progress = asyncio.create_task(_watch_progress(process.stdout, first_frame))
        waiting_for_clock: deque[dict[str, Any]] = deque(maxlen=_MAX_PENDING_EVENTS)
        pending: list[tuple[float, int, dict[str, Any]]] = []
        untimed: list[TimedEvent] = []
        sequence = 0
        started_at = None

        def on_event(event: dict[str, Any]) -> None:
            nonlocal sequence
            if started_at is None:
                waiting_for_clock.append(event)
            else:
                offset, _ = normalize_event(event, started_at)
                if offset is None and len(untimed) < _MAX_PENDING_EVENTS:
                    untimed.append((None, event))
                elif offset is not None and len(pending) < _MAX_PENDING_EVENTS:
                    heapq.heappush(pending, (offset, sequence, event))
                    sequence += 1

        def take_events(horizon: float) -> list[TimedEvent]:
            batch: list[TimedEvent] = []
            while pending and pending[0][0] < horizon:
                offset, _, event = heapq.heappop(pending)
                batch.append((offset, event))
            batch.extend(untimed)
            untimed.clear()
            return batch

        websocket = asyncio.create_task(adapter.run_ws_listener(room_id=room_id, on_event=on_event))
        recorder = None
        index = 0
        actual_start = 0.0
        probed: ProbeResult | None = None
        degraded = False
        ws_handled = False
        intentional_stop = False
        final_sent = False
        deadline = loop.time() + _IO_TIMEOUT_SEC + 2 * self.settings.seg_duration_sec
        try:
            while True:
                control.check_lease()
                if transport.error is not None:
                    error = MediaError(transport.error)
                    await asyncio.to_thread(
                        record_collection_failure,
                        settings=self.settings, db_engine=self.db_engine, kafka_producer=self.kafka_producer,
                        session_id=fence.session_id, segment_index=index, error=error, fence=fence,
                    )
                    raise error
                if websocket.done() and not ws_handled:
                    ws_handled = True
                    if websocket.result() == "DEGRADED":
                        degraded = True
                        if recorder is not None:
                            await asyncio.to_thread(recorder.mark_ws_degraded)
                    elif process.returncode is None:
                        intentional_stop = True
                if control.stop.is_set() and process.returncode is None:
                    intentional_stop = True
                if intentional_stop:
                    await _stop_capture(process)
                if started_at is None and first_frame.done():
                    started_at = first_frame.result()
                    while waiting_for_clock:
                        on_event(waiting_for_clock.popleft())
                    recorder = RollingSegmentRecorder(
                        session_id=fence.session_id,
                        source_mode="live",
                        settings=self.settings,
                        recording_started_at=started_at,
                        s3_client=self.s3_client,
                        kafka_producer=self.kafka_producer,
                        db_engine=self.db_engine,
                        work_dir=root / "artifacts",
                        fence=fence,
                    )
                    with fence.transaction() as connection:
                        connection.execute(
                            text("UPDATE sessions SET started_at = :started_at WHERE id = :session_id"),
                            {"session_id": fence.session_id, "started_at": started_at},
                        )
                    if degraded:
                        await asyncio.to_thread(recorder.mark_ws_degraded)
                returncode = process.returncode
                exited = returncode is not None
                if exited and not progress.done():
                    await progress
                    if transport.error is not None or (started_at is None and first_frame.done()):
                        continue
                if exited and returncode != 0 and not (intentional_stop and returncode in {-signal.SIGTERM, 255}):
                    if recorder is None:
                        return 0
                    error = MediaError(f"Live FFmpeg exited unexpectedly (status {returncode}).")
                    await asyncio.to_thread(recorder.record_failure, index, error)
                    raise error
                current, following = segment_path(index), segment_path(index + 1)
                next_has_media = following.is_file() and following.stat().st_size > 0
                current_has_media = current.is_file() and current.stat().st_size > 0
                if recorder is not None and current_has_media and (next_has_media or exited):
                    is_final = exited and not next_has_media
                    if probed is None:
                        try:
                            probed = await asyncio.to_thread(probe_media, current, policy=recorder.policy)
                        except MediaError as error:
                            await asyncio.to_thread(recorder.record_failure, index, error)
                            raise
                    end = round(actual_start + probed.duration_sec, 3)
                    horizon = segment_event_horizon(actual_start, end, self.settings.frame_sec, final=is_final)
                    event_deadline = recorder.recording_started_at + timedelta(seconds=horizon + _CHAT_GRACE_SEC)
                    if not exited and not degraded and datetime.now(UTC) < event_deadline and loop.time() < deadline:
                        await asyncio.sleep(_SEGMENT_POLL_SEC)
                        continue
                    if transport.error is not None or (not exited and process.returncode is not None):
                        continue
                    control.check_lease()
                    artifact = await asyncio.to_thread(
                        recorder.process_closed_segment, index, current, is_final_segment=is_final,
                        timed_events=take_events(horizon), probed=probed,
                    )
                    if index > 0:
                        segment_path(index - 1).unlink(missing_ok=True)
                    shutil.rmtree(artifact.local_flac_path.parent)
                    index += 1
                    actual_start = end
                    probed = None
                    final_sent = is_final
                    deadline = loop.time() + _IO_TIMEOUT_SEC + 2 * self.settings.seg_duration_sec
                elif exited:
                    if final_sent or recorder is None:
                        return index
                    error = MediaError("Live FFmpeg stopped without a final media segment.")
                    await asyncio.to_thread(recorder.record_failure, index, error)
                    raise error
                elif loop.time() >= deadline:
                    if recorder is None:
                        return 0
                    error = MediaTimeoutError("Live stream stopped producing closed segments.")
                    await asyncio.to_thread(recorder.record_failure, index, error)
                    raise error
                else:
                    await asyncio.sleep(_SEGMENT_POLL_SEC)
        finally:
            await _stop_capture(process)
            websocket.cancel()
            await asyncio.gather(websocket, progress, return_exceptions=True)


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
