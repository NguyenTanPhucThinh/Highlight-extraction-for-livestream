"""Run the live watchlist, WebSocket listeners, and rolling media capture."""

from __future__ import annotations

import argparse
import asyncio
import heapq
import inspect
import logging
import os
import shutil
import signal
import subprocess
from collections import deque
from collections.abc import Callable, Sequence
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
from .tiktok import (
    AgeRestrictedStreamError,
    DeviceBlockedError,
    RateLimitBackoffError,
    StreamCandidate,
    TikTokLiveAdapter,
    compute_backoff_sec,
    extract_stream_candidates,
)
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
_WS_DEGRADE_FAILURE_THRESHOLD = 2
_WS_SETTLE_SEC = 1.0
_WS_TRANSIENT_BASE_SEC = 2.0
_WS_TRANSIENT_MAX_SEC = 30.0
_WS_RATE_LIMIT_BASE_SEC = 15.0
_WS_RATE_LIMIT_MAX_SEC = 120.0


@dataclass
class _WsSupervisorState:
    ws_lock: asyncio.Lock
    recorder: RollingSegmentRecorder | None = None
    degraded: bool = False
    reason: str | None = None


def _persist_ws_status(
    db_engine: Engine | None,
    fence: SessionFence,
    ws_status: str,
    reason: str | None,
) -> None:
    if db_engine is None:
        return
    try:
        with fence.transaction() as connection:
            connection.execute(
                text(
                    "UPDATE sessions SET ws_status = :ws_status, error_message = :error_message, "
                    "updated_at = NOW() WHERE id = :session_id"
                ),
                {
                    "ws_status": ws_status,
                    "error_message": reason,
                    "session_id": fence.session_id,
                },
            )
    except LeaseLost:
        raise
    except Exception:
        logger.warning("Failed to persist %s ws_status for session", ws_status)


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

    async def _supervise_ws_listener(
        self,
        adapter: TikTokLiveAdapter,
        room_id: str | None,
        on_event: Callable[[dict[str, Any]], Any],
        fence: SessionFence,
        ws_state: _WsSupervisorState,
    ) -> None:
        """Supervise the WebSocket listener independently from FFmpeg media capture."""
        loop = asyncio.get_running_loop()
        consecutive_failures = 0
        rate_limit_attempt = 0

        async def _apply_degraded(reason: str) -> None:
            async with ws_state.ws_lock:
                ws_state.degraded = True
                ws_state.reason = reason
                if ws_state.recorder is not None:
                    await asyncio.to_thread(ws_state.recorder.mark_ws_degraded, reason)
                else:
                    await asyncio.to_thread(_persist_ws_status, self.db_engine, fence, "DEGRADED", reason)

        async def _apply_connected() -> None:
            async with ws_state.ws_lock:
                was_degraded = ws_state.degraded
                ws_state.degraded = False
                ws_state.reason = None
                if ws_state.recorder is not None:
                    if was_degraded or ws_state.recorder.ws_status == "DEGRADED":
                        await asyncio.to_thread(ws_state.recorder.mark_ws_connected)
                elif was_degraded:
                    await asyncio.to_thread(_persist_ws_status, self.db_engine, fence, "CONNECTED", None)

        async def _run_attempt() -> tuple[str, str | None, bool]:
            attempt_connected = False
            attempt_live_ended = False
            attempt_device_blocked_reason: str | None = None
            recovery_task: asyncio.Task[None] | None = None
            settle_task: asyncio.Task[None] | None = None
            listener_task: asyncio.Task[Any] | None = None
            fatal_error: BaseException | None = None

            def _on_recovery_done(task: asyncio.Task[None]) -> None:
                nonlocal fatal_error
                if task.cancelled():
                    return
                exc = task.exception()
                if exc is not None:
                    fatal_error = exc
                    if listener_task is not None and not listener_task.done():
                        listener_task.cancel()

            def _mark_attempt_connected() -> None:
                nonlocal consecutive_failures, rate_limit_attempt, attempt_connected, recovery_task
                if attempt_live_ended or attempt_connected:
                    return
                attempt_connected = True
                consecutive_failures = 0
                rate_limit_attempt = 0
                if settle_task is not None and not settle_task.done():
                    settle_task.cancel()
                if ws_state.degraded or (
                    ws_state.recorder is not None and ws_state.recorder.ws_status == "DEGRADED"
                ):
                    recovery_task = loop.create_task(_apply_connected())
                    recovery_task.add_done_callback(_on_recovery_done)

            def _wrapped_on_event(event: dict[str, Any]) -> Any:
                if not attempt_connected:
                    _mark_attempt_connected()
                return on_event(event)

            def _on_connect() -> None:
                _mark_attempt_connected()

            def _on_live_end() -> None:
                nonlocal attempt_live_ended
                attempt_live_ended = True

            def _on_device_blocked(reason: str) -> None:
                nonlocal attempt_device_blocked_reason
                attempt_device_blocked_reason = reason or "DEVICE_BLOCKED"

            def _on_disconnect() -> None:
                return None

            optional_callbacks: dict[str, Any] = {
                "on_device_blocked": _on_device_blocked,
                "on_disconnect": _on_disconnect,
                "on_live_end": _on_live_end,
                "on_connect": _on_connect,
            }
            listener_kwargs: dict[str, Any] = {
                "room_id": room_id,
                "on_event": _wrapped_on_event,
            }
            supports_on_connect = False
            try:
                sig = inspect.signature(adapter.run_ws_listener)
                accepts_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
                for name, callback in optional_callbacks.items():
                    if accepts_var_kw or name in sig.parameters:
                        listener_kwargs[name] = callback
                supports_on_connect = accepts_var_kw or "on_connect" in sig.parameters
            except (TypeError, ValueError):
                pass

            listener_task = loop.create_task(adapter.run_ws_listener(**listener_kwargs))
            if not supports_on_connect:

                async def _settle() -> None:
                    await asyncio.sleep(_WS_SETTLE_SEC)
                    _mark_attempt_connected()

                settle_task = loop.create_task(_settle())

            try:
                try:
                    result = await listener_task
                finally:
                    if settle_task is not None and not settle_task.done():
                        settle_task.cancel()
                        await asyncio.gather(settle_task, return_exceptions=True)
                    if recovery_task is not None:
                        await asyncio.gather(recovery_task, return_exceptions=True)
                if fatal_error is not None:
                    raise fatal_error
                return str(result), attempt_device_blocked_reason, attempt_live_ended
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if fatal_error is not None and (current is None or not current.cancelling()):
                    raise fatal_error from None
                if not listener_task.done():
                    listener_task.cancel()
                pending_cleanup = [t for t in (listener_task, settle_task, recovery_task) if t is not None]
                if pending_cleanup:
                    await asyncio.gather(*pending_cleanup, return_exceptions=True)
                raise

        async def _backoff_transient(reason: str) -> None:
            nonlocal consecutive_failures
            consecutive_failures += 1
            if consecutive_failures >= _WS_DEGRADE_FAILURE_THRESHOLD:
                await _apply_degraded(reason)
            delay = compute_backoff_sec(
                consecutive_failures,
                base_sec=_WS_TRANSIENT_BASE_SEC,
                max_sec=_WS_TRANSIENT_MAX_SEC,
            )
            await asyncio.sleep(delay)

        while True:
            try:
                result, device_blocked_reason, live_ended = await _run_attempt()
            except LeaseLost:
                raise
            except (DeviceBlockedError, AgeRestrictedStreamError) as exc:
                await _apply_degraded(str(exc) or type(exc).__name__)
                return
            except RateLimitBackoffError as exc:
                rate_limit_attempt += 1
                consecutive_failures += 1
                await _apply_degraded(str(exc) or "RATE_LIMITED")
                delay = compute_backoff_sec(
                    rate_limit_attempt,
                    base_sec=_WS_RATE_LIMIT_BASE_SEC,
                    max_sec=_WS_RATE_LIMIT_MAX_SEC,
                )
                await asyncio.sleep(delay)
                continue
            except Exception as exc:
                await _backoff_transient(str(exc) or type(exc).__name__)
                continue

            if live_ended or result == "LIVE_ENDED":
                return
            if result == "DEGRADED":
                await _apply_degraded(device_blocked_reason or "DEVICE_BLOCKED")
                return
            await _backoff_transient("WS_DISCONNECTED")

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

        ws_state = _WsSupervisorState(ws_lock=asyncio.Lock())
        ws_supervisor = asyncio.create_task(
            self._supervise_ws_listener(adapter, room_id, on_event, fence, ws_state)
        )
        recorder = None
        index = 0
        actual_start = 0.0
        probed: ProbeResult | None = None
        intentional_stop = False
        final_sent = False
        deadline = loop.time() + _IO_TIMEOUT_SEC + 2 * self.settings.seg_duration_sec
        try:
            while True:
                control.check_lease()
                if control.stop.is_set() and process.returncode is None:
                    intentional_stop = True
                if intentional_stop:
                    transport.suppress_errors = True
                    await _stop_capture(process)
                if transport.error is not None and not intentional_stop and not control.stop.is_set():
                    error = MediaError(transport.error)
                    await asyncio.to_thread(
                        record_collection_failure,
                        settings=self.settings, db_engine=self.db_engine, kafka_producer=self.kafka_producer,
                        session_id=fence.session_id, segment_index=index, error=error, fence=fence,
                    )
                    raise error
                if ws_supervisor.done():
                    ws_supervisor.result()
                if started_at is None and first_frame.done():
                    started_at = first_frame.result()
                    while waiting_for_clock:
                        on_event(waiting_for_clock.popleft())
                    async with ws_state.ws_lock:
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
                        ws_state.recorder = recorder
                        if ws_state.degraded:
                            await asyncio.to_thread(recorder.mark_ws_degraded, ws_state.reason)
                returncode = process.returncode
                exited = returncode is not None
                if exited and not progress.done():
                    await progress
                    if (
                        (transport.error is not None and not intentional_stop and not control.stop.is_set())
                        or (started_at is None and first_frame.done())
                    ):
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
                    if (
                        not exited
                        and not ws_state.degraded
                        and not ws_supervisor.done()
                        and datetime.now(UTC) < event_deadline
                        and loop.time() < deadline
                    ):
                        await asyncio.sleep(_SEGMENT_POLL_SEC)
                        continue
                    if (
                        (transport.error is not None and not intentional_stop and not control.stop.is_set())
                        or (not exited and process.returncode is not None)
                    ):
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
            transport.suppress_errors = True
            await _stop_capture(process)
            ws_supervisor.cancel()
            await asyncio.gather(ws_supervisor, progress, return_exceptions=True)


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
