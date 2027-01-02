"""Rolling 10s MPEG-TS segment recorder with overlapped FLAC, 5s frames, and telemetry."""

from __future__ import annotations

import json
import logging
import math
import os
import shutil
import socket
import subprocess
import tarfile
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from typing import Any, Literal

from sqlalchemy import Connection, text

from serving.common.config import Settings
from serving.common.db import (
    PipelineMetricStage,
    SegmentStatus,
    SessionStatus,
    insert_pipeline_metric,
    upsert_media_segment,
)
from serving.common.events import (
    ActiveShoppingSnapshot,
    MediaSegmentEvent,
    PipelineDlqEvent,
    WsStatusLiteral,
    dlq_key,
    media_segment_key,
)
from serving.common.kafka import publish_event
from serving.common.storage import (
    build_s3_uri,
    frame_sample_entry_name,
    session_audio_flac_key,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
    validate_uuid_str,
)
from serving.common.tracing import record_trace_event

from .sync import EventSynchronizer, TimedEvent, parse_iso_utc
from .watcher import LeaseLost, SessionFence

logger = logging.getLogger(__name__)


class MediaError(RuntimeError):
    """Media cannot be probed or processed."""


class MediaTimeoutError(MediaError):
    """A media subprocess exhausted its deadline and retry budget."""


class SegmentDeliveryError(MediaError):
    """The broker did not confirm delivery of the media segment."""


def finish_session(db_engine: Any, session_id: str, *, error: Exception | None = None) -> None:
    """Close collection, leaving successful sessions for downstream finalization."""
    if db_engine is None:
        return
    with db_engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE sessions SET ended_at = NOW(), updated_at = NOW(), "
                "status = CASE WHEN total_segments = 0 THEN 'FAILED' "
                "WHEN :failed THEN 'PARTIAL' ELSE status END, "
                "error_message = COALESCE(:failure, error_message), "
                "ws_status = CASE WHEN :failed AND ws_status = 'CONNECTED' THEN 'DISCONNECTED' ELSE ws_status END "
                "WHERE id = :session_id AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
            ),
            {"session_id": session_id, "failed": error is not None, "failure": type(error).__name__ if error else None},
        )


def record_collection_failure(
    *, settings: Settings, db_engine: Any, kafka_producer: Any, session_id: str,
    segment_index: int, error: Exception, fence: SessionFence | None = None,
    worker_id: str | None = None, started_at: datetime | None = None, source_mode: str | None = None,
) -> None:
    """Persist failed collection and attempt a fenced, privacy-safe DLQ delivery."""
    if isinstance(error, LeaseLost):
        return
    error_code = "MEDIA_ERROR"
    if isinstance(error, MediaTimeoutError):
        error_code = "MEDIA_TIMEOUT"
    elif isinstance(error, SegmentDeliveryError):
        error_code = "DELIVERY_FAILED"
    try:
        finish_session(db_engine, session_id, error=error)
    except Exception:
        logger.warning("Failed to persist collection failure")
    finished_at = datetime.now(UTC)
    trace_meta: dict[str, Any] = {"segment_index": segment_index, "error_code": error_code}
    if source_mode is not None:
        trace_meta["source_mode"] = source_mode
    record_trace_event(
        db_engine,
        session_id=session_id,
        entity_type="segment",
        entity_id=str(segment_index),
        stage=PipelineMetricStage.collect_segment.value,
        service_name="collector",
        worker_id=worker_id,
        status="FAILED",
        queued_at=started_at,
        started_at=started_at,
        finished_at=finished_at,
        metadata_json=trace_meta,
        error_message=error,
    )
    if kafka_producer is None:
        return
    try:
        event = PipelineDlqEvent(
            session_id=session_id,
            stage="collect_segment",
            segment_index=segment_index,
            error_code=error_code,
            error_message=str(error) if isinstance(error, MediaError) else type(error).__name__,
        )
        transaction = fence.transaction() if fence is not None else (
            db_engine.begin() if db_engine is not None else nullcontext()
        )
        with transaction:
            publish_event(kafka_producer, settings.kafka_topic_dlq, dlq_key(session_id), event, flush=True)
    except Exception:
        logger.warning("Failed to publish collect_segment DLQ event")


@dataclass(frozen=True)
class MediaSubprocessPolicy:
    """Deadlines, retry count, and retry delay for media subprocesses."""

    ffprobe_timeout_sec: float = 30.0
    ffmpeg_timeout_sec: float = 120.0
    max_retries: int = 2
    retry_backoff_sec: float = 0.5

    def __post_init__(self) -> None:
        for deadline in (self.ffprobe_timeout_sec, self.ffmpeg_timeout_sec):
            if isinstance(deadline, bool) or not isinstance(deadline, (int, float)):
                raise ValueError("media subprocess deadlines must be finite and positive")
            if not math.isfinite(deadline) or deadline <= 0:
                raise ValueError("media subprocess deadlines must be finite and positive")
        if isinstance(self.max_retries, bool) or not isinstance(self.max_retries, int) or self.max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        if (
            isinstance(self.retry_backoff_sec, bool)
            or not isinstance(self.retry_backoff_sec, (int, float))
            or not math.isfinite(self.retry_backoff_sec)
            or self.retry_backoff_sec < 0
        ):
            raise ValueError("retry_backoff_sec must be finite and non-negative")


DEFAULT_MEDIA_POLICY = MediaSubprocessPolicy()


@dataclass(frozen=True)
class ProbeResult:
    """Duration and first video/audio stream metadata from ffprobe."""

    duration_sec: float
    has_video: bool
    has_audio: bool
    video_codec: str | None
    audio_codec: str | None
    sample_rate_hz: int | None = None
    channels: int | None = None


@dataclass(frozen=True)
class SegmentArtifact:
    """All local paths, bounds, and emitted event for one closed segment."""

    segment_index: int
    actual_start_sec: float
    actual_end_sec: float
    audio_start_sec: float
    audio_end_sec: float
    audio_overlap_sec: float
    is_final_segment: bool
    event: MediaSegmentEvent
    collect_latency_ms: int
    local_ts_path: Path
    local_flac_path: Path
    local_frames_tar_path: Path
    local_events_jsonl_path: Path


def build_rolling_segment_cmd(
    input_source: str | Path,
    output_pattern: Path,
    *,
    seg_duration_sec: int = 10,
    input_args: Sequence[str] = (),
    output_args: Sequence[str] = (),
) -> list[str]:
    """Build the stream-copy FFmpeg command that writes rolling MPEG-TS segments."""
    if isinstance(seg_duration_sec, bool) or not isinstance(seg_duration_sec, int) or seg_duration_sec <= 0:
        raise ValueError("seg_duration_sec must be a positive integer")
    return [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "warning",
        "-nostdin",
        "-y",
        *[str(arg) for arg in input_args],
        "-i",
        str(input_source),
        "-c",
        "copy",
        "-f",
        "segment",
        "-segment_time",
        str(seg_duration_sec),
        "-reset_timestamps",
        "0",
        "-segment_format",
        "mpegts",
        *output_args,
        str(output_pattern),
    ]


def _run_media_command(
    command: list[str],
    operation: str,
    timeout: float,
    retries: int,
    retry_backoff_sec: float,
) -> subprocess.CompletedProcess[bytes]:
    for attempt in range(1, retries + 2):
        try:
            return subprocess.run(command, capture_output=True, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            if attempt > retries:
                raise MediaTimeoutError(f"{operation} timed out after {attempt} attempt(s).") from exc
            if retry_backoff_sec > 0:
                time.sleep(retry_backoff_sec)
        except FileNotFoundError as exc:
            raise MediaError(f"{operation} binary is not installed.") from exc
        except OSError as exc:
            raise MediaError(f"{operation} could not be executed.") from exc
    raise AssertionError("unreachable media retry loop")


def _optional_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdecimal():
        return int(value.strip())
    return None


def probe_media(media_path: Path, *, policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY) -> ProbeResult:
    """Probe a local media file for duration and stream metadata."""
    path = Path(media_path)
    if not path.is_file():
        raise MediaError("media file does not exist")
    result = _run_media_command(
        [
            "ffprobe",
            "-v",
            "error",
            "-protocol_whitelist",
            "file",
            "-show_entries",
            "format=duration:stream=codec_type,codec_name,duration,sample_rate,channels:stream_disposition=attached_pic",
            "-of",
            "json",
            str(path.resolve()),
        ],
        "ffprobe media inspection",
        policy.ffprobe_timeout_sec,
        policy.max_retries,
        policy.retry_backoff_sec,
    )
    if result.returncode != 0:
        raise MediaError("ffprobe could not read the media file.")
    try:
        metadata = json.loads(result.stdout)
    except (TypeError, ValueError) as exc:
        raise MediaError("ffprobe returned unreadable media metadata.") from exc
    try:
        format_duration = float(metadata["format"]["duration"])
    except (KeyError, TypeError, ValueError) as exc:
        raise MediaError("ffprobe could not determine the media duration.") from exc
    if not math.isfinite(format_duration) or format_duration <= 0:
        raise MediaError("media duration must be finite and positive.")
    streams = metadata.get("streams") or []
    if not isinstance(streams, list):
        streams = []
    video_stream = next(
        (
            stream
            for stream in streams
            if isinstance(stream, Mapping)
            and stream.get("codec_type") == "video"
            and not (isinstance(stream.get("disposition"), Mapping) and stream["disposition"].get("attached_pic"))
        ),
        None,
    )
    audio_stream = next(
        (stream for stream in streams if isinstance(stream, Mapping) and stream.get("codec_type") == "audio"),
        None,
    )
    duration = format_duration
    if video_stream is not None and video_stream.get("duration") is not None:
        try:
            video_duration = float(video_stream["duration"])
        except (TypeError, ValueError):
            video_duration = None
        if video_duration is not None and math.isfinite(video_duration) and video_duration > 0:
            duration = video_duration
    return ProbeResult(
        duration_sec=duration,
        has_video=video_stream is not None,
        has_audio=audio_stream is not None,
        video_codec=video_stream.get("codec_name") if video_stream else None,
        audio_codec=audio_stream.get("codec_name") if audio_stream else None,
        sample_rate_hz=_optional_int(audio_stream.get("sample_rate")) if audio_stream else None,
        channels=_optional_int(audio_stream.get("channels")) if audio_stream else None,
    )


def extract_overlapped_flac(
    current_ts: Path,
    output_flac: Path,
    *,
    prev_ts: Path | None = None,
    prev_duration_sec: float = 0.0,
    audio_overlap_sec: float = 2.0,
    sample_rate_hz: int = 16000,
    policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
) -> tuple[float, float]:
    """Export 16 kHz mono FLAC with the tail of the previous segment prepended."""
    if isinstance(sample_rate_hz, bool) or not isinstance(sample_rate_hz, int) or sample_rate_hz <= 0:
        raise ValueError("sample_rate_hz must be a positive integer")
    if not math.isfinite(audio_overlap_sec) or audio_overlap_sec < 0:
        raise ValueError("audio_overlap_sec must be finite and non-negative")
    if not math.isfinite(prev_duration_sec) or prev_duration_sec < 0:
        raise ValueError("prev_duration_sec must be finite and non-negative")

    current_path = Path(current_ts)
    output_path = Path(output_flac)
    if not current_path.is_file():
        raise MediaError("current segment file does not exist")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    overlap_used = 0.0
    if prev_ts is not None and audio_overlap_sec > 0 and prev_duration_sec > 0:
        previous_path = Path(prev_ts)
        if not previous_path.is_file():
            raise MediaError("previous segment file does not exist")
        overlap_used = min(float(audio_overlap_sec), float(prev_duration_sec))

    if overlap_used > 0 and prev_ts is not None:
        trim_start = max(0.0, float(prev_duration_sec) - overlap_used)
        filter_graph = (
            f"[0:a:0]atrim=start={trim_start:.6f},asetpts=PTS-STARTPTS[a0];"
            "[1:a:0]asetpts=PTS-STARTPTS[a1];"
            "[a0][a1]concat=n=2:v=0:a=1[aout]"
        )
        command = [
            "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-v",
            "error",
            "-y",
            "-i",
            str(Path(prev_ts).resolve()),
            "-i",
            str(current_path.resolve()),
            "-filter_complex",
            filter_graph,
            "-map",
            "[aout]",
            "-ar",
            str(sample_rate_hz),
            "-ac",
            "1",
            "-c:a",
            "flac",
            "-f",
            "flac",
            str(output_path.resolve()),
        ]
    else:
        command = [
            "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-v",
            "error",
            "-y",
            "-i",
            str(current_path.resolve()),
            "-vn",
            "-ar",
            str(sample_rate_hz),
            "-ac",
            "1",
            "-c:a",
            "flac",
            "-f",
            "flac",
            str(output_path.resolve()),
        ]
    result = _run_media_command(
        command,
        "FFmpeg overlapped audio extraction",
        policy.ffmpeg_timeout_sec,
        policy.max_retries,
        policy.retry_backoff_sec,
    )
    if result.returncode != 0 or not output_path.is_file() or output_path.stat().st_size == 0:
        raise MediaError("FFmpeg could not export the overlapped FLAC audio.")
    probed = probe_media(output_path, policy=policy)
    if (
        probed.audio_codec != "flac"
        or probed.sample_rate_hz != sample_rate_hz
        or probed.channels != 1
        or not probed.has_audio
    ):
        raise MediaError("FFmpeg output must be 16 kHz mono FLAC audio.")
    return float(overlap_used), probed.duration_sec


def extract_frame_tar(
    segment_ts: Path,
    output_tar: Path,
    frame_indices: Sequence[int],
    *,
    actual_start_sec: float,
    actual_end_sec: float,
    frame_sec: int = 5,
    images_per_frame: int = 1,
    target_width: int = 480,
    policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
) -> list[tuple[int, str]]:
    """Extract JPEG frame samples into a tar with canonical ``frame_XXXXXX.jpg`` names."""
    if not math.isfinite(actual_start_sec) or not math.isfinite(actual_end_sec):
        raise ValueError("segment bounds must be finite")
    if actual_end_sec <= actual_start_sec:
        raise ValueError("actual_end_sec must exceed actual_start_sec")
    if isinstance(frame_sec, bool) or not isinstance(frame_sec, int) or frame_sec <= 0:
        raise ValueError("frame_sec must be a positive integer")
    if isinstance(images_per_frame, bool) or not isinstance(images_per_frame, int) or images_per_frame < 1:
        raise ValueError("images_per_frame must be a positive integer")
    if isinstance(target_width, bool) or not isinstance(target_width, int) or target_width < 1:
        raise ValueError("target_width must be a positive integer")
    segment_path = Path(segment_ts)
    tar_path = Path(output_tar)
    if not segment_path.is_file():
        raise MediaError("segment file does not exist")
    tar_path.parent.mkdir(parents=True, exist_ok=True)

    unique_indices = sorted(dict.fromkeys(int(index) for index in frame_indices))
    entries: list[tuple[int, str]] = []
    duration = actual_end_sec - actual_start_sec
    max_local = max(0.0, duration - 0.05)

    with tempfile.TemporaryDirectory(prefix="frames-") as temp_dir:
        temp_path = Path(temp_dir)
        with tarfile.open(tar_path, "w") as archive:
            for frame_index in unique_indices:
                if frame_index < 0:
                    raise ValueError("frame_index must be non-negative")
                for image_number in range(images_per_frame):
                    entry_name = frame_sample_entry_name(frame_index, image_number, images_per_frame)
                    timestamp_sec = (frame_index + (image_number + 0.5) / images_per_frame) * frame_sec
                    local_sec = max(0.0, min(timestamp_sec - actual_start_sec, max_local))
                    jpeg_path = temp_path / entry_name
                    seek_candidates = list(
                        dict.fromkeys(
                            [
                                local_sec,
                                *(max(0.0, local_sec - delta) for delta in (0.25, 0.75, 1.5)),
                                0.0,
                            ]
                        )
                    )
                    extracted = False
                    for candidate_sec in seek_candidates:
                        jpeg_path.unlink(missing_ok=True)
                        command = [
                            "ffmpeg",
                            "-hide_banner",
                            "-nostdin",
                            "-v",
                            "error",
                            "-y",
                            "-i",
                            str(segment_path.resolve()),
                            "-ss",
                            f"{candidate_sec:.6f}",
                            "-frames:v",
                            "1",
                            "-vf",
                            f"scale={target_width}:-2",
                            "-q:v",
                            "3",
                            str(jpeg_path.resolve()),
                        ]
                        result = _run_media_command(
                            command,
                            "FFmpeg frame extraction",
                            policy.ffmpeg_timeout_sec,
                            policy.max_retries,
                            policy.retry_backoff_sec,
                        )
                        if result.returncode == 0 and jpeg_path.is_file() and jpeg_path.stat().st_size > 0:
                            extracted = True
                            break
                    if not extracted:
                        raise MediaError("FFmpeg could not extract a JPEG frame.")
                    archive.add(jpeg_path, arcname=entry_name)
                    entries.append((frame_index, entry_name))
    return entries


class RollingSegmentRecorder:
    """Process closed MPEG-TS segments into MinIO, PostgreSQL, and Kafka artifacts."""

    def __init__(
        self,
        *,
        session_id: str,
        source_mode: Literal["live", "replay"],
        settings: Settings,
        recording_started_at: str | datetime,
        s3_client: Any,
        kafka_producer: Any,
        db_engine: Any | None = None,
        ws_status: WsStatusLiteral = "CONNECTED",
        has_chat_enabled: bool = True,
        work_dir: Path | None = None,
        policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
        fence: SessionFence | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.session_id = validate_uuid_str(session_id, "session_id")
        if source_mode not in {"live", "replay"}:
            raise ValueError("source_mode must be 'live' or 'replay'")
        if ws_status not in {"CONNECTED", "DEGRADED", "REPLAY", "DISCONNECTED"}:
            raise ValueError("ws_status is not a valid WsStatusLiteral")
        self.source_mode: Literal["live", "replay"] = source_mode
        self.settings = settings
        self.recording_started_at = parse_iso_utc(recording_started_at)
        self.s3_client = s3_client
        self.kafka_producer = kafka_producer
        self.db_engine = db_engine
        self.policy = policy
        self._fence = fence
        self.worker_id = worker_id or os.getenv("WORKER_ID") or f"collector-{socket.gethostname()}-{os.getpid()}"
        self._ws_lock = threading.RLock()
        self._ws_status: WsStatusLiteral = ws_status
        self._has_chat_enabled = bool(has_chat_enabled)
        self._synchronizer = EventSynchronizer(recording_started_at, frame_sec=settings.frame_sec)
        if work_dir is None:
            self._work_dir = Path(tempfile.mkdtemp(prefix=f"collector-{self.session_id[:8]}-"))
        else:
            self._work_dir = Path(work_dir)
            self._work_dir.mkdir(parents=True, exist_ok=True)
        self._segment_bounds: dict[int, tuple[float, float]] = {}
        self._last_actual_end_sec = 0.0
        self._prev_ts_path: Path | None = None
        self._prev_duration_sec = 0.0

    @property
    def ws_status(self) -> WsStatusLiteral:
        with self._ws_lock:
            return self._ws_status

    @property
    def has_chat_enabled(self) -> bool:
        with self._ws_lock:
            return self._has_chat_enabled

    @property
    def active_shopping_snapshot(self) -> ActiveShoppingSnapshot | None:
        return self._synchronizer.active_shopping_snapshot

    @property
    def work_dir(self) -> Path:
        return self._work_dir

    def _transaction(self):
        if self._fence is not None:
            return self._fence.transaction()
        return self.db_engine.begin() if self.db_engine is not None else nullcontext()

    def mark_ws_degraded(self, reason: str | None = None) -> None:
        """Degrade WebSocket metadata while keeping media capture active."""
        with self._ws_lock:
            self._ws_status = "DEGRADED"
            self._has_chat_enabled = False
            if self.db_engine is None:
                return
            try:
                with self._transaction() as connection:
                    connection.execute(
                        text(
                            "UPDATE sessions SET ws_status = :ws_status, error_message = :error_message, "
                            "updated_at = NOW() WHERE id = :session_id"
                        ),
                        {
                            "ws_status": "DEGRADED",
                            "error_message": reason,
                            "session_id": self.session_id,
                        },
                    )
            except LeaseLost:
                raise
            except Exception:
                logger.warning("Failed to persist degraded ws_status for session")

    def mark_ws_connected(self) -> None:
        """Restore WebSocket metadata to CONNECTED after a successful reconnect."""
        with self._ws_lock:
            self._ws_status = "CONNECTED"
            self._has_chat_enabled = True
            if self.db_engine is None:
                return
            try:
                with self._transaction() as connection:
                    connection.execute(
                        text(
                            "UPDATE sessions SET ws_status = :ws_status, error_message = NULL, "
                            "updated_at = NOW() WHERE id = :session_id"
                        ),
                        {
                            "ws_status": "CONNECTED",
                            "session_id": self.session_id,
                        },
                    )
            except LeaseLost:
                raise
            except Exception:
                logger.warning("Failed to persist connected ws_status for session")

    def _upload_file(self, local_path: Path, bucket: str, key: str, content_type: str) -> None:
        upload_file = getattr(self.s3_client, "upload_file", None)
        if callable(upload_file):
            upload_file(str(local_path), bucket, key, ExtraArgs={"ContentType": content_type})
            return
        self.s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=local_path.read_bytes(),
            ContentType=content_type,
        )

    def _persist_telemetry(
        self,
        connection: Connection,
        *,
        segment_index: int,
        actual_start_sec: float,
        actual_end_sec: float,
        audio_overlap_sec: float,
        is_final_segment: bool,
        video_ts_uri: str,
        audio_flac_uri: str,
        frames_tar_uri: str,
        events_jsonl_uri: str,
        collect_latency_ms: int,
    ) -> None:
        upsert_media_segment(
                connection,
                {
                    "session_id": self.session_id,
                    "segment_index": segment_index,
                    "actual_start_sec": actual_start_sec,
                    "actual_end_sec": actual_end_sec,
                    "audio_overlap_sec": audio_overlap_sec,
                    "is_final_segment": is_final_segment,
                    "video_ts_uri": video_ts_uri,
                    "audio_flac_uri": audio_flac_uri,
                    "frames_tar_uri": frames_tar_uri,
                    "events_jsonl_uri": events_jsonl_uri,
                    "status": SegmentStatus.COLLECTED.value,
                },
            )
        connection.execute(
                text(
                    "UPDATE sessions SET "
                    "status = CASE WHEN status = 'FINALIZING' THEN 'FINALIZING' ELSE :status END, "
                    "total_segments = GREATEST(total_segments, :total_segments), "
                    "duration_sec = GREATEST(COALESCE(duration_sec, 0.0), :duration_sec), "
                    "updated_at = NOW() WHERE id = :session_id "
                    "AND status IN ('RECORDING', 'STREAMING', 'FINALIZING')"
                ),
                {
                    "status": SessionStatus.STREAMING.value,
                    "total_segments": segment_index + 1,
                    "duration_sec": actual_end_sec,
                    "session_id": self.session_id,
                },
            )
        insert_pipeline_metric(
                connection,
                {
                    "session_id": self.session_id,
                    "stage": PipelineMetricStage.collect_segment.value,
                    "duration_ms": collect_latency_ms,
                    "items_processed": 1,
                },
            )

    def record_failure(
        self,
        segment_index: int,
        exc: Exception,
        *,
        started_at: datetime | None = None,
    ) -> None:
        """Mark failed collection explicitly and attempt one privacy-safe DLQ delivery."""
        record_collection_failure(
            settings=self.settings, db_engine=self.db_engine, kafka_producer=self.kafka_producer,
            session_id=self.session_id, segment_index=segment_index, error=exc, fence=self._fence,
            worker_id=self.worker_id, started_at=started_at, source_mode=self.source_mode,
        )

    def process_closed_segment(
        self,
        segment_index: int,
        ts_path: Path,
        raw_events: Sequence[Mapping[str, Any]] = (),
        *,
        is_final_segment: bool = False,
        timed_events: Sequence[TimedEvent] | None = None,
        probed: ProbeResult | None = None,
    ) -> SegmentArtifact:
        """Probe, bundle, upload, persist, and publish one closed rolling segment."""
        started_at = datetime.now(UTC)
        started = perf_counter()
        if isinstance(segment_index, bool) or not isinstance(segment_index, int) or segment_index < 0:
            raise ValueError("segment_index must be a non-negative integer")
        with self._ws_lock:
            ws_status = self._ws_status
            has_chat_enabled = self._has_chat_enabled
        segment_path = Path(ts_path)
        try:
            if self._fence is not None:
                with self._fence.transaction():
                    pass
            if probed is None:
                probed = probe_media(segment_path, policy=self.policy)
        except MediaError as exc:
            self.record_failure(segment_index, exc, started_at=started_at)
            raise

        if segment_index == 0:
            actual_start_sec = 0.0
        elif segment_index in self._segment_bounds:
            actual_start_sec = self._segment_bounds[segment_index][0]
        elif (segment_index - 1) in self._segment_bounds:
            actual_start_sec = self._segment_bounds[segment_index - 1][1]
        else:
            actual_start_sec = self._last_actual_end_sec
        actual_start_sec = round(actual_start_sec, 3)
        actual_end_sec = round(actual_start_sec + probed.duration_sec, 3)
        if actual_end_sec <= actual_start_sec:
            exc = MediaError("segment duration must be positive")
            self.record_failure(segment_index, exc, started_at=started_at)
            raise exc

        segment_dir = self._work_dir / f"seg_{segment_index:05d}"
        segment_dir.mkdir(parents=True, exist_ok=True)
        local_flac = segment_dir / f"seg_{segment_index:05d}.flac"
        local_tar = segment_dir / f"seg_{segment_index:05d}_frames.tar"
        local_events = segment_dir / f"seg_{segment_index:05d}.jsonl"

        try:
            overlap_used, _ = extract_overlapped_flac(
                segment_path,
                local_flac,
                prev_ts=self._prev_ts_path if segment_index > 0 else None,
                prev_duration_sec=self._prev_duration_sec,
                audio_overlap_sec=self.settings.audio_overlap_sec,
                sample_rate_hz=self.settings.audio_sample_rate_hz,
                policy=self.policy,
            )
            audio_start_sec = round(max(0.0, actual_start_sec - overlap_used), 3)
            audio_end_sec = actual_end_sec
            audio_overlap_sec = round(actual_start_sec - audio_start_sec, 3)

            frames, snapshot, synced_events = self._synchronizer.build_segment_frames(
                segment_index,
                actual_start_sec,
                actual_end_sec,
                raw_events,
                ws_status=ws_status,
                has_chat_enabled=has_chat_enabled,
                is_final_segment=is_final_segment,
                timed_events=timed_events,
            )
            extract_frame_tar(
                segment_path,
                local_tar,
                [frame.frame_index for frame in frames],
                actual_start_sec=actual_start_sec,
                actual_end_sec=actual_end_sec,
                frame_sec=self.settings.frame_sec,
                images_per_frame=self.settings.images_per_frame,
                target_width=480,
                policy=self.policy,
            )
            with local_events.open("w", encoding="utf-8") as handle:
                for event in synced_events:
                    handle.write(json.dumps(event, ensure_ascii=False, default=str) + "\n")

            bucket = self.settings.minio_bucket
            video_ts_key = session_segment_ts_key(self.session_id, segment_index)
            audio_flac_key = session_audio_flac_key(self.session_id, segment_index)
            frames_tar_key = session_frames_tar_key(self.session_id, segment_index)
            events_jsonl_key = session_events_jsonl_key(self.session_id, segment_index)
            self._upload_file(segment_path, bucket, video_ts_key, "video/mp2t")
            self._upload_file(local_flac, bucket, audio_flac_key, "audio/flac")
            self._upload_file(local_tar, bucket, frames_tar_key, "application/x-tar")
            self._upload_file(local_events, bucket, events_jsonl_key, "application/x-ndjson")
            video_ts_uri = build_s3_uri(bucket, video_ts_key)
            audio_flac_uri = build_s3_uri(bucket, audio_flac_key)
            frames_tar_uri = build_s3_uri(bucket, frames_tar_key)
            events_jsonl_uri = build_s3_uri(bucket, events_jsonl_key)

            event = MediaSegmentEvent(
                session_id=self.session_id,
                source_mode=self.source_mode,
                ws_status=ws_status,
                segment_index=segment_index,
                is_final_segment=is_final_segment,
                actual_start_sec=actual_start_sec,
                actual_end_sec=actual_end_sec,
                audio_start_sec=audio_start_sec,
                audio_end_sec=audio_end_sec,
                audio_overlap_sec=audio_overlap_sec,
                sample_rate_hz=self.settings.audio_sample_rate_hz,
                video_ts_uri=video_ts_uri,
                audio_flac_uri=audio_flac_uri,
                frames_tar_uri=frames_tar_uri,
                events_jsonl_uri=events_jsonl_uri,
                active_shopping_snapshot=snapshot,
                frames_5s=frames,
            )
            collect_latency_ms = max(0, round((perf_counter() - started) * 1000))
            file_size_bytes = segment_path.stat().st_size if segment_path.is_file() else 0
            with self._transaction() as connection:
                try:
                    publish_event(
                        self.kafka_producer,
                        self.settings.kafka_topic_media_segments,
                        media_segment_key(self.session_id, segment_index, self.settings.kafka_segment_partitions),
                        event,
                        flush=True,
                    )
                except Exception as exc:
                    raise SegmentDeliveryError("Broker did not confirm media segment delivery.") from exc
                if connection is not None:
                    self._persist_telemetry(
                        connection,
                        segment_index=segment_index,
                        actual_start_sec=actual_start_sec,
                        actual_end_sec=actual_end_sec,
                        audio_overlap_sec=audio_overlap_sec,
                        is_final_segment=is_final_segment,
                        video_ts_uri=video_ts_uri,
                        audio_flac_uri=audio_flac_uri,
                        frames_tar_uri=frames_tar_uri,
                        events_jsonl_uri=events_jsonl_uri,
                        collect_latency_ms=collect_latency_ms,
                    )
                    record_trace_event(
                        connection,
                        session_id=self.session_id,
                        entity_type="segment",
                        entity_id=str(segment_index),
                        stage=PipelineMetricStage.collect_segment.value,
                        service_name="collector",
                        worker_id=self.worker_id,
                        status="SUCCEEDED",
                        queued_at=started_at,
                        started_at=started_at,
                        finished_at=datetime.now(UTC),
                        processing_ms=collect_latency_ms,
                        retry_count=0,
                        metadata_json={
                            "segment_index": segment_index,
                            "actual_start_sec": actual_start_sec,
                            "actual_end_sec": actual_end_sec,
                            "duration_sec": round(actual_end_sec - actual_start_sec, 3),
                            "frame_count": len(frames),
                            "file_size_bytes": file_size_bytes,
                            "source_mode": self.source_mode,
                        },
                    )
        except Exception as exc:
            shutil.rmtree(segment_dir, ignore_errors=True)
            self.record_failure(segment_index, exc, started_at=started_at)
            raise

        self._segment_bounds[segment_index] = (actual_start_sec, actual_end_sec)
        self._last_actual_end_sec = actual_end_sec
        self._prev_ts_path = segment_path
        self._prev_duration_sec = probed.duration_sec
        return SegmentArtifact(
            segment_index=segment_index,
            actual_start_sec=actual_start_sec,
            actual_end_sec=actual_end_sec,
            audio_start_sec=audio_start_sec,
            audio_end_sec=audio_end_sec,
            audio_overlap_sec=audio_overlap_sec,
            is_final_segment=is_final_segment,
            event=event,
            collect_latency_ms=collect_latency_ms,
            local_ts_path=segment_path,
            local_flac_path=local_flac,
            local_frames_tar_path=local_tar,
            local_events_jsonl_path=local_events,
        )
