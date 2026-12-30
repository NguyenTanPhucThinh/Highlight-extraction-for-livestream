"""Zero-edit multi-segment MPEG-TS concat cutting and local segment cache."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from shutil import rmtree
from tempfile import TemporaryDirectory
from time import perf_counter, time
from typing import Literal, Protocol

from serving.common.storage import validate_uuid_str

CutMode = Literal["stream_copy", "accurate_reencode"]
DEFAULT_MAX_KEYFRAME_SNAP_SEC: float = 3.5


class CutterError(ValueError):
    """The requested clip or batch cannot be processed."""


class CutTimeoutError(CutterError):
    """A media subprocess exhausted its deadline and retries."""


class MediaProbeError(CutterError):
    """The extracted file does not contain playable video."""


@dataclass(frozen=True)
class CutSubprocessPolicy:
    """Per-attempt deadlines and timeout retries."""

    probe_timeout_sec: float = 60.0
    cut_timeout_sec: float = 180.0
    timeout_retries: int = 1

    def __post_init__(self) -> None:
        if any(not isfinite(timeout) or timeout <= 0 for timeout in (self.probe_timeout_sec, self.cut_timeout_sec)):
            raise ValueError("media subprocess deadlines must be finite and positive")
        if self.timeout_retries < 0:
            raise ValueError("media timeout retries must be non-negative")


DEFAULT_CUT_POLICY = CutSubprocessPolicy()


@dataclass(frozen=True)
class SegmentSource:
    """An ordered covering MPEG-TS segment staged locally for concat cutting."""

    segment_index: int
    local_path: Path
    actual_start_sec: float
    actual_end_sec: float


@dataclass(frozen=True)
class ClipProbeResult:
    """Container timing and stream metadata from ffprobe."""

    duration_sec: float
    start_time_sec: float
    has_video: bool
    has_audio: bool


@dataclass(frozen=True)
class CutResult:
    """Media and telemetry metadata for a verified clip."""

    output_path: Path
    cut_mode: CutMode
    actual_start_sec: float
    actual_end_sec: float
    duration_sec: float
    file_size_bytes: int
    cut_latency_ms: int
    keyframe_drift_sec: float
    retry_count: int = 0


def clamp_interval(
    start_sec: float,
    end_sec: float,
    video_duration_sec: float | None = None,
    *,
    min_duration_sec: float = 0.5,
) -> tuple[float, float] | None:
    """Bound both timestamps to the source and discard clips shorter than the minimum."""
    if not isfinite(min_duration_sec) or min_duration_sec <= 0:
        raise ValueError("minimum clip duration must be finite and positive")
    if not isfinite(start_sec) or not isfinite(end_sec):
        return None
    start, end = max(0.0, start_sec), max(0.0, end_sec)
    if video_duration_sec is not None:
        if not isfinite(video_duration_sec) or video_duration_sec <= 0:
            return None
        start, end = min(start, video_duration_sec), min(end, video_duration_sec)
    return (start, end) if end >= start + min_duration_sec else None


def _validate_local_bounds(local_start_sec: float, local_end_sec: float) -> None:
    if (
        isinstance(local_start_sec, bool)
        or isinstance(local_end_sec, bool)
        or not isfinite(local_start_sec)
        or not isfinite(local_end_sec)
        or not 0.0 <= local_start_sec < local_end_sec
    ):
        raise ValueError("local clip bounds must be finite, non-negative, and ordered")


def write_concat_manifest(segment_paths: Sequence[Path], manifest_path: Path) -> Path:
    """Write an FFmpeg concat demuxer manifest with safe single-quote escaping."""
    if not segment_paths:
        raise CutterError("at least one segment path is required for concat manifest")
    lines: list[str] = []
    for path in segment_paths:
        resolved = str(path.resolve())
        if any(ord(ch) < 32 for ch in resolved):
            raise CutterError("segment path contains invalid control characters")
        escaped = resolved.replace("'", "'\\''")
        lines.append(f"file '{escaped}'\n")
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text("".join(lines), encoding="utf-8")
    return manifest_path


def build_concat_stream_copy_command(
    concat_list_path: Path,
    output_path: Path,
    local_start_sec: float,
    local_end_sec: float,
) -> list[str]:
    """Build the primary zero-edit concat stream-copy FFmpeg command."""
    _validate_local_bounds(local_start_sec, local_end_sec)
    return [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-xerror", "-y",
        "-f", "concat", "-safe", "0", "-i", str(concat_list_path),
        "-ss", f"{local_start_sec:.6f}", "-to", f"{local_end_sec:.6f}",
        "-c", "copy", "-avoid_negative_ts", "make_zero",
        "-movflags", "+faststart", str(output_path),
    ]


def build_concat_reencode_command(
    concat_list_path: Path,
    output_path: Path,
    local_start_sec: float,
    local_end_sec: float,
) -> list[str]:
    """Build the filter-free re-encode fallback command when keyframe drift exceeds threshold."""
    _validate_local_bounds(local_start_sec, local_end_sec)
    return [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-xerror", "-y",
        "-f", "concat", "-safe", "0", "-i", str(concat_list_path),
        "-ss", f"{local_start_sec:.6f}", "-to", f"{local_end_sec:.6f}",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-c:a", "aac",
        "-movflags", "+faststart", str(output_path),
    ]


def _run_command_counted(
    command: list[str],
    operation: str,
    timeout: float,
    retries: int,
    error_type: type[CutterError],
) -> tuple[bytes, int]:
    for attempt in range(1, retries + 2):
        try:
            result = subprocess.run(command, capture_output=True, check=False, timeout=timeout)
        except subprocess.TimeoutExpired:
            if attempt > retries:
                raise CutTimeoutError(f"{operation} timed out after {attempt} attempt(s)") from None
        else:
            if result.returncode:
                raise error_type(f"{operation} failed (exit {result.returncode})")
            return result.stdout, attempt - 1
    raise AssertionError("unreachable media retry loop")


def _run_command(
    command: list[str],
    operation: str,
    timeout: float,
    retries: int,
    error_type: type[CutterError],
) -> bytes:
    return _run_command_counted(command, operation, timeout, retries, error_type)[0]


def _probe_clip(clip_path: Path, policy: CutSubprocessPolicy) -> tuple[ClipProbeResult, float, float]:
    output = _run_command(
        [
            "ffprobe", "-v", "error", "-show_entries",
            "format=duration,start_time:stream=codec_type,nb_frames,start_time,duration:stream_disposition=attached_pic",
            "-of", "json", str(clip_path),
        ],
        "ffprobe",
        policy.probe_timeout_sec,
        policy.timeout_retries,
        MediaProbeError,
    )
    try:
        data = json.loads(output)
        duration = float(data["format"]["duration"])
        start = float(data["format"].get("start_time", 0.0))
        streams = data["streams"]
        video = next(
            stream
            for stream in streams
            if stream.get("codec_type") == "video"
            and stream.get("nb_frames") != "0"
            and not stream.get("disposition", {}).get("attached_pic")
        )
        video_start = float(video.get("start_time", 0.0))
        video_duration = float(video["duration"])
        has_audio = any(stream.get("codec_type") == "audio" for stream in streams)
    except (ValueError, KeyError, TypeError, AttributeError, StopIteration):
        raise MediaProbeError("ffprobe did not return valid clip metadata") from None
    if not all(isfinite(value) for value in (duration, start, video_start, video_duration)) or min(
        duration, video_duration,
    ) <= 0:
        raise MediaProbeError("clip has no playable video or valid duration")
    return ClipProbeResult(duration, start, True, has_audio), video_start, video_duration


def probe_clip(clip_path: Path, policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY) -> ClipProbeResult:
    """Read timing and confirm that the output has a non-empty playable video stream."""
    return _probe_clip(clip_path, policy)[0]


def cut_clip_from_segments(
    segments: Sequence[SegmentSource],
    output_path: Path,
    start_sec: float,
    end_sec: float,
    *,
    mode: CutMode = "stream_copy",
    max_keyframe_snap_sec: float = DEFAULT_MAX_KEYFRAME_SNAP_SEC,
    allow_fallback: bool = True,
    policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY,
) -> CutResult:
    """Cut and verify an MP4 across ordered covering MPEG-TS segments."""
    if not segments:
        raise CutterError("at least one covering segment is required")
    if not isfinite(start_sec) or not isfinite(end_sec) or not 0.0 <= start_sec < end_sec:
        raise CutterError("clip bounds must be finite, non-negative, and ordered")
    if not isfinite(max_keyframe_snap_sec) or max_keyframe_snap_sec < 0.0:
        raise ValueError("keyframe tolerance must be finite and non-negative")

    ordered = sorted(segments, key=lambda seg: seg.segment_index)
    for seg in ordered:
        if not seg.local_path.is_file():
            raise CutterError(f"covering segment missing on disk: {seg.local_path}")

    first_seg_start_sec = ordered[0].actual_start_sec
    requested_duration = end_sec - start_sec
    local_start = max(0.0, start_sec - first_seg_start_sec)
    local_end = local_start + requested_duration

    output_path.parent.mkdir(parents=True, exist_ok=True)
    started = perf_counter()

    with TemporaryDirectory(dir=output_path.parent) as scratch:
        scratch_dir = Path(scratch)
        manifest_path = write_concat_manifest([seg.local_path for seg in ordered], scratch_dir / "concat.txt")
        candidate_path = scratch_dir / "clip.mp4"

        retry_total = 0

        def execute_cut(cut_mode: CutMode) -> tuple[ClipProbeResult, float, float]:
            nonlocal retry_total
            builder = (
                build_concat_stream_copy_command
                if cut_mode == "stream_copy"
                else build_concat_reencode_command
            )
            cmd = builder(manifest_path, candidate_path, local_start, local_end)
            _, retries_used = _run_command_counted(
                cmd, "FFmpeg concat cut", policy.cut_timeout_sec, policy.timeout_retries, CutterError,
            )
            retry_total += retries_used
            return _probe_clip(candidate_path, policy)

        drift = 0.0
        selected_mode: CutMode = mode
        if selected_mode == "stream_copy":
            try:
                probe, video_start, video_duration = execute_cut("stream_copy")
                drift = max(
                    abs(video_duration - requested_duration),
                    abs(probe.duration_sec - requested_duration),
                    abs(video_start - probe.start_time_sec),
                )
                if drift > max_keyframe_snap_sec:
                    raise MediaProbeError(
                        f"stream-copy keyframe drift {drift:.3f}s exceeds limit {max_keyframe_snap_sec:.3f}s"
                    )
            except (MediaProbeError, CutterError) as exc:
                if not allow_fallback or isinstance(exc, CutTimeoutError):
                    raise
                selected_mode = "accurate_reencode"

        if selected_mode == "accurate_reencode":
            probe, video_start, video_duration = execute_cut("accurate_reencode")
            reencode_drift = max(
                abs(video_duration - requested_duration),
                abs(probe.duration_sec - requested_duration),
            )
            if reencode_drift > 0.5:
                raise MediaProbeError("re-encode output bounds differ from requested clip duration")

        candidate_path.replace(output_path)

    actual_start = first_seg_start_sec + local_start + max(0.0, video_start - probe.start_time_sec)
    actual_end = actual_start + probe.duration_sec
    return CutResult(
        output_path=output_path,
        cut_mode=selected_mode,
        actual_start_sec=actual_start,
        actual_end_sec=actual_end,
        duration_sec=probe.duration_sec,
        file_size_bytes=output_path.stat().st_size,
        cut_latency_ms=max(0, round((perf_counter() - started) * 1000)),
        keyframe_drift_sec=drift,
        retry_count=retry_total,
    )


class _SegmentDownloader(Protocol):
    def download_file(self, Bucket: str, Key: str, Filename: str) -> None: ...


class SegmentInputCache:
    """Cache rolling MPEG-TS segments per session and evict stale entries."""

    def __init__(self, cache_dir: Path, *, ttl_sec: float = 3600.0, max_bytes: int = 4 * 1024**3) -> None:
        if not isfinite(ttl_sec) or ttl_sec <= 0 or max_bytes <= 0:
            raise ValueError("cache TTL and byte limit must be positive")
        self.cache_dir = cache_dir
        self.ttl_sec = ttl_sec
        self.max_bytes = max_bytes

    def session_segment_path(self, session_id: str, segment_index: int) -> Path:
        """Return the canonical local cache path for one session MPEG-TS segment."""
        if isinstance(segment_index, bool) or not isinstance(segment_index, int) or segment_index < 0:
            raise ValueError("segment_index must be a non-negative integer")
        sid = validate_uuid_str(session_id, "session_id")
        return self.cache_dir / sid / f"seg_{segment_index:05d}.ts"

    def has_cached_segment(self, session_id: str, segment_index: int) -> bool:
        """Check whether the segment is already staged locally without symlinks."""
        target = self.session_segment_path(session_id, segment_index)
        return not target.parent.is_symlink() and not target.is_symlink() and target.is_file()

    def ensure_cached_segment(
        self,
        s3_client: _SegmentDownloader,
        bucket: str,
        key: str,
        session_id: str,
        segment_index: int,
    ) -> Path:
        """Download a covering segment atomically if absent and refresh access time."""
        target = self.session_segment_path(session_id, segment_index)
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if target.parent.is_symlink():
            raise CutterError("session cache directory must not be a symbolic link")
        if not self.has_cached_segment(session_id, segment_index):
            with TemporaryDirectory(dir=target.parent) as scratch:
                partial = Path(scratch) / target.name
                s3_client.download_file(bucket, key, str(partial))
                partial.replace(target)
        os.utime(target)
        os.utime(target.parent)
        return target

    def cleanup_session(self, session_id: str) -> None:
        """Remove all cached segments for a finalized session."""
        sid = validate_uuid_str(session_id, "session_id")
        try:
            rmtree(self.cache_dir / sid)
        except FileNotFoundError:
            pass

    def sweep_stale(
        self,
        *,
        now: float | None = None,
        protect_session_id: str | None = None,
    ) -> int:
        """Evict expired or over-budget session caches and return count evicted."""
        if not self.cache_dir.exists():
            return 0
        protected = validate_uuid_str(protect_session_id, "protect_session_id") if protect_session_id else None
        cutoff = (time() if now is None else now) - self.ttl_sec
        entries: list[tuple[float, str, int]] = []
        total_bytes = 0

        for directory in self.cache_dir.iterdir():
            if directory.is_symlink() or not directory.is_dir():
                continue
            try:
                sid = validate_uuid_str(directory.name, "session_id")
            except ValueError:
                continue
            files = [p for p in directory.rglob("*") if not p.is_symlink() and p.is_file()]
            size = sum(p.stat().st_size for p in files)
            total_bytes += size
            if sid == protected:
                continue
            latest_mtime = max((p.stat().st_mtime for p in files), default=directory.stat().st_mtime)
            entries.append((latest_mtime, sid, size))

        evicted = 0
        for modified, sid, size in sorted(entries):
            if modified <= cutoff or total_bytes > self.max_bytes:
                self.cleanup_session(sid)
                total_bytes -= size
                evicted += 1
        return evicted


def sweep_stale_caches(
    cache: SegmentInputCache,
    *,
    now: float | None = None,
    protect_session_id: str | None = None,
) -> int:
    """Run a segment cache eviction pass."""
    return cache.sweep_stale(now=now, protect_session_id=protect_session_id)
