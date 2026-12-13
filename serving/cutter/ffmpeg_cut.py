"""Zero-edit clip extraction and reusable local source caching."""

import json
import os
import shutil
import subprocess
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter, time
from typing import Literal, Protocol

from serving.common.storage import validate_uuid_str

CutMode = Literal["stream_copy", "accurate_reencode"]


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


def clamp_interval(
    start_sec: float, end_sec: float, video_duration_sec: float | None = None, *, min_duration_sec: float = 0.5,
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


def _input_command(input_source: str, start_sec: float, end_sec: float, source_timestamps: bool) -> list[str]:
    return [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-xerror", "-y",
        *(["-copyts", "-start_at_zero"] if source_timestamps else []),
        "-ss", f"{start_sec:.6f}", "-to", f"{end_sec:.6f}", "-i", input_source,
    ]


def build_stream_copy_command(
    input_source: str, output_path: Path, start_sec: float, end_sec: float, *, source_timestamps: bool = False,
) -> list[str]:
    """Build the primary stream-copy command."""
    return [
        *_input_command(input_source, start_sec, end_sec, source_timestamps), "-c", "copy",
        *(["-avoid_negative_ts", "disabled"] if source_timestamps else
          ["-avoid_negative_ts", "make_zero", "-movflags", "+faststart"]), str(output_path),
    ]


def build_accurate_reencode_command(
    input_source: str, output_path: Path, start_sec: float, end_sec: float, *, source_timestamps: bool = False,
) -> list[str]:
    """Build the accurate-seek command using only codec settings."""
    return [
        *_input_command(input_source, start_sec, end_sec, source_timestamps),
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-c:a", "aac",
        *(["-avoid_negative_ts", "disabled"] if source_timestamps else ["-movflags", "+faststart"]), str(output_path),
    ]


def _run_command(
    command: list[str], operation: str, timeout: float, retries: int, error_type: type[CutterError],
) -> bytes:
    for attempt in range(1, retries + 2):
        try:
            result = subprocess.run(command, capture_output=True, check=False, timeout=timeout)
        except subprocess.TimeoutExpired:
            if attempt > retries:
                raise CutTimeoutError(f"{operation} timed out after {attempt} attempt(s)") from None
        else:
            if result.returncode:
                raise error_type(f"{operation} failed (exit {result.returncode})")
            return result.stdout
    raise AssertionError("unreachable media retry loop")


def _probe_clip(clip_path: Path, policy: CutSubprocessPolicy) -> tuple[ClipProbeResult, float, float]:
    output = _run_command(
        [
            "ffprobe", "-v", "error", "-show_entries",
            "format=duration,start_time:stream=codec_type,nb_frames,start_time,duration:stream_disposition=attached_pic",
            "-of", "json", str(clip_path),
        ],
        "ffprobe", policy.probe_timeout_sec, policy.timeout_retries, MediaProbeError,
    )
    try:
        data = json.loads(output)
        duration = float(data["format"]["duration"])
        start = float(data["format"].get("start_time", 0))
        streams = data["streams"]
        video = next(
            stream for stream in streams if stream["codec_type"] == "video" and stream.get("nb_frames") != "0"
            and not stream.get("disposition", {}).get("attached_pic")
        )
        video_start, video_duration = float(video["start_time"]), float(video["duration"])
        has_audio = any(stream["codec_type"] == "audio" for stream in streams)
    except (ValueError, KeyError, TypeError, AttributeError, StopIteration):
        raise MediaProbeError("ffprobe did not return valid clip metadata") from None
    if not all(isfinite(value) for value in (duration, start, video_start, video_duration)) or min(
        duration, video_duration,
    ) <= 0:
        raise MediaProbeError("clip has no playable video or valid duration")
    return ClipProbeResult(duration, start, True, has_audio), video_start, video_duration


def probe_clip(clip_path: Path, policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY) -> ClipProbeResult:
    """Read timing and confirm that the output has a nonempty video stream."""
    return _probe_clip(clip_path, policy)[0]


def cut_clip(
    input_source: str,
    output_path: Path,
    start_sec: float,
    end_sec: float,
    *,
    mode: CutMode = "stream_copy",
    max_keyframe_snap_sec: float = 2.0,
    allow_fallback: bool = True,
    policy: CutSubprocessPolicy = DEFAULT_CUT_POLICY,
) -> CutResult:
    """Cut and probe an MP4, retrying with accurate seek if the copy drifts too far."""
    if not isfinite(start_sec) or not isfinite(end_sec) or not 0 <= start_sec < end_sec:
        raise CutterError("clip bounds must be finite, nonnegative and ordered")
    if not isfinite(max_keyframe_snap_sec) or max_keyframe_snap_sec < 0:
        raise ValueError("keyframe tolerance must be finite and nonnegative")

    started = perf_counter()
    requested_duration = end_sec - start_sec

    def run(command: list[str], operation: str) -> None:
        _run_command(
            command, operation, policy.cut_timeout_sec, policy.timeout_retries, CutterError,
        )

    with TemporaryDirectory(dir=output_path.parent) as scratch:
        source_timed = Path(scratch) / "source-timed.mp4"
        normalized = Path(scratch) / "clip.mp4"

        def extract(cut_mode: CutMode) -> tuple[float, float, ClipProbeResult]:
            builder = build_stream_copy_command if cut_mode == "stream_copy" else build_accurate_reencode_command
            run(builder(input_source, source_timed, start_sec, end_sec, source_timestamps=True), "FFmpeg cut")
            _, video_start, video_duration = _probe_clip(source_timed, policy)
            run([
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-xerror", "-y", "-i", str(source_timed),
                "-map", "0", "-c", "copy", "-avoid_negative_ts", "make_zero", "-movflags", "+faststart",
                str(normalized),
            ], "FFmpeg clip mux")
            probe, _, normalized_duration = _probe_clip(normalized, policy)
            if abs(normalized_duration - video_duration) > 0.002:
                raise MediaProbeError("normalization changed the verified video duration")
            return video_start, video_duration, probe

        def boundary_drift(start: float, duration: float, probe: ClipProbeResult) -> float:
            return max(
                abs(start - start_sec), abs(start + duration - end_sec),
                abs(duration - requested_duration), abs(probe.duration_sec - requested_duration),
            )

        drift = 0.0
        if mode == "stream_copy":
            try:
                actual_start, actual_duration, probe = extract(mode)
                drift = boundary_drift(actual_start, actual_duration, probe)
                if drift > max_keyframe_snap_sec:
                    raise MediaProbeError("stream-copy clip bounds differ from the requested interval")
            except MediaProbeError:
                if not allow_fallback:
                    raise
                mode = "accurate_reencode"
        if mode == "accurate_reencode":
            actual_start, actual_duration, probe = extract(mode)
            if boundary_drift(actual_start, actual_duration, probe) > 0.25:
                raise MediaProbeError("accurate-seek clip bounds differ from the requested interval")
        normalized.replace(output_path)

    return CutResult(
        output_path, mode, actual_start, actual_start + actual_duration, probe.duration_sec,
        output_path.stat().st_size, round((perf_counter() - started) * 1000), drift,
    )


class _VideoDownloader(Protocol):
    def download_file(self, Bucket: str, Key: str, Filename: str) -> None: ...


class VideoInputCache:
    """Cache one atomically downloaded source per job and evict inactive entries."""

    def __init__(self, cache_dir: Path, *, ttl_sec: float = 3600.0, max_bytes: int = 4 * 1024**3) -> None:
        if not isfinite(ttl_sec) or ttl_sec <= 0 or max_bytes <= 0:
            raise ValueError("cache TTL and byte limit must be positive")
        self.cache_dir = cache_dir
        self.ttl_sec = ttl_sec
        self.max_bytes = max_bytes

    def job_video_path(self, job_id: str) -> Path:
        """Return the canonical cache path for this job."""
        return self.cache_dir / validate_uuid_str(job_id, "job_id") / "video.mp4"

    def has_cached_video(self, job_id: str) -> bool:
        """Check that a completed download is available."""
        target = self.job_video_path(job_id)
        return not target.parent.is_symlink() and not target.is_symlink() and target.is_file()

    def ensure_cached_video(self, s3_client: _VideoDownloader, bucket: str, key: str, job_id: str) -> Path:
        """Download into private scratch space, atomically install, and refresh recency."""
        target = self.job_video_path(job_id)
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if target.parent.is_symlink():
            raise CutterError("job cache directory must not be a symbolic link")
        if not self.has_cached_video(job_id):
            with TemporaryDirectory(dir=target.parent) as scratch:
                partial = Path(scratch) / target.name
                s3_client.download_file(bucket, key, str(partial))
                partial.replace(target)
        os.utime(target.parent)
        return target

    def cleanup_job(self, job_id: str) -> None:
        """Remove the job cache and any interrupted download files."""
        try:
            shutil.rmtree(self.job_video_path(job_id).parent)
        except FileNotFoundError:
            pass

    def sweep_stale(self, *, active_job_ids: set[str] | None = None, now: float | None = None) -> list[str]:
        """Evict expired entries, then least recently used entries above the byte limit."""
        if not self.cache_dir.exists():
            return []
        cutoff = (time() if now is None else now) - self.ttl_sec
        active = active_job_ids or set()
        entries: list[tuple[float, str, int]] = []
        total_bytes = 0
        for directory in self.cache_dir.iterdir():
            if directory.is_symlink() or not directory.is_dir():
                continue
            try:
                job_id = validate_uuid_str(directory.name, "job_id")
            except ValueError:
                continue
            size = sum(path.stat().st_size for path in directory.rglob("*") if not path.is_symlink() and path.is_file())
            total_bytes += size
            if job_id not in active:
                entries.append((directory.stat().st_mtime, job_id, size))

        removed = []
        for modified, job_id, size in sorted(entries):
            if modified <= cutoff or total_bytes > self.max_bytes:
                self.cleanup_job(job_id)
                total_bytes -= size
                removed.append(job_id)
        return removed


def sweep_stale_caches(
    cache: VideoInputCache, *, active_job_ids: set[str] | None = None, now: float | None = None,
) -> list[str]:
    """Run a cache eviction pass."""
    return cache.sweep_stale(active_job_ids=active_job_ids, now=now)
