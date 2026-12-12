"""Video inspection and audio extraction via ffprobe and FFmpeg."""

import json
import subprocess
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any


class MediaError(ValueError):
    """The uploaded media cannot be processed."""


class MediaTimeoutError(MediaError):
    """Media processing exhausted its subprocess deadline and retry budget."""


@dataclass(frozen=True)
class MediaSubprocessPolicy:
    """Per-attempt deadlines and timeout retries for media subprocesses."""

    probe_timeout_sec: float = 60.0
    extract_timeout_sec: float = 120.0
    timeout_retries: int = 1

    def __post_init__(self) -> None:
        for deadline in (self.probe_timeout_sec, self.extract_timeout_sec):
            if not isfinite(deadline) or deadline <= 0:
                raise ValueError("media subprocess deadlines must be finite and positive")
        if self.timeout_retries < 0:
            raise ValueError("media timeout retries must be non-negative")


DEFAULT_MEDIA_POLICY = MediaSubprocessPolicy()


@dataclass(frozen=True)
class MediaProbeResult:
    """Duration and first audio stream metadata from a media probe."""

    duration_sec: float
    has_audio: bool
    audio_codec: str | None = None
    sample_rate_hz: int | None = None
    channels: int | None = None


def _optional_int(value: object) -> int | None:
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdecimal():
        return int(value)
    return None


def _run_media_command(
    command: list[str], operation: str, timeout: float, retries: int,
) -> subprocess.CompletedProcess[bytes]:
    for attempt in range(1, retries + 2):
        try:
            return subprocess.run(command, capture_output=True, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            if attempt > retries:
                raise MediaTimeoutError(f"{operation} timed out after {attempt} attempt(s).") from exc
    raise AssertionError("unreachable media retry loop")


def _probe(media_path: Path, policy: MediaSubprocessPolicy, *, count_frames: bool = False) -> dict[str, Any]:
    result = _run_media_command(
        ["ffprobe", "-v", "error", "-protocol_whitelist", "file", "-select_streams", "a:0",
         *(["-count_frames"] if count_frames else []), "-show_entries",
         "format=duration,format_name:stream=codec_name,sample_rate,channels,nb_read_frames",
         "-of", "json", str(media_path.resolve())],
        "ffprobe FLAC validation" if count_frames else "ffprobe media inspection",
        policy.probe_timeout_sec, policy.timeout_retries,
    )
    if result.returncode or (count_frames and result.stderr):
        raise MediaError("ffprobe could not read the uploaded media.")
    try:
        return json.loads(result.stdout)
    except ValueError as exc:
        raise MediaError("ffprobe returned unreadable media metadata.") from exc


def probe_media(media_path: Path, *, policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY) -> MediaProbeResult:
    """Read duration and audio metadata without decoding the whole video."""
    metadata = _probe(media_path, policy)
    try:
        duration = float(metadata["format"]["duration"])
    except (KeyError, TypeError, ValueError) as exc:
        raise MediaError("ffprobe could not determine the media duration.") from exc
    if not isfinite(duration) or duration <= 0:
        raise MediaError("The uploaded media must have a positive duration.")

    streams = metadata.get("streams", [])
    if not streams:
        return MediaProbeResult(duration_sec=duration, has_audio=False)
    audio = streams[0]
    return MediaProbeResult(
        duration_sec=duration,
        has_audio=True,
        audio_codec=audio.get("codec_name"),
        sample_rate_hz=_optional_int(audio.get("sample_rate")),
        channels=_optional_int(audio.get("channels")),
    )


def extract_audio_chunk(
    video_path: Path,
    output_path: Path,
    start_sec: float,
    end_sec: float,
    sample_rate_hz: int = 16000,
    *,
    policy: MediaSubprocessPolicy = DEFAULT_MEDIA_POLICY,
) -> Path:
    """Mix timestamp-aligned audio over bounded silence and validate the resulting FLAC."""
    if not isfinite(start_sec) or not isfinite(end_sec) or not 0 <= start_sec < end_sec:
        raise ValueError("expected finite, ordered chunk bounds")
    if sample_rate_hz <= 0:
        raise ValueError("sample_rate_hz must be positive")

    duration = end_sec - start_sec
    samples = max(1, round(duration * sample_rate_hz))
    silence = f"anullsrc=r={sample_rate_hz}:cl=mono:d={samples / sample_rate_hz:.9f}"
    filters = (
        f"[0:a:0]aformat=channel_layouts=mono,aresample={sample_rate_hz}:async=1:first_pts=0[source];"
        "[1:a:0][source]amix=inputs=2:duration=first:normalize=0[audio]"
    )
    result = _run_media_command(
        [
            "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-y", "-protocol_whitelist", "file",
            "-ss", f"{start_sec:.9f}", "-i", str(video_path.resolve()), "-f", "lavfi", "-i", silence,
            "-filter_complex", filters, "-map", "[audio]",
            "-ar", str(sample_rate_hz), "-ac", "1", "-c:a", "flac", "-f", "flac", str(output_path.resolve()),
        ],
        "FFmpeg audio extraction", policy.extract_timeout_sec, policy.timeout_retries,
    )
    if result.returncode:
        raise MediaError("FFmpeg could not extract audio from the uploaded media.")
    _validate_flac(output_path, duration, sample_rate_hz, policy)
    return output_path


def _validate_flac(
    output_path: Path, duration: float, sample_rate_hz: int, policy: MediaSubprocessPolicy,
) -> None:
    metadata = _probe(output_path, policy, count_frames=True)
    try:
        audio = metadata["streams"][0]
        media_format = metadata["format"]
        actual_duration = float(media_format["duration"])
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise MediaError("FFmpeg output has no readable FLAC audio.") from exc

    if (
        media_format.get("format_name") != "flac"
        or audio.get("codec_name") != "flac"
        or _optional_int(audio.get("sample_rate")) != sample_rate_hz
        or audio.get("channels") != 1
        or (_optional_int(audio.get("nb_read_frames")) or 0) <= 0
        or not isfinite(actual_duration)
        or actual_duration <= 0
        or abs(actual_duration - duration) > 1 / sample_rate_hz + 0.000001
    ):
        raise MediaError("FFmpeg output must be non-empty mono FLAC with the requested sample rate and duration.")
