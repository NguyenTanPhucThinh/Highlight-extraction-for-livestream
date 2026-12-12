"""Video inspection and audio extraction via ffprobe and FFmpeg."""

import json
import subprocess
from dataclasses import dataclass
from math import isfinite
from pathlib import Path


class MediaError(ValueError):
    """The uploaded media cannot be processed."""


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


def probe_media(media_path: Path) -> MediaProbeResult:
    """Read duration and audio metadata without decoding the whole video."""
    result = subprocess.run(
        [
            "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-select_streams", "a:0",
            "-show_entries", "format=duration:stream=codec_name,sample_rate,channels",
            "-of", "json", str(media_path.resolve()),
        ],
        capture_output=True, check=False, timeout=60,
    )
    if result.returncode:
        raise MediaError("ffprobe could not read the uploaded media.")
    try:
        metadata = json.loads(result.stdout)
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
) -> Path:
    """Decode the requested interval into a mono FLAC file."""
    if not isfinite(start_sec) or not isfinite(end_sec) or not 0 <= start_sec < end_sec:
        raise ValueError("expected finite, ordered chunk bounds")
    if sample_rate_hz <= 0:
        raise ValueError("sample_rate_hz must be positive")

    result = subprocess.run(
        [
            "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-y", "-protocol_whitelist", "file",
            "-ss", f"{start_sec:.9f}",
            "-i", str(video_path.resolve()), "-t", f"{end_sec - start_sec:.9f}", "-map", "0:a:0",
            "-ar", str(sample_rate_hz), "-ac", "1", "-c:a", "flac", "-f", "flac", str(output_path.resolve()),
        ],
        capture_output=True, check=False, timeout=120,
    )
    if result.returncode:
        raise MediaError("FFmpeg could not extract audio from the uploaded media.")
    return output_path
