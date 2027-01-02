"""Deterministic normalization of chunk-local transcription intervals."""

import io
import wave
from collections.abc import Sequence
from itertools import accumulate
from math import isclose, isfinite
from statistics import mean

from .contracts import STTError, TranscriptSegment, TranscriptWord


def audio_duration_sec(audio: bytes) -> float | None:
    """Read duration from a WAV header or the FLAC STREAMINFO block."""
    if audio.startswith(b"fLaC") and len(audio) >= 42 and audio[4] & 0x7F == 0 and audio[5:8] == b"\0\0\x22":
        stream = int.from_bytes(audio[18:26], "big")
        sample_rate, samples = stream >> 44, stream & ((1 << 36) - 1)
        if sample_rate and samples:
            return samples / sample_rate
    if audio.startswith(b"RIFF"):
        try:
            with wave.open(io.BytesIO(audio), "rb") as reader:
                frames = reader.getnframes()
                if frames:
                    reader.setpos(frames - 1)
                    if len(reader.readframes(1)) == reader.getnchannels() * reader.getsampwidth():
                        return frames / reader.getframerate()
        except (wave.Error, EOFError):
            return None
    return None

def require_chunk_duration(audio: bytes, provider: str) -> float:
    """Reject audio whose chunk boundary cannot be determined safely."""
    duration = audio_duration_sec(audio)
    if duration is None:
        raise STTError("a WAV or FLAC chunk with a known positive duration is required", provider=provider)
    return duration


def _exceeds(elapsed: float, limit: float) -> bool:
    return elapsed > limit and not isclose(elapsed, limit, rel_tol=0.0, abs_tol=1e-9)


def _validate_interval(start: float, end: float, label: str) -> None:
    if not isfinite(start) or not isfinite(end) or start < 0.0 or end < start:
        raise ValueError(f"{label} has invalid timestamps")


def _clip_word_optional(word: TranscriptWord, start: float, end: float) -> TranscriptWord | None:
    _validate_interval(word.start_sec, word.end_sec, "word")
    clipped_start = max(start, word.start_sec)
    clipped_end = min(end, word.end_sec)
    if clipped_end <= clipped_start:
        return None
    return word.model_copy(update={"start_sec": clipped_start, "end_sec": clipped_end})


def normalize_segments(segments: Sequence[TranscriptSegment], *, duration: float) -> list[TranscriptSegment]:
    """Trim intersecting segment boundaries and keep aligned words within them."""
    if not isfinite(duration) or duration <= 0.0:
        raise ValueError("duration must be finite and positive")
    result: list[TranscriptSegment] = []
    end_sec = 0.0
    for segment in sorted(segments, key=lambda item: item.start_sec):
        _validate_interval(segment.start_sec, segment.end_sec, "segment")
        start_sec = max(end_sec, segment.start_sec)
        clipped_end = min(duration, segment.end_sec)
        if clipped_end <= start_sec:
            continue
        text = segment.text.strip()
        if not text:
            continue
        words: list[TranscriptWord] = []
        for word in segment.words:
            if not word.text.strip():
                continue
            clipped = _clip_word_optional(word, start_sec, clipped_end)
            if clipped is not None:
                words.append(clipped)
        result.append(segment.model_copy(update={"start_sec": start_sec, "end_sec": clipped_end,
                                                 "text": text, "words": words}))
        end_sec = clipped_end
    return result


def group_words_into_segments(
    words: Sequence[TranscriptWord], *, max_gap_sec: float = 0.7, max_duration_sec: float = 12.0,
    max_words: int = 32, terminal_punctuation: tuple[str, ...] = (".", "?", "!"), duration: float | None = None,
) -> list[TranscriptSegment]:
    """Group timestamped words on silence, sentence endings, or segment size limits."""
    if max_words < 1 or max_gap_sec < 0 or max_duration_sec <= 0:
        raise ValueError("grouping requires positive size limits and a non-negative gap")
    if duration is not None and (not isfinite(duration) or duration <= 0.0):
        raise ValueError("duration must be finite and positive")
    groups: list[list[TranscriptWord]] = []
    group: list[TranscriptWord] = []
    end_sec = 0.0

    for word in sorted(words, key=lambda item: item.start_sec):
        _validate_interval(word.start_sec, word.end_sec, "word")
        if not word.text.strip():
            continue
        if duration is not None:
            clipped = _clip_word_optional(word, 0.0, duration)
            if clipped is None:
                continue
            word = clipped
        if word.end_sec <= word.start_sec:
            continue
        if group and (
            _exceeds(word.start_sec - end_sec, max_gap_sec)
            or group[-1].text.strip().rstrip("\"')”’").endswith(terminal_punctuation)
            or _exceeds(word.end_sec - group[0].start_sec, max_duration_sec)
            or len(group) >= max_words
        ):
            groups.append(group)
            group = []
        if not group:
            end_sec = word.end_sec
        else:
            end_sec = max(end_sec, word.end_sec)
        group.append(word)
    if group:
        groups.append(group)

    # Reserve time for the earliest-ending word of every later group before trimming an overlap.
    deadlines = list(reversed(list(accumulate(
        (min(word.end_sec for word in group) for group in reversed(groups)), min,
    ))))
    segments: list[TranscriptSegment] = []
    previous_end = 0.0
    for index, group in enumerate(groups):
        start = max(previous_end, group[0].start_sec)
        end = max(word.end_sec for word in group)
        if index + 1 < len(groups) and end >= deadlines[index + 1]:
            next_start = groups[index + 1][0].start_sec
            latest_start = max(start, group[-1].start_sec)
            if next_start > latest_start:
                end = next_start
            else:
                end = latest_start + (deadlines[index + 1] - latest_start) / (len(groups) - index)
        if end <= start:
            continue
        aligned = [w for word in group if (w := _clip_word_optional(word, start, end)) is not None]
        confidence = [word.confidence for word in group if word.confidence is not None and isfinite(word.confidence)]
        segments.append(TranscriptSegment(
            start_sec=start, end_sec=end, text=" ".join(word.text.strip() for word in group),
            confidence=mean(confidence) if confidence else None, words=aligned,
        ))
        previous_end = end
    return segments
