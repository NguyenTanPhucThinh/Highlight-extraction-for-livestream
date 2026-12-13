"""Deterministic normalization of chunk-local transcription intervals."""

from collections.abc import Sequence
from math import isclose, isfinite
from statistics import mean

from .contracts import TranscriptSegment, TranscriptWord


def _exceeds(elapsed: float, limit: float) -> bool:
    return elapsed > limit and not isclose(elapsed, limit, rel_tol=0.0, abs_tol=1e-9)


def normalize_segments(segments: Sequence[TranscriptSegment]) -> list[TranscriptSegment]:
    """Trim intersecting segment boundaries and keep aligned words within them."""
    result: list[TranscriptSegment] = []
    end_sec = 0.0
    for segment in sorted(segments, key=lambda item: item.start_sec):
        start_sec = max(end_sec, segment.start_sec)
        text = segment.text.strip()
        if not text or not isfinite(segment.end_sec) or segment.end_sec <= start_sec:
            continue
        words = [
            word.model_copy(update={"start_sec": max(start_sec, word.start_sec),
                                    "end_sec": min(segment.end_sec, word.end_sec)})
            for word in segment.words
            if max(start_sec, word.start_sec) < min(segment.end_sec, word.end_sec) and word.text.strip()
        ]
        result.append(segment.model_copy(update={"start_sec": start_sec, "text": text, "words": words}))
        end_sec = segment.end_sec
    return result


def group_words_into_segments(
    words: Sequence[TranscriptWord], *, max_gap_sec: float = 0.7, max_duration_sec: float = 12.0,
    max_words: int = 32, terminal_punctuation: tuple[str, ...] = (".", "?", "!"),
) -> list[TranscriptSegment]:
    """Group timestamped words on silence, sentence endings, or segment size limits."""
    if max_words < 1 or max_gap_sec < 0 or max_duration_sec <= 0:
        raise ValueError("grouping requires positive size limits and a non-negative gap")
    segments: list[TranscriptSegment] = []
    group: list[TranscriptWord] = []
    end_sec = 0.0

    def flush() -> None:
        confidence = [word.confidence for word in group if word.confidence is not None and isfinite(word.confidence)]
        segments.append(TranscriptSegment(
            start_sec=group[0].start_sec, end_sec=end_sec,
            text=" ".join(word.text.strip() for word in group),
            confidence=mean(confidence) if confidence else None, words=group.copy(),
        ))
        group.clear()

    for word in sorted(words, key=lambda item: item.start_sec):
        if not word.text.strip() or not isfinite(word.end_sec) or word.end_sec <= word.start_sec:
            continue
        if group and word.end_sec > end_sec and (
            _exceeds(word.start_sec - end_sec, max_gap_sec)
            or group[-1].text.strip().rstrip("\"')”’").endswith(terminal_punctuation)
            or _exceeds(word.end_sec - group[0].start_sec, max_duration_sec)
            or len(group) >= max_words
        ):
            flush()
        if not group:
            end_sec = word.end_sec
        else:
            end_sec = max(end_sec, word.end_sec)
        group.append(word)
    if group:
        flush()
    return normalize_segments(segments)
