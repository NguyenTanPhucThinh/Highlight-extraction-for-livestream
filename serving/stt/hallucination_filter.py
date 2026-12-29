"""Deterministic transcript hygiene and overlapped-segment ownership."""

import json
import re
import unicodedata
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from math import inf

from serving.common.stt import TranscriptSegment


@dataclass(frozen=True)
class HallucinationFilterConfig:
    """Shared provider-independent text rejection policy."""

    enabled: bool = True
    max_repeat: int = 3
    blocklist: tuple[str, ...] = ("dang ky kenh", "la la school", "cam on cac ban da xem")

    def __post_init__(self) -> None:
        if self.max_repeat < 1:
            raise ValueError("max_repeat must be positive")


@dataclass(frozen=True)
class HallucinationFilterResult:
    """Surviving transcripts and non-overlapping rejection counters."""

    segments: list[TranscriptSegment]
    dropped_count: int
    dropped_by_reason: dict[str, int]


def _fold(text: str) -> str:
    text = unicodedata.normalize("NFD", text.lower().replace("đ", "d").replace("Đ", "d"))
    return " ".join(re.findall(r"[^\W_]+", "".join(
        character for character in text if unicodedata.category(character) != "Mn"
    )))


def _repeats(tokens: list[str], threshold: int) -> bool:
    for width in range(1, len(tokens) // threshold + 1):
        for start in range(len(tokens) - width * threshold + 1):
            phrase = tokens[start:start + width]
            if all(tokens[start + repeat * width:start + (repeat + 1) * width] == phrase
                   for repeat in range(1, threshold)):
                return True
    return False


def filter_hallucinated_segments(
    segments: Sequence[TranscriptSegment], config: HallucinationFilterConfig | None = None,
) -> HallucinationFilterResult:
    """Remove empty text, contiguous n-gram loops, and folded boilerplate."""
    config = config or HallucinationFilterConfig()
    kept: list[TranscriptSegment] = []
    counts: Counter[str] = Counter()
    blocked = tuple(phrase for text in config.blocklist if (phrase := _fold(text)))
    for segment in segments:
        folded = _fold(segment.text)
        reason = None
        if config.enabled:
            if not folded:
                reason = "empty_or_punctuation"
            elif _repeats(folded.split(), config.max_repeat):
                reason = "repetitive_loop"
            elif any(f" {phrase} " in f" {folded} " for phrase in blocked):
                reason = "blocklist"
        if reason is None:
            kept.append(segment)
        else:
            counts[reason] += 1
    return HallucinationFilterResult(kept, sum(counts.values()), dict(counts))


def prepare_segment_transcripts(
    segments: Sequence[TranscriptSegment], *, segment_index: int, audio_start_sec: float,
    actual_start_sec: float, actual_end_sec: float, audio_overlap_sec: float = 2.0,
    is_final_segment: bool = False, filter_config: HallucinationFilterConfig | None = None,
) -> HallucinationFilterResult:
    """Filter, shift local timestamps, then assign midpoint seam ownership."""
    if segment_index < 0 or audio_start_sec < 0 or audio_overlap_sec < 0 or actual_end_sec <= actual_start_sec:
        raise ValueError("invalid segment bounds")
    result = filter_hallucinated_segments(segments, filter_config)
    lower = 0.0 if segment_index == 0 else actual_start_sec - audio_overlap_sec / 2
    upper = inf if is_final_segment else actual_end_sec - audio_overlap_sec / 2
    shifted = []
    for segment in result.segments:
        midpoint = audio_start_sec + (segment.start_sec + segment.end_sec) / 2
        if lower <= midpoint < upper:
            shifted.append(segment.model_copy(update={
                "start_sec": segment.start_sec + audio_start_sec,
                "end_sec": segment.end_sec + audio_start_sec,
                "words": [word.model_copy(update={
                    "start_sec": word.start_sec + audio_start_sec, "end_sec": word.end_sec + audio_start_sec,
                }) for word in segment.words],
            }))
    return HallucinationFilterResult(shifted, result.dropped_count, result.dropped_by_reason)


def serialize_segments_jsonl(segments: Sequence[TranscriptSegment]) -> str:
    """Serialize only the locked global transcript storage fields."""
    return "".join(json.dumps(segment.model_dump(include={"start_sec", "end_sec", "text"}),
                              ensure_ascii=False) + "\n" for segment in segments)
