"""Plan deterministic overlapping windows in source-video time."""

from dataclasses import dataclass
from math import isfinite


@dataclass(frozen=True)
class AudioChunkPlan:
    """The bounds and sequence metadata for one audio chunk."""

    chunk_index: int
    total_chunks: int
    is_last_chunk: bool
    chunk_start_sec: float
    chunk_end_sec: float
    overlap_sec: float


def plan_audio_chunks(
    duration_sec: float,
    chunk_sec: float = 30.0,
    overlap_sec: float = 5.0,
    min_tail_sec: float = 1.0,
) -> list[AudioChunkPlan]:
    """Cover the video with a fixed stride, absorbing a tiny uncovered tail."""
    if not all(map(isfinite, (duration_sec, chunk_sec, overlap_sec, min_tail_sec))):
        raise ValueError("chunk planning inputs must be finite")
    if duration_sec <= 0 or chunk_sec <= 0 or not 0 <= overlap_sec < chunk_sec or min_tail_sec < 0:
        raise ValueError("expected positive durations, 0 <= overlap < chunk duration, and a non-negative tail")

    stride = chunk_sec - overlap_sec
    windows: list[tuple[float, float]] = []
    start = 0.0
    while True:
        end = min(start + chunk_sec, duration_sec)
        if end == duration_sec or duration_sec - end < min_tail_sec:
            windows.append((start, duration_sec))
            break
        windows.append((start, end))
        next_start = len(windows) * stride
        if next_start <= start:
            raise ValueError("chunk stride is too small to advance at this duration")
        start = next_start

    count = len(windows)
    return [
        AudioChunkPlan(index, count, index == count - 1, start, end, overlap_sec if index else 0.0)
        for index, (start, end) in enumerate(windows)
    ]
