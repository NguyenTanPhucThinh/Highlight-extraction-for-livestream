"""Align chunk-local transcripts and assign ownership at overlap seams."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace

from serving.common.stt import TranscriptSegment


@dataclass(frozen=True)
class GlobalTranscriptSegment:
    job_id: str
    chunk_index: int
    start_sec: float
    end_sec: float
    text: str
    confidence: float | None = None
    segment_index: int | None = None


@dataclass(frozen=True)
class ChunkTranscript:
    job_id: str
    chunk_index: int
    total_chunks: int
    is_last_chunk: bool
    chunk_start_sec: float
    chunk_end_sec: float
    overlap_sec: float
    segments: tuple[GlobalTranscriptSegment, ...] = ()
    failed: bool = False
    error_code: str | None = None
    error_message: str | None = None
    audio_minio_uri: str | None = None
    stt_latency_ms: int | None = None


def handoff_boundary_sec(chunk_start_sec: float, overlap_sec: float) -> float:
    return chunk_start_sec + overlap_sec / 2


def segment_order(segment: GlobalTranscriptSegment) -> tuple[float, float, int, str]:
    return segment.start_sec, segment.end_sec, segment.chunk_index, segment.text

def segment_midpoint_sec(segment: GlobalTranscriptSegment) -> float:
    return (segment.start_sec + segment.end_sec) / 2


def align_chunk_segments(
    job_id: str,
    chunk_index: int,
    chunk_start_sec: float,
    chunk_end_sec: float,
    segments: Sequence[TranscriptSegment],
) -> list[GlobalTranscriptSegment]:
    aligned = []
    for segment in segments:
        start = round(chunk_start_sec + segment.start_sec, 3)
        end = round(min(chunk_end_sec, chunk_start_sec + segment.end_sec), 3)
        text = segment.text.strip()
        if start < end and text:
            aligned.append(GlobalTranscriptSegment(job_id, chunk_index, start, end, text, segment.confidence))
    return sorted(aligned, key=segment_order)


def owned_segments(chunk: ChunkTranscript, upper: float) -> list[GlobalTranscriptSegment]:
    if chunk.failed:
        return []
    lower = handoff_boundary_sec(chunk.chunk_start_sec, chunk.overlap_sec)
    return [segment for segment in chunk.segments if lower <= segment_midpoint_sec(segment) < upper]


def deduplicate_chunk_pair(
    chunk: ChunkTranscript, *, next_chunk: ChunkTranscript | None = None,
) -> list[GlobalTranscriptSegment]:
    upper = (
        handoff_boundary_sec(next_chunk.chunk_start_sec, next_chunk.overlap_sec)
        if next_chunk and not next_chunk.failed else float("inf")
    )
    return sorted(owned_segments(chunk, upper), key=segment_order)


def merge_contiguous_chunks(
    chunks: Mapping[int, ChunkTranscript], *, start_segment_index: int = 0,
) -> tuple[list[GlobalTranscriptSegment], int]:
    segments: list[GlobalTranscriptSegment] = []
    chunk_index = 0
    while chunk_index in chunks:
        chunk = chunks[chunk_index]
        successor = None if chunk.is_last_chunk else chunks.get(chunk_index + 1)
        if not chunk.is_last_chunk and successor is None:
            break
        segments.extend(deduplicate_chunk_pair(chunk, next_chunk=successor))
        if chunk.is_last_chunk:
            break
        chunk_index += 1
    indexed = [
        replace(segment, segment_index=index)
        for index, segment in enumerate(sorted(segments, key=segment_order), start_segment_index)
    ]
    return indexed, start_segment_index + len(indexed)


def to_transcript_jsonl_line(segment: GlobalTranscriptSegment) -> str:
    return json.dumps({"start": segment.start_sec, "end": segment.end_sec, "text": segment.text}, ensure_ascii=False)
