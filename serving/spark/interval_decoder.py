"""Checkpointable transcript assembly, window scoring, and interval decoding."""

import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from serving.common.events import make_highlight_id
from serving.common.inference import HighlightPredictor, PredictRequest, PredictSegmentInput
from serving.model_service.schemas import ModelInferenceError, ModelLoadError

from .model_client import ModelClientError, validate_scores
from .transcript_merger import (
    ChunkTranscript,
    GlobalTranscriptSegment,
    deduplicate_chunk_pair,
    segment_midpoint_sec,
    segment_order,
)

_HIGHLIGHTS_PER_EVENT = 128


@dataclass(frozen=True)
class DecoderConfig:
    window_segments: int = 64
    window_stride: int = 32
    confidence_threshold: float = 0.50
    merge_gap_sec: float = 10.0
    min_duration_sec: float = 5.0
    chunk_overlap_sec: float = 5.0

    def __post_init__(self) -> None:
        if not 1 <= self.window_stride <= self.window_segments:
            raise ValueError("window stride must be positive and cannot exceed window size")
        if not 0 <= self.confidence_threshold <= 1 or min(
            self.merge_gap_sec, self.min_duration_sec, self.chunk_overlap_sec,
        ) < 0:
            raise ValueError("invalid decoder thresholds")


@dataclass(frozen=True)
class EmittedHighlight:
    highlight_id: str
    start_sec: float
    end_sec: float
    confidence: float
    label: str = "highlight"
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class HighlightBatchOutput:
    job_id: str
    batch_seq: int
    is_final_batch: bool
    finalized_until_sec: float
    total_highlights_emitted: int
    model_version: str
    highlights: tuple[EmittedHighlight, ...]
    new_segments: tuple[GlobalTranscriptSegment, ...]
    classified_chunks: tuple[int, ...]
    model_latency_ms: int = 0
    model_failed_chunks: tuple[int, ...] = ()


@dataclass
class _ScoredSegment:
    segment: GlobalTranscriptSegment
    total: float = 0
    count: int = 0
    failed: bool = False


@dataclass
class _Candidate:
    start_sec: float
    end_sec: float
    confidence_sum: float
    count: int = 1


@dataclass
class JobStreamState:
    job_id: str
    next_chunk: int = 0
    next_segment: int = 0
    next_window: int = 0
    batch_seq: int = 0
    total_highlights_emitted: int = 0
    finalized_until_sec: float = 0
    model_version: str = ""
    complete: bool = False
    chunks: dict[int, ChunkTranscript] = field(default_factory=dict)
    seam_tail: list[GlobalTranscriptSegment] = field(default_factory=list)
    segments: list[_ScoredSegment] = field(default_factory=list)
    candidates: list[_Candidate] = field(default_factory=list)
    pending_chunks: set[int] = field(default_factory=set)
    next_chunk_start: float = 0
    expires_at_ms: int = 0

    def _assemble(self, config: DecoderConfig) -> list[GlobalTranscriptSegment]:
        indexed: list[GlobalTranscriptSegment] = []
        while self.next_chunk in self.chunks:
            chunk = self.chunks[self.next_chunk]
            successor = None if chunk.is_last_chunk else self.chunks.get(self.next_chunk + 1)
            overlap_start = round(chunk.chunk_end_sec - config.chunk_overlap_sec, 3)
            owned = deduplicate_chunk_pair(chunk, next_chunk=successor)
            if successor:
                if successor.overlap_sec > config.chunk_overlap_sec or successor.chunk_start_sec < overlap_start:
                    raise ValueError("successor exceeds the configured chunk overlap")
                cutoff = successor.chunk_start_sec
            elif chunk.is_last_chunk:
                cutoff = float("inf")
            else:
                cutoff = min(
                    (segment.start_sec for segment in owned if segment_midpoint_sec(segment) >= overlap_start),
                    default=overlap_start,
                )
                cutoff = min(cutoff, overlap_start)
            ordered = sorted([*self.seam_tail, *owned], key=segment_order)
            self.seam_tail = []
            unresolved = []
            waiting_for_successor = not chunk.is_last_chunk and successor is None
            for segment in ordered:
                if segment.start_sec >= cutoff:
                    if waiting_for_successor and segment.chunk_index == chunk.chunk_index:
                        unresolved.append(segment)
                    else:
                        self.seam_tail.append(segment)
                    continue
                numbered = replace(segment, segment_index=self.next_segment)
                self.next_segment += 1
                indexed.append(numbered)
                self.segments.append(_ScoredSegment(numbered))
            if waiting_for_successor:
                self.chunks[self.next_chunk] = replace(chunk, segments=tuple(unresolved))
                break
            del self.chunks[self.next_chunk]
            self.next_chunk += 1
            if not chunk.failed:
                self.pending_chunks.add(chunk.chunk_index)
            self.complete = chunk.is_last_chunk
            if self.complete:
                self.next_chunk_start = chunk.chunk_end_sec
                self.chunks.clear()
                break
        return indexed

    def _score_window(
        self, window: list[_ScoredSegment], predictor: HighlightPredictor, failed_chunks: set[int],
    ) -> int:
        inputs = []
        for entry in window:
            segment = entry.segment
            if segment.segment_index is None:
                raise ValueError("inference segments must be indexed")
            inputs.append(PredictSegmentInput(
                segment_index=segment.segment_index, start_sec=segment.start_sec, end_sec=segment.end_sec,
                text=segment.text,
            ))
        request = PredictRequest(job_id=self.job_id, window_index=self.next_window, segments=inputs)
        self.next_window += 1
        try:
            result = predictor.predict_window(request)
            validate_scores(request, result)
        except (ModelClientError, ModelInferenceError, ModelLoadError):
            for entry in window:
                entry.failed = True
                if entry.segment.chunk_index in self.pending_chunks:
                    failed_chunks.add(entry.segment.chunk_index)
                    self.pending_chunks.remove(entry.segment.chunk_index)
            return 0
        self.model_version = result.model_version
        scores = {score.segment_index: score.score for score in result.segment_scores}
        for entry, segment in zip(window, inputs, strict=True):
            entry.total += scores[segment.segment_index]
            entry.count += 1
        return result.inference_latency_ms

    def _finalize_prefix(self, count: int, config: DecoderConfig) -> None:
        for entry in self.segments[:count]:
            segment = entry.segment
            self.finalized_until_sec = max(self.finalized_until_sec, segment.end_sec)
            score = entry.total / entry.count if entry.count else 0.0
            if entry.failed or not entry.count or score < config.confidence_threshold:
                continue
            previous = self.candidates[-1] if self.candidates else None
            if previous and round(segment.start_sec - previous.end_sec, 3) <= config.merge_gap_sec:
                previous.end_sec = max(previous.end_sec, segment.end_sec)
                previous.confidence_sum += score
                previous.count += 1
            else:
                self.candidates.append(_Candidate(segment.start_sec, segment.end_sec, score))
        del self.segments[:count]

    def _emit(self, config: DecoderConfig, *, final: bool = False) -> list[EmittedHighlight]:
        highlights = []
        waiting = []
        for candidate in self.candidates:
            if not final and round(self.finalized_until_sec - candidate.end_sec, 3) <= config.merge_gap_sec:
                waiting.append(candidate)
            elif round(candidate.end_sec - candidate.start_sec, 3) >= config.min_duration_sec:
                highlights.append(EmittedHighlight(
                    make_highlight_id(self.job_id, candidate.start_sec, candidate.end_sec),
                    candidate.start_sec, candidate.end_sec, candidate.confidence_sum / candidate.count,
                ))
        self.candidates = waiting
        self.total_highlights_emitted += len(highlights)
        return highlights

    def ingest_chunks(
        self, incoming_chunks: Sequence[ChunkTranscript], predictor: HighlightPredictor, config: DecoderConfig,
    ) -> list[HighlightBatchOutput]:
        if self.complete:
            return []
        for chunk in incoming_chunks:
            if chunk.job_id != self.job_id:
                raise ValueError("chunk does not belong to this job")
            if chunk.chunk_index >= self.next_chunk:
                self.chunks.setdefault(chunk.chunk_index, chunk)
        new_segments = self._assemble(config)
        latency_ms = 0
        failed_chunks: set[int] = set()
        highlights: list[EmittedHighlight] = []
        while len(self.segments) >= config.window_segments:
            latency_ms += self._score_window(self.segments[:config.window_segments], predictor, failed_chunks)
            self._finalize_prefix(config.window_stride, config)
            highlights.extend(self._emit(config))
        if self.complete:
            if any(not entry.count and not entry.failed for entry in self.segments):
                latency_ms += self._score_window(self.segments, predictor, failed_chunks)
            self._finalize_prefix(len(self.segments), config)
            self.finalized_until_sec = max(self.finalized_until_sec, self.next_chunk_start)
            highlights.extend(self._emit(config, final=True))
        retained = {entry.segment.chunk_index for entry in self.segments}
        retained.update(segment.chunk_index for segment in self.seam_tail)
        classified = self.pending_chunks - retained
        self.pending_chunks.difference_update(classified)
        if not (new_segments or classified or highlights or failed_chunks or self.complete):
            return []
        emitted_before = self.total_highlights_emitted - len(highlights)
        batches = []
        for start in range(0, max(1, len(highlights)), _HIGHLIGHTS_PER_EVENT):
            items = tuple(highlights[start:start + _HIGHLIGHTS_PER_EVENT])
            final = self.complete and start + len(items) == len(highlights)
            batches.append(HighlightBatchOutput(
                self.job_id, self.batch_seq, final, self.finalized_until_sec, emitted_before + start + len(items),
                self.model_version or predictor.model_version, items, tuple(new_segments) if not start else (),
                tuple(sorted(classified)) if not start else (), latency_ms if not start else 0,
                tuple(sorted(failed_chunks)) if not start else (),
            ))
            if items or final:
                self.batch_seq += 1
        return batches

    def to_json(self) -> str:
        payload = asdict(self)
        payload["pending_chunks"] = sorted(self.pending_chunks)
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    @classmethod
    def from_json(cls, payload: str) -> "JobStreamState":
        data = json.loads(payload)
        chunks = {}
        for index, chunk in data.pop("chunks").items():
            segments = tuple(GlobalTranscriptSegment(**segment) for segment in chunk.pop("segments"))
            chunks[int(index)] = ChunkTranscript(**chunk, segments=segments)
        scored = []
        for entry in data.pop("segments"):
            segment = GlobalTranscriptSegment(**entry.pop("segment"))
            scored.append(_ScoredSegment(segment=segment, **entry))
        data["seam_tail"] = [GlobalTranscriptSegment(**segment) for segment in data["seam_tail"]]
        data["candidates"] = [_Candidate(**candidate) for candidate in data["candidates"]]
        data["pending_chunks"] = set(data["pending_chunks"])
        return cls(**data, chunks=chunks, segments=scored)
