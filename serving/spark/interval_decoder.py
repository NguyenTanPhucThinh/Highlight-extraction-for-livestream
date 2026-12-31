"""Checkpointed causal detection, exact expansion snapshots, and immutable finishing."""

from __future__ import annotations

import heapq
import json
import math
import os
import socket
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

from serving.common.config import Settings
from serving.common.events import (
    Frame5sSummary,
    FramesReadyEvent,
    HighlightItem,
    HighlightSeedEvent,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    SegmentMetadata,
    make_highlight_id,
    make_seed_id,
)
from serving.common.inference import ExpandRequest, Model2FrameInput, Model2PredictRequest
from serving.common.stt import TranscriptSegment

from .model_client import ModelServiceClient

CHAT_ZSCORE_FIELDS = (
    "comments_count", "sales_keywords_count", "likes_count", "gift_diamonds", "viewer_count",
    "shopping_events_count",
)
COUNT_FIELDS = (*CHAT_ZSCORE_FIELDS, "shares_count", "follows_count", "joins_count")
EVENTS_FEATURE_NAMES: tuple[str, ...] = (
    "comments_count",
    "likes_count",
    "shares_count",
    "follows_count",
    "gift_diamonds",
    "joins_count",
    "viewer_delta",
    "shopping_flag",
)
AUDIO_FEATURE_NAMES: tuple[str, ...] = (
    "db_mean",
    "db_max",
    "db_std",
    "f0_mean",
    "f0_std",
    "words_per_sec",
    "silence_ratio",
    "spectral_centroid_mean",
)


@dataclass(frozen=True)
class PipelineConfig:
    """The bounded reference algorithm parameters."""

    frame_sec: int = 5
    ctx_frames: int = 12
    seed_threshold: float = 0.50
    run_gap_frames: int = 2
    run_min_frames: int = 3
    run_max_frames: int = 12
    back_frames: int = 24
    ahead_frames: int = 36
    lookahead_sec: float = 195.0
    fallback_before_sec: float = 60.0
    fallback_after_sec: float = 120.0
    clip_min_duration_sec: float = 20.0
    clip_max_duration_sec: float = 300.0
    segment_join_timeout_sec: float = 30.0
    ring_buffer_margin_frames: int = 35
    embedding_dim: int = 768
    max_df_vocab_size: int = 8192

    @classmethod
    def from_settings(cls, settings: Settings) -> PipelineConfig:
        """Use shared settings without introducing another configuration surface."""
        return cls(
            frame_sec=settings.frame_sec, ctx_frames=settings.model2_ctx_frames,
            seed_threshold=settings.highlight_seed_threshold,
            run_gap_frames=settings.highlight_run_gap_frames, run_min_frames=settings.highlight_run_min_frames,
            run_max_frames=settings.highlight_run_max_frames,
            clip_min_duration_sec=settings.clip_min_duration_sec, clip_max_duration_sec=settings.clip_max_duration_sec,
            segment_join_timeout_sec=settings.segment_join_timeout_sec,
        )


@dataclass
class OnlineZScoreStats:
    """Welford population moments with causal, pre-observation normalization."""

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def observe(self, value: float) -> float:
        """Normalize using only prior observations, then incorporate this observation."""
        variance = self.m2 / self.count if self.count else 0.0
        score = (value - self.mean) / math.sqrt(variance) if variance > 0 else 0.0
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        self.m2 += delta * (value - self.mean)
        return score

    def observe_inclusive(self, value: float, *, warm: int = 0) -> float:
        """Incorporate observation 0..t, zeroing the initial warm-up frames and clipping to [-5, 5]."""
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        self.m2 += delta * (value - self.mean)
        if self.count <= warm:
            return 0.0
        sd = math.sqrt(max(self.m2 / self.count, 0.0))
        denom = 1.0 if sd < 1e-6 else sd
        return max(-5.0, min(5.0, (value - self.mean) / denom))


@dataclass(frozen=True)
class ResolvedSeedDecision:
    """Durable terminal seed decision restored from PostgreSQL on crash retry."""

    status: str
    highlight: HighlightItem | None = None
    batch_seq: int | None = None


@dataclass(frozen=True)
class RunSpan:
    """A closed positive burst, including short internal gaps."""

    run_start_frame: int
    run_end_frame: int
    seed_frame: int
    run_frame_count: int
    confidence: float


def _close_run(run: dict[str, Any] | None, shortest: int) -> RunSpan | None:
    if run is None:
        return None
    length = run["end"] - run["start"] + 1
    if length < shortest:
        return None
    return RunSpan(run["start"], run["end"], run["end"], length, run["score_sum"] / run["positives"])


def _advance_run(
    run: dict[str, Any] | None, frame_index: int, score: float, *, threshold: float,
    gap: int, shortest: int, longest: int,
) -> tuple[dict[str, Any] | None, list[RunSpan]]:
    closed = []
    if run is not None and (frame_index - run["end"] > gap + 1 or frame_index - run["start"] >= longest):
        span = _close_run(run, shortest)
        if span is not None:
            closed.append(span)
        run = None
    if score >= threshold:
        if run is None:
            run = {"start": frame_index, "end": frame_index, "score_sum": score, "positives": 1}
        else:
            run["end"] = frame_index
            run["score_sum"] += score
            run["positives"] += 1
        if frame_index - run["start"] + 1 == longest:
            span = _close_run(run, shortest)
            if span is not None:
                closed.append(span)
            run = None
    elif run is not None and frame_index - run["end"] > gap:
        span = _close_run(run, shortest)
        if span is not None:
            closed.append(span)
        run = None
    return run, closed


def group_runs_batch(
    scores: Sequence[float], *, threshold: float = 0.50, gap: int = 2, shortest: int = 3,
    longest: int = 12, start_frame_index: int = 0,
) -> list[RunSpan]:
    """The batch oracle and streaming reducer share exactly the same transition math."""
    if gap < 0 or shortest < 1 or longest < shortest or start_frame_index < 0:
        raise ValueError("invalid run grouping parameters")
    output = []
    run = None
    for frame_index, score in enumerate(scores, start_frame_index):
        run, closed = _advance_run(
            run, frame_index, score, threshold=threshold, gap=gap, shortest=shortest, longest=longest,
        )
        output.extend(closed)
    final = _close_run(run, shortest)
    if final is not None:
        output.append(final)
    return output


def tokenize_frame_grams(
    segments: Sequence[TranscriptSegment], frame_index: int, *, frame_sec: int = 5,
) -> set[str]:
    """Match the expander's half-open, uniform-word 20-second unigram/bigram window."""
    tokens = []
    for segment in segments:
        words = segment.text.lower().split()
        if not words or segment.end_sec <= segment.start_sec:
            continue
        width = (segment.end_sec - segment.start_sec) / len(words)
        tokens.extend(word for offset, word in enumerate(words)
                      if frame_index * frame_sec - 7.5 <= segment.start_sec + (offset + 0.5) * width
                      < frame_index * frame_sec + 12.5)
    return set(tokens) | {f"{left} {right}" for left, right in zip(tokens, tokens[1:], strict=False)}


@dataclass(frozen=True)
class TimelineFrameRecord:
    """One persisted 5-second frame without raw features."""

    session_id: str
    frame_index: int
    segment_index: int
    start_sec: float
    end_sec: float
    has_image: bool
    has_chat: bool
    frames_tar_uri: str
    frame_entry: str
    comments_count: int
    sales_keywords_count: int
    likes_count: int
    gift_diamonds: int
    shares_count: int
    follows_count: int
    joins_count: int
    viewer_count: int
    shopping_events_count: int
    model2_score: float
    is_positive: bool


@dataclass(frozen=True)
class SeedStatusUpdate:
    """Full seed row needed for idempotent insert or status transition."""

    seed_id: str
    session_id: str
    run_start_frame: int
    run_end_frame: int
    seed_frame: int
    seed_sec: float
    run_frame_count: int
    confidence: float
    model_version: str
    status: str


@dataclass(frozen=True)
class SegmentFeaturePayload:
    """Locally loaded immutable feature artifacts, never a broker payload."""

    frame_vectors: dict[int, tuple[bool, list[float] | None, bool]]
    transcript_segments: list[TranscriptSegment]
    audio_stats: dict[int, list[float]] = field(default_factory=dict)
    has_comment: dict[int, bool] = field(default_factory=dict)
    has_speech: dict[int, bool] = field(default_factory=dict)


@dataclass(frozen=True)
class StatefulStepOutput:
    """Replay-safe persistence and publication instructions for one session step."""

    session_id: str
    timeline_frames: list[TimelineFrameRecord] = field(default_factory=list)
    seed_events: list[HighlightSeedEvent] = field(default_factory=list)
    seed_updates: list[SeedStatusUpdate] = field(default_factory=list)
    highlights_ready_events: list[HighlightsReadyEvent] = field(default_factory=list)
    dlq_events: list[PipelineDlqEvent] = field(default_factory=list)
    metrics: list[dict[str, Any]] = field(default_factory=list)
    trace_events: list[dict[str, Any]] = field(default_factory=list)
    processed_segments: int = 0
    processed_minutes: float = 0.0
    duration_sec: float | None = None
    is_finalized: bool = False
    expected_clips: int | None = None


class SessionStreamState:
    """All mutable per-session counters belong to a single Spark checkpoint."""

    def __init__(self, session_id: str, config: PipelineConfig | None = None) -> None:
        self.session_id = session_id
        self.config = config or PipelineConfig()
        self.next_segment_index = 0
        self.segment_buffer: dict[int, dict[str, Any]] = {}
        self.img_sum = [0.0] * self.config.embedding_dim
        self.img_count = 0
        self.df_count: dict[str, int] = {}
        self.df_last_seen: dict[str, int] = {}
        self.df_frames = 0
        self.frame_grams: dict[int, list[str]] = {}
        self.online_zscore = {name: OnlineZScoreStats() for name in CHAT_ZSCORE_FIELDS}
        self.events_zscore = {name: OnlineZScoreStats() for name in EVENTS_FEATURE_NAMES}
        self.audio_zscore = {name: OnlineZScoreStats() for name in AUDIO_FEATURE_NAMES}
        self.last_viewer_count: int | None = None
        self.total_frames = 0
        self.open_run: dict[str, Any] | None = None
        self.pending_seeds: list[dict[str, Any]] = []
        self.hot_frames: dict[int, dict[str, Any]] = {}
        self.transcript_segments: list[TranscriptSegment] = []
        self.segment_refs: dict[int, dict[str, Any]] = {}
        self.last_emitted_end_sec = 0.0
        self.finalized_until_sec = 0.0
        self.total_highlights_emitted = 0
        self.batch_seq = 0
        self.is_finalized = False
        self.last_activity_ms = 0
        self.features_uri = ""

    def _drain_segments(self, now_ms: int) -> list[tuple[FramesReadyEvent | None, FramesReadyEvent | None]]:
        ready = []
        timeout = self.config.segment_join_timeout_sec * 1000
        while self.segment_buffer:
            entry = self.segment_buffer.get(self.next_segment_index)
            if entry is None:
                later = min(self.segment_buffer)
                if now_ms - min(value["first_seen_at_ms"] for value in self.segment_buffer.values()) < timeout:
                    break
                self.next_segment_index = later
                entry = self.segment_buffer[later]
            if not all(modality in entry for modality in ("stt", "encode")):
                if now_ms - entry["first_seen_at_ms"] < timeout:
                    break
            ready.append(tuple(FramesReadyEvent.model_validate(entry[modality]) if modality in entry else None
                               for modality in ("stt", "encode")))
            del self.segment_buffer[self.next_segment_index]
            self.next_segment_index += 1
        return ready

    def _add_seed(self, run: RunSpan, model_version: str, output: StatefulStepOutput) -> None:
        seed = HighlightSeedEvent(
            session_id=self.session_id, model_version=model_version,
            seed_id=make_seed_id(self.session_id, run.run_start_frame, run.seed_frame),
            seed_sec=run.seed_frame * self.config.frame_sec, **asdict(run),
        )
        self.pending_seeds.append({"event": seed.model_dump(mode="json"), "image_snapshot": None, "df_snapshot": None})
        output.seed_events.append(seed)
        self._seed_status(seed, "PENDING", output)

    @staticmethod
    def _seed_status(seed: HighlightSeedEvent, status: str, output: StatefulStepOutput) -> None:
        names = SeedStatusUpdate.__dataclass_fields__
        output.seed_updates.append(SeedStatusUpdate(
            **{name: getattr(seed, name) for name in names if name != "status"}, status=status,
        ))

    def _snapshot_images(self) -> None:
        for pending in self.pending_seeds:
            horizon = pending["event"]["seed_frame"] + self.config.ahead_frames + 1
            if pending["image_snapshot"] is None and self.total_frames == horizon:
                pending["image_snapshot"] = [value / self.img_count for value in self.img_sum] if self.img_count else []

    def _prune_df_vocab(self) -> None:
        limit = max(0, self.config.max_df_vocab_size)
        if len(self.df_count) <= limit:
            return
        active_grams = {gram for grams in self.frame_grams.values() for gram in grams}
        excess = len(self.df_count) - limit
        inactive = [
            (count, self.df_last_seen.get(gram, -1), gram)
            for gram, count in self.df_count.items()
            if gram not in active_grams
        ]
        for _, _, gram in heapq.nsmallest(min(excess, len(inactive)), inactive):
            del self.df_count[gram]
            self.df_last_seen.pop(gram, None)
        if len(self.df_count) > limit:
            remaining = [
                (count, self.df_last_seen.get(gram, -1), gram)
                for gram, count in self.df_count.items()
            ]
            for _, _, gram in heapq.nsmallest(len(self.df_count) - limit, remaining):
                del self.df_count[gram]
                self.df_last_seen.pop(gram, None)

    def _advance_df(self, *, final: bool = False) -> None:
        safe_count = self.total_frames if final else max(
            0, min(self.total_frames, math.floor((self.finalized_until_sec - 12.5) / self.config.frame_sec) + 1),
        )
        while self.df_frames < safe_count:
            grams = tokenize_frame_grams(self.transcript_segments, self.df_frames, frame_sec=self.config.frame_sec)
            self.frame_grams[self.df_frames] = sorted(grams)
            for token in grams:
                self.df_count[token] = self.df_count.get(token, 0) + 1
                self.df_last_seen[token] = self.df_frames
            self._prune_df_vocab()
            self.df_frames += 1
            for pending in self.pending_seeds:
                horizon = pending["event"]["seed_frame"] + self.config.ahead_frames + 1
                if self.df_frames == horizon and pending["df_snapshot"] is None:
                    pending["df_snapshot"] = self._local_df(pending["event"]["seed_frame"], horizon)

    def _local_df(self, seed_frame: int, end: int) -> dict[str, int]:
        first = max(0, seed_frame - self.config.back_frames - 9)
        vocabulary = {token for index in range(first, end) for token in self.frame_grams.get(index, [])}
        return {token: self.df_count.get(token, 0) for token in sorted(vocabulary)}

    def _resolve_seeds(
        self, model_client: ModelServiceClient, output: StatefulStepOutput, *, final: bool,
        resolved_seed_lookup: Callable[[str], ResolvedSeedDecision | None] | None = None,
    ) -> None:
        worker_id = os.getenv("WORKER_ID") or f"spark-{socket.gethostname()}-{os.getpid()}"
        while self.pending_seeds:
            pending = self.pending_seeds[0]
            seed = HighlightSeedEvent.model_validate(pending["event"])
            if not final and self.finalized_until_sec < seed.seed_sec + self.config.lookahead_sec:
                break
            self.pending_seeds.pop(0)
            seed_queued_iso = seed.emitted_at.isoformat() if seed.emitted_at is not None else None
            exp_started_at = datetime.now(UTC)
            existing = resolved_seed_lookup(seed.seed_id) if resolved_seed_lookup is not None else None
            if existing is not None:
                if existing.status == "EXPANDED" and existing.highlight is not None:
                    item = existing.highlight
                    self.last_emitted_end_sec = max(self.last_emitted_end_sec, item.end_sec)
                    self.total_highlights_emitted += 1
                    self._seed_status(seed, "EXPANDED", output)
                    self._emit_highlights([item], output, final=False, batch_seq=existing.batch_seq)
                    output.trace_events.append({
                        "session_id": self.session_id,
                        "entity_type": "seed",
                        "entity_id": seed.seed_id,
                        "stage": "expand_clip",
                        "service_name": "spark",
                        "worker_id": worker_id,
                        "status": "SUCCEEDED",
                        "queued_at": seed_queued_iso,
                        "started_at": exp_started_at.isoformat(),
                        "finished_at": datetime.now(UTC).isoformat(),
                        "processing_ms": 0,
                        "retry_count": 0,
                        "metadata_json": {
                            "seed_id": seed.seed_id,
                            "highlight_id": item.highlight_id,
                            "expansion_mode": item.expansion_mode,
                            "head_version": item.head_version,
                            "duration_sec": round(item.end_sec - item.start_sec, 3),
                            "recovered_from_db": True,
                        },
                    })
                    continue
                if existing.status in {"SKIPPED_COVERED", "DROPPED_SHORT"}:
                    self._seed_status(seed, existing.status, output)
                    output.trace_events.append({
                        "session_id": self.session_id,
                        "entity_type": "seed",
                        "entity_id": seed.seed_id,
                        "stage": "expand_clip",
                        "service_name": "spark",
                        "worker_id": worker_id,
                        "status": "SKIPPED",
                        "queued_at": seed_queued_iso,
                        "started_at": exp_started_at.isoformat(),
                        "finished_at": datetime.now(UTC).isoformat(),
                        "processing_ms": 0,
                        "retry_count": 0,
                        "metadata_json": {"seed_id": seed.seed_id, "reason": existing.status.lower()},
                    })
                    continue
            if seed.seed_sec < self.last_emitted_end_sec:
                self._seed_status(seed, "SKIPPED_COVERED", output)
                output.trace_events.append({
                    "session_id": self.session_id,
                    "entity_type": "seed",
                    "entity_id": seed.seed_id,
                    "stage": "expand_clip",
                    "service_name": "spark",
                    "worker_id": worker_id,
                    "status": "SKIPPED",
                    "queued_at": seed_queued_iso,
                    "started_at": exp_started_at.isoformat(),
                    "finished_at": datetime.now(UTC).isoformat(),
                    "processing_ms": 0,
                    "retry_count": 0,
                    "metadata_json": {
                        "seed_id": seed.seed_id,
                        "reason": "skipped_covered",
                        "seed_sec": seed.seed_sec,
                    },
                })
                continue
            horizon = min(self.total_frames, seed.seed_frame + self.config.ahead_frames + 1)
            image_snapshot = pending["image_snapshot"]
            if image_snapshot is None:
                image_snapshot = [value / self.img_count for value in self.img_sum] if self.img_count else []
            request = ExpandRequest(
                session_id=self.session_id, seed_frame=seed.seed_frame, available_frames=self.total_frames,
                total_frames=horizon, features_uri=self.features_uri, running_img_mean=image_snapshot or None,
                running_df_counts=pending["df_snapshot"] if pending["df_snapshot"] is not None else
                self._local_df(seed.seed_frame, horizon),
            )
            start = max(0.0, seed.seed_sec - self.config.fallback_before_sec)
            end = min(self.finalized_until_sec, seed.seed_sec + self.config.fallback_after_sec)
            mode, head_version = "fixed", "fixed-fallback"
            expand_latency_ms = 0
            expand_retry = int(getattr(model_client, "last_retry_count", 0) or 0)
            fallback_used = False
            try:
                expanded = model_client.expand(request)
                expand_latency_ms = int(expanded.inference_latency_ms)
                expand_retry = int(getattr(model_client, "last_retry_count", expand_retry) or 0)
                missing = sum(not self.hot_frames.get(index, {}).get("has_image", False)
                              for index in range(max(0, seed.seed_frame - self.config.back_frames), horizon))
                count = horizon - max(0, seed.seed_frame - self.config.back_frames)
                if count and missing / count <= 0.20:
                    start, end, mode = expanded.start_sec, expanded.end_sec, expanded.mode
                    head_version = expanded.head_version
                output.metrics.append({"stage": "expand_clip", "duration_ms": expanded.inference_latency_ms,
                                       "items_processed": 1})
            except Exception:
                fallback_used = True
                output.metrics.append({"stage": "expand_clip", "duration_ms": 0, "items_processed": 1})
            start = max(start, self.last_emitted_end_sec)
            end = min(end, start + self.config.clip_max_duration_sec, self.finalized_until_sec)
            if end - start < self.config.clip_min_duration_sec:
                self._seed_status(seed, "DROPPED_SHORT", output)
                output.trace_events.append({
                    "session_id": self.session_id,
                    "entity_type": "seed",
                    "entity_id": seed.seed_id,
                    "stage": "expand_clip",
                    "service_name": "spark",
                    "worker_id": worker_id,
                    "status": "SKIPPED",
                    "queued_at": seed_queued_iso,
                    "started_at": exp_started_at.isoformat(),
                    "finished_at": datetime.now(UTC).isoformat(),
                    "processing_ms": expand_latency_ms,
                    "retry_count": expand_retry,
                    "metadata_json": {
                        "seed_id": seed.seed_id,
                        "reason": "dropped_short",
                        "expansion_mode": mode,
                        "duration_sec": round(max(0.0, end - start), 3),
                        "fallback": fallback_used,
                    },
                })
                continue
            refs = [SegmentMetadata.model_validate(value) for _, value in sorted(self.segment_refs.items())
                    if value["actual_end_sec"] > start and value["actual_start_sec"] < end]
            snapshot = next((ref.active_shopping_snapshot for ref in refs
                             if ref.actual_start_sec <= start < ref.actual_end_sec), None)
            item = HighlightItem(
                highlight_id=make_highlight_id(self.session_id, start, end), source_seed_id=seed.seed_id,
                run_start_sec=seed.run_start_frame * self.config.frame_sec, seed_sec=seed.seed_sec,
                start_sec=start, end_sec=end, confidence=seed.confidence, expansion_mode=mode,
                head_version=head_version, active_shopping_snapshot_at_start=snapshot,
                segments=[HighlightSegmentRef(
                    segment_index=index, **{name: value[name] for name in (
                        "actual_start_sec", "actual_end_sec", "video_ts_uri", "frames_tar_uri",
                    )},
                ) for index, value in sorted(self.segment_refs.items())
                    if value["actual_end_sec"] > start and value["actual_start_sec"] < end],
            )
            self.last_emitted_end_sec = end
            self.total_highlights_emitted += 1
            self._seed_status(seed, "EXPANDED", output)
            self._emit_highlights([item], output, final=False)
            output.trace_events.append({
                "session_id": self.session_id,
                "entity_type": "seed",
                "entity_id": seed.seed_id,
                "stage": "expand_clip",
                "service_name": "spark",
                "worker_id": worker_id,
                "status": "SUCCEEDED",
                "queued_at": seed_queued_iso,
                "started_at": exp_started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "processing_ms": expand_latency_ms,
                "retry_count": expand_retry,
                "metadata_json": {
                    "seed_id": seed.seed_id,
                    "highlight_id": item.highlight_id,
                    "expansion_mode": item.expansion_mode,
                    "head_version": item.head_version,
                    "start_sec": item.start_sec,
                    "end_sec": item.end_sec,
                    "duration_sec": round(item.end_sec - item.start_sec, 3),
                    "fallback": fallback_used,
                },
            })

    def _emit_highlights(
        self, items: list[HighlightItem], output: StatefulStepOutput, *, final: bool, batch_seq: int | None = None,
    ) -> None:
        emit_seq = self.batch_seq if batch_seq is None else batch_seq
        output.highlights_ready_events.append(HighlightsReadyEvent(
            session_id=self.session_id, batch_seq=emit_seq, is_final_batch=final,
            finalized_until_sec=self.finalized_until_sec, total_highlights_emitted=self.total_highlights_emitted,
            highlights=items,
        ))
        self.batch_seq = max(self.batch_seq, emit_seq) + 1

    def _evict(self) -> None:
        active = [max(0, self.total_frames - 1)]
        if self.open_run is not None:
            active.append(self.open_run["start"])
        active.extend(pending["event"]["seed_frame"] for pending in self.pending_seeds)
        lower = max(0, min(active) - self.config.ring_buffer_margin_frames)
        self.hot_frames = {index: value for index, value in self.hot_frames.items() if index >= lower}
        self.frame_grams = {index: value for index, value in self.frame_grams.items() if index >= lower}
        self.segment_refs = {index: value for index, value in self.segment_refs.items()
                             if value["actual_end_sec"] > lower * self.config.frame_sec}
        self.transcript_segments = [segment for segment in self.transcript_segments
                                    if segment.end_sec >= lower * self.config.frame_sec - 7.5]

    def process_events(
        self, events: Sequence[FramesReadyEvent], *, model_client: ModelServiceClient,
        feature_loader: Callable[[FramesReadyEvent | None, FramesReadyEvent | None], SegmentFeaturePayload],
        now_ms: int,
        resolved_seed_lookup: Callable[[str], ResolvedSeedDecision | None] | None = None,
    ) -> StatefulStepOutput:
        """Join contiguous segments, score once, and advance all causal state sequentially."""
        output = StatefulStepOutput(self.session_id)
        if self.is_finalized:
            return output
        for event in events:
            if event.session_id != self.session_id:
                raise ValueError("cross-session feature event")
            if event.segment_index < self.next_segment_index:
                continue
            entry = self.segment_buffer.setdefault(event.segment_index, {"first_seen_at_ms": now_ms})
            entry.setdefault(event.modality, event.model_dump(mode="json"))
            self.last_activity_ms = now_ms
        joined = self._drain_segments(now_ms)
        staged = []
        final = False
        for speech, encoded in joined:
            event = speech if speech is not None else encoded
            if event is None:
                continue
            self.features_uri = event.features_uri
            payload = feature_loader(speech, encoded)
            self.transcript_segments.extend(payload.transcript_segments)
            self.segment_refs[event.segment_index] = event.segment_metadata.model_dump(mode="json")
            final = final or event.is_final_segment
            summaries = {frame.frame_index: frame for frame in event.segment_metadata.frames_5s}
            for index in sorted(event.frame_indices):
                frame = summaries.get(index, Frame5sSummary(frame_index=index, frame_entry=f"frame_{index:06d}.jpg"))
                present, vector, has_audio = payload.frame_vectors.get(index, (False, None, False))
                present = bool(present and encoded is not None and encoded.status == "OK")
                has_chat = frame.has_chat and event.segment_metadata.ws_status != "DEGRADED"
                counts_z = {name: self.online_zscore[name].observe(getattr(frame, name))
                            for name in CHAT_ZSCORE_FIELDS} if has_chat else {}
                if has_chat:
                    if frame.viewer_count > 0:
                        viewer_delta = (
                            float(frame.viewer_count - self.last_viewer_count)
                            if self.last_viewer_count is not None
                            else 0.0
                        )
                        self.last_viewer_count = frame.viewer_count
                    else:
                        viewer_delta = 0.0
                    raw_events = {
                        "comments_count": math.log1p(max(0, frame.comments_count)),
                        "likes_count": math.log1p(max(0, frame.likes_count)),
                        "shares_count": math.log1p(max(0, frame.shares_count)),
                        "follows_count": math.log1p(max(0, frame.follows_count)),
                        "gift_diamonds": math.log1p(max(0, frame.gift_diamonds)),
                        "joins_count": math.log1p(max(0, frame.joins_count)),
                        "viewer_delta": (
                            math.copysign(math.log1p(abs(viewer_delta)), viewer_delta)
                            if viewer_delta != 0.0
                            else 0.0
                        ),
                        "shopping_flag": 1.0 if frame.shopping_events_count > 0 else 0.0,
                    }
                    events_features_z = [
                        self.events_zscore[name].observe_inclusive(raw_events[name], warm=self.config.ctx_frames)
                        for name in EVENTS_FEATURE_NAMES
                    ]
                else:
                    events_features_z = [0.0] * len(EVENTS_FEATURE_NAMES)

                words = []
                for segment in payload.transcript_segments:
                    tokens = segment.text.split()
                    if not tokens or segment.end_sec <= segment.start_sec:
                        continue
                    width = (segment.end_sec - segment.start_sec) / len(tokens)
                    words.extend(token for offset, token in enumerate(tokens)
                                 if index * self.config.frame_sec <= segment.start_sec + (offset + 0.5) * width
                                 < (index + 1) * self.config.frame_sec)
                text = " ".join(words)
                stt_ok = speech is not None and speech.status == "OK"
                has_text = bool(stt_ok and payload.has_speech.get(index, True))
                if not has_chat:
                    has_comment = False
                elif index in payload.has_comment:
                    has_comment = bool(encoded is not None and encoded.status == "OK" and payload.has_comment[index])
                else:
                    has_comment = None
                if has_audio:
                    stats = payload.audio_stats.get(index, [0.0] * 7)
                    if len(stats) != 7:
                        stats = [0.0] * 7
                    words_per_sec = len(words) / self.config.frame_sec if stt_ok else 0.0
                    raw_audio = {
                        "db_mean": float(stats[0]),
                        "db_max": float(stats[1]),
                        "db_std": float(stats[2]),
                        "f0_mean": float(stats[3]),
                        "f0_std": float(stats[4]),
                        "words_per_sec": words_per_sec,
                        "silence_ratio": float(stats[5]),
                        "spectral_centroid_mean": float(stats[6]),
                    }
                    audio_features_z = [
                        self.audio_zscore[name].observe_inclusive(raw_audio[name], warm=self.config.ctx_frames)
                        for name in AUDIO_FEATURE_NAMES
                    ]
                else:
                    audio_features_z = [0.0] * len(AUDIO_FEATURE_NAMES)
                model_input = Model2FrameInput(
                    frame_index=index, has_image=present, has_audio=has_audio, has_text=has_text,
                    has_chat=has_chat, has_comment=has_comment, chat_counts_z=counts_z,
                    text=text if has_text else "",
                    audio_features_z=audio_features_z, events_features_z=events_features_z,
                )
                staged.append((event, frame, vector if present else None, model_input))
        if not staged:
            return output
        self.transcript_segments.sort(key=lambda segment: (segment.start_sec, segment.end_sec))
        context_limit = max(0, self.config.ctx_frames - 1)
        first_staged_index = staged[0][3].frame_index
        prior_indices = [idx for idx in sorted(self.hot_frames) if idx < first_staged_index][-context_limit:]
        context_frames = [
            Model2FrameInput.model_validate(self.hot_frames[idx]["model2_input"])
            for idx in prior_indices
            if "model2_input" in self.hot_frames[idx]
        ]
        worker_id = os.getenv("WORKER_ID") or f"spark-{socket.gethostname()}-{os.getpid()}"
        m2_queued_at = min((item[0].emitted_at for item in staged if item[0].emitted_at is not None), default=None)
        m2_started_at = datetime.now(UTC)
        predicted = model_client.predict_model2(Model2PredictRequest(
            session_id=self.session_id, features_uri=self.features_uri,
            context_frames=context_frames, frames=[item[3] for item in staged],
        ))
        m2_finished_at = datetime.now(UTC)
        expected = [item[3].frame_index for item in staged]
        if predicted.session_id != self.session_id or [item.frame_index for item in predicted.predictions] != expected:
            raise ValueError("model2 response does not match staged frames")
        output.metrics.append({"stage": "model2_predict", "duration_ms": predicted.inference_latency_ms,
                               "items_processed": len(staged)})
        output.trace_events.append({
            "session_id": self.session_id,
            "entity_type": "segment",
            "entity_id": str(staged[0][0].segment_index),
            "stage": "model2_predict",
            "service_name": "spark",
            "worker_id": worker_id,
            "status": "SUCCEEDED",
            "queued_at": m2_queued_at.isoformat() if m2_queued_at is not None else None,
            "started_at": m2_started_at.isoformat(),
            "finished_at": m2_finished_at.isoformat(),
            "processing_ms": int(predicted.inference_latency_ms),
            "retry_count": int(getattr(model_client, "last_retry_count", 0) or 0),
            "metadata_json": {
                "model_version": predicted.model_version,
                "frame_count": len(staged),
                "start_frame": expected[0],
                "end_frame": expected[-1],
                "segment_indices": sorted({item[0].segment_index for item in staged}),
            },
        })
        for (event, frame, vector, model_input), prediction in zip(staged, predicted.predictions, strict=True):
            index = frame.frame_index
            if index < self.total_frames:
                continue
            if vector is not None:
                if len(vector) != self.config.embedding_dim or not all(math.isfinite(value) for value in vector):
                    raise ValueError("invalid image embedding")
                self.img_sum = [left + right for left, right in zip(self.img_sum, vector, strict=True)]
                self.img_count += 1
            self.total_frames = index + 1
            self.finalized_until_sec = min((index + 1) * self.config.frame_sec, event.segment_metadata.actual_end_sec)
            self.hot_frames[index] = {
                "has_image": model_input.has_image,
                "model2_input": model_input.model_dump(mode="json"),
            }
            self.open_run, closed = _advance_run(
                self.open_run, index, prediction.score, threshold=self.config.seed_threshold,
                gap=self.config.run_gap_frames, shortest=self.config.run_min_frames, longest=self.config.run_max_frames,
            )
            for run in closed:
                self._add_seed(run, predicted.model_version, output)
            self._snapshot_images()
            self._advance_df()
            self._resolve_seeds(model_client, output, final=False, resolved_seed_lookup=resolved_seed_lookup)
            output.timeline_frames.append(TimelineFrameRecord(
                session_id=self.session_id, frame_index=index, segment_index=event.segment_index,
                start_sec=index * self.config.frame_sec, end_sec=self.finalized_until_sec,
                has_image=model_input.has_image, has_chat=model_input.has_chat,
                frames_tar_uri=event.segment_metadata.frames_tar_uri, frame_entry=frame.frame_entry,
                **{name: getattr(frame, name) if model_input.has_chat else 0 for name in COUNT_FIELDS},
                model2_score=prediction.score, is_positive=prediction.score >= self.config.seed_threshold,
            ))
            self._evict()
        if final:
            run = _close_run(self.open_run, self.config.run_min_frames)
            self.open_run = None
            if run is not None:
                self._add_seed(run, predicted.model_version, output)
            self._advance_df(final=True)
            self._resolve_seeds(model_client, output, final=True, resolved_seed_lookup=resolved_seed_lookup)
            self.is_finalized = True
            self._emit_highlights([], output, final=True)
        self._evict()
        return replace(
            output, processed_segments=len(joined), processed_minutes=self.finalized_until_sec / 60,
            duration_sec=self.finalized_until_sec if final else None, is_finalized=self.is_finalized,
            expected_clips=self.total_highlights_emitted if final else None,
        )

    def next_timeout_ms(
        self, now_ms: int, *, completed_ttl_sec: int = 3600, stalled_ttl_sec: int = 86400,
    ) -> int:
        """Return a positive relative timeout, prioritizing the oldest join deadline."""
        ttl = completed_ttl_sec if self.is_finalized else stalled_ttl_sec
        deadline = self.last_activity_ms + ttl * 1000
        if self.segment_buffer:
            deadline = min(deadline, min(value["first_seen_at_ms"] for value in self.segment_buffer.values())
                           + int(self.config.segment_join_timeout_sec * 1000))
        return max(1, deadline - now_ms)

    def to_json(self) -> str:
        """Serialize every mutable counter, pending modality, and exact snapshot."""
        values = dict(vars(self))
        values["config"] = asdict(self.config)
        values["online_zscore"] = {name: asdict(stats) for name, stats in self.online_zscore.items()}
        values["events_zscore"] = {name: asdict(stats) for name, stats in self.events_zscore.items()}
        values["audio_zscore"] = {name: asdict(stats) for name, stats in self.audio_zscore.items()}
        values["transcript_segments"] = [segment.model_dump(mode="json") for segment in self.transcript_segments]
        return json.dumps(values, separators=(",", ":"), allow_nan=False)

    @classmethod
    def from_json(cls, payload: str, config: PipelineConfig | None = None) -> SessionStreamState:
        """Restore a checkpoint without replaying any mutable statistics."""
        values = json.loads(payload)
        saved_config = PipelineConfig(**values.pop("config"))
        instance = cls(values["session_id"], config or saved_config)
        for name in ("segment_buffer", "hot_frames", "segment_refs", "frame_grams"):
            values[name] = {int(index): value for index, value in values[name].items()}
        values["online_zscore"] = {name: OnlineZScoreStats(**stats) for name, stats in values["online_zscore"].items()}
        if "events_zscore" in values:
            values["events_zscore"] = {
                name: OnlineZScoreStats(**stats) for name, stats in values["events_zscore"].items()
            }
        else:
            values["events_zscore"] = {name: OnlineZScoreStats() for name in EVENTS_FEATURE_NAMES}
        if "audio_zscore" in values:
            values["audio_zscore"] = {
                name: OnlineZScoreStats(**stats) for name, stats in values["audio_zscore"].items()
            }
        else:
            values["audio_zscore"] = {name: OnlineZScoreStats() for name in AUDIO_FEATURE_NAMES}
        values.setdefault("last_viewer_count", None)
        values["transcript_segments"] = [TranscriptSegment.model_validate(segment)
                                         for segment in values["transcript_segments"]]
        if "df_last_seen" not in values:
            values["df_last_seen"] = {gram: int(values.get("df_frames", 0)) for gram in values.get("df_count", {})}
        instance.__dict__.update(values)
        return instance
