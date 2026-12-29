"""Immutable transcript artifacts and shared overlap ownership for one segment."""

from dataclasses import dataclass
from typing import Any

from botocore.exceptions import ClientError

from serving.common.config import Settings
from serving.common.events import MediaSegmentEvent
from serving.common.storage import build_s3_uri, features_segments_jsonl_key, parse_s3_uri
from serving.common.stt import STTProvider, STTRequest, TranscriptSegment
from serving.model_service.encoders import read_object
from serving.stt.hallucination_filter import (
    HallucinationFilterConfig,
    prepare_segment_transcripts,
    serialize_segments_jsonl,
)


@dataclass(frozen=True)
class SttSegmentResult:
    """The durable globally timestamped transcript result."""

    artifact_uri: str
    segments: list[TranscriptSegment]
    latency_ms: int
    dropped_count: int
    has_text: bool


def transcribe_media_segment(
    event: MediaSegmentEvent, *, settings: Settings, stt_provider: STTProvider, s3_client: Any,
) -> SttSegmentResult:
    """Transcribe, filter, deduplicate overlap, and conditionally create the artifact."""
    key = features_segments_jsonl_key(event.session_id, event.segment_index)
    artifact_uri = build_s3_uri(settings.minio_bucket, key)
    try:
        existing = read_object(s3_client, settings.minio_bucket, key)
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey", "NotFound"}:
            raise
    else:
        segments = [TranscriptSegment.model_validate_json(line) for line in existing.splitlines() if line.strip()]
        return SttSegmentResult(artifact_uri, segments, 0, 0, bool(segments))
    bucket, source_key = parse_s3_uri(event.audio_flac_uri)
    response = stt_provider.transcribe(STTRequest(
        session_id=event.session_id, segment_index=event.segment_index,
        audio_bytes=read_object(s3_client, bucket, source_key), language=settings.stt_language,
    ))
    prepared = prepare_segment_transcripts(
        response.segments, segment_index=event.segment_index, audio_start_sec=event.audio_start_sec,
        actual_start_sec=event.actual_start_sec, actual_end_sec=event.actual_end_sec,
        audio_overlap_sec=event.audio_overlap_sec, is_final_segment=event.is_final_segment,
        filter_config=HallucinationFilterConfig(
            enabled=settings.stt_hallucination_filter_enabled,
            max_repeat=settings.stt_hallucination_max_repeat,
            blocklist=tuple(settings.stt_hallucination_blocklist.split(",")),
        ),
    )
    segments = prepared.segments
    try:
        s3_client.put_object(
            Bucket=settings.minio_bucket, Key=key, Body=serialize_segments_jsonl(segments).encode(),
            ContentType="application/x-ndjson", IfNoneMatch="*",
        )
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") not in {"412", "PreconditionFailed"}:
            raise
        existing = read_object(s3_client, settings.minio_bucket, key)
        segments = [TranscriptSegment.model_validate_json(line) for line in existing.splitlines() if line.strip()]
    return SttSegmentResult(artifact_uri, segments, response.latency_ms, prepared.dropped_count, bool(segments))
