"""Contract-only doubles for the Phase 4 public dependency-injection ports."""

from importlib import import_module
from importlib.util import find_spec
from io import BytesIO
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from serving.common.config import Settings
from serving.common.events import (
    ActiveShoppingSnapshot,
    Frame5sSummary,
    FramesReadyEvent,
    MediaSegmentEvent,
    SegmentMetadata,
)
from serving.common.inference import (
    EncodeResponse,
    ExpandResponse,
    Model2FramePrediction,
    Model2PredictResponse,
)
from serving.common.storage import (
    build_s3_uri,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
    session_audio_flac_key,
    session_events_jsonl_key,
    session_frames_tar_key,
    session_segment_ts_key,
)
from serving.common.stt import STTResponse, TranscriptSegment

SESSION = "5f725c53-7295-46f4-8dbb-e1b332c61862"
BUCKET = "highlight-lake"


def api(module, symbol):
    """Fail as an unimplemented contract, rather than a collection/import error."""
    path = f"serving.spark.{module}"
    if find_spec(path) is None:
        pytest.fail(f"Phase 4 public contract not implemented: {path}.{symbol}", pytrace=False)
    try:
        loaded = import_module(path)
    except ImportError as error:
        removed_v1 = ("HighlightPredictor", "AudioChunkEvent", "PredictRequest", "PredictResponse",
                      "upsert_transcript_segment")
        if error.name in {"serving.common.events", "serving.common.inference", "serving.common.db"} and any(
            f"'{name}'" in str(error) for name in removed_v1
        ):
            pytest.fail(f"Phase 4 entrypoint not migrated: {path}.{symbol}; {error}", pytrace=False)
        raise
    if not hasattr(loaded, symbol):
        pytest.fail(f"Phase 4 public contract not implemented: {path}.{symbol}", pytrace=False)
    return getattr(loaded, symbol)


def settings():
    return Settings(_env_file=None)


def uri(key):
    return build_s3_uri(BUCKET, key)


def media(index=0, *, final=False, ws_status="CONNECTED", has_chat=True, counts=None):
    start = index * 10.0
    counts = counts or [index * 2 + 1, index * 2 + 2]
    return MediaSegmentEvent(
        session_id=SESSION, source_mode="replay", ws_status=ws_status, segment_index=index,
        is_final_segment=final, actual_start_sec=start, actual_end_sec=start + 10,
        audio_start_sec=max(0, start - 2), audio_end_sec=start + 10,
        audio_overlap_sec=2 if index else 0,
        video_ts_uri=uri(session_segment_ts_key(SESSION, index)),
        audio_flac_uri=uri(session_audio_flac_key(SESSION, index)),
        frames_tar_uri=uri(session_frames_tar_key(SESSION, index)),
        events_jsonl_uri=uri(session_events_jsonl_key(SESSION, index)),
        active_shopping_snapshot=ActiveShoppingSnapshot(
            product_id="synthetic-product", title="Synthetic product", price_text="99k", pinned_at_sec=0,
        ),
        frames_5s=[Frame5sSummary(
            frame_index=index * 2 + offset, frame_entry=frame_entry_name(index * 2 + offset),
            has_chat=has_chat, comments_count=count, sales_keywords_count=count,
            likes_count=count, gift_diamonds=count, viewer_count=count, shopping_events_count=count,
        ) for offset, count in enumerate(counts)],
    )


def metadata(event):
    fields = SegmentMetadata.model_fields
    return SegmentMetadata.model_validate({field: getattr(event, field) for field in fields})


def ready(index=0, *, final=False, ws_status="CONNECTED", has_chat=True, degraded=None, counts=None):
    event = media(index, final=final, ws_status=ws_status, has_chat=has_chat, counts=counts)
    result = []
    for modality in ("stt", "encode"):
        failed = modality == degraded
        artifact = (features_segments_jsonl_key(SESSION, index) if modality == "stt"
                    else features_frames_parquet_key(SESSION, index * 2, index * 2 + 1))
        result.append(FramesReadyEvent(
            session_id=SESSION, segment_index=index, is_final_segment=final, modality=modality,
            status="DEGRADED" if failed else "OK", frame_indices=[index * 2, index * 2 + 1],
            has_image_flags=([not failed] * 2 if modality == "encode" else None),
            has_text=(not failed if modality == "stt" else None),
            features_uri=uri(features_prefix(SESSION)), artifact_uri=None if failed else uri(artifact),
            latency_ms=3, segment_metadata=metadata(event),
        ))
    return result


class MemoryS3:
    """Minimal S3 port with conditional object writes and real byte streams."""

    def __init__(self):
        self.objects = {}
        self.writes = []

    def get_object(self, *, Bucket, Key, **kwargs):
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {
                "HTTPStatusCode": 404,
            }}, "GetObject")
        return {"Body": BytesIO(self.objects[Bucket, Key])}

    def head_object(self, *, Bucket, Key, **kwargs):
        self.get_object(Bucket=Bucket, Key=Key)
        return {"ContentLength": len(self.objects[Bucket, Key])}

    def put_object(self, *, Bucket, Key, Body, **kwargs):
        if kwargs.get("IfNoneMatch") == "*" and (Bucket, Key) in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {
                "HTTPStatusCode": 412,
            }}, "PutObject")
        payload = Body.read() if hasattr(Body, "read") else Body
        if isinstance(payload, str):
            payload = payload.encode()
        self.objects[Bucket, Key] = bytes(payload)
        self.writes.append((Bucket, Key, bytes(payload), kwargs))
        return {"ETag": '"synthetic-etag"'}

    def list_objects_v2(self, *, Bucket, Prefix="", **kwargs):
        return {"Contents": [{"Key": key, "Size": len(payload)}
                             for (bucket, key), payload in sorted(self.objects.items())
                             if bucket == Bucket and key.startswith(Prefix)], "IsTruncated": False}

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return SimpleNamespace(paginate=lambda **kwargs: [self.list_objects_v2(**kwargs)])


class Speech:
    name = "contract-stt"

    def __init__(self, segments=None, error=None):
        self.segments = segments if segments is not None else [
            TranscriptSegment(start_sec=2, end_sec=4, text="san pham moi"),
        ]
        self.error = error
        self.requests = []

    def transcribe(self, request):
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return STTResponse(provider=self.name, language="vi", latency_ms=7, segments=self.segments)


class Models:
    model_version = "contract-model2"
    head_version = "contract-head"

    def __init__(self, scores=None, *, encode_error=None, expand_error=None, spans=None):
        self.scores = scores or {}
        self.encode_error = encode_error
        self.expand_error = expand_error
        self.spans = spans or {}
        self.encode_requests = []
        self.predict_requests = []
        self.expand_requests = []
        self.closed = False

    def encode(self, request):
        self.encode_requests.append(request)
        if self.encode_error is not None:
            raise self.encode_error
        return EncodeResponse(
            session_id=request.session_id, model_version="contract-encoder",
            artifact_uri=uri(features_frames_parquet_key(
                SESSION, request.frames[0].frame_index, request.frames[-1].frame_index,
            )), has_image_flags=[True] * len(request.frames), inference_latency_ms=11,
        )

    def predict_model2(self, request):
        self.predict_requests.append(request)
        return Model2PredictResponse(
            session_id=request.session_id, model_version=self.model_version, inference_latency_ms=5,
            predictions=[Model2FramePrediction(
                frame_index=frame.frame_index, score=self.scores.get(frame.frame_index, 0.0),
                is_positive=self.scores.get(frame.frame_index, 0.0) >= 0.5,
            ) for frame in request.frames],
        )

    def expand(self, request):
        self.expand_requests.append(request.model_copy(deep=True))
        if self.expand_error is not None:
            raise self.expand_error
        start, end = self.spans.get(request.seed_frame, (
            max(0, request.seed_frame * 5 - 60),
            min(request.available_frames * 5, request.seed_frame * 5 + 120),
        ))
        return ExpandResponse(
            session_id=request.session_id, seed_frame=request.seed_frame, start_sec=start,
            end_sec=end, mode="learned", head_version="contract-head", inference_latency_ms=2,
        )

    def close(self):
        self.closed = True


class Features:
    def __init__(self, *, missing=(), transcripts=()):
        self.missing = set(missing)
        self.transcripts = list(transcripts)
        self.calls = []

    def __call__(self, stt_event, encode_event):
        self.calls.append((stt_event, encode_event))
        event = stt_event if stt_event is not None else encode_event
        vectors = {}
        for frame_index in event.frame_indices:
            present = (encode_event is not None and encode_event.status == "OK"
                       and frame_index not in self.missing)
            vectors[frame_index] = (present, [float(frame_index + 1)] * 768 if present else None, present)
        start = event.segment_index * 10
        segments = ([segment for segment in self.transcripts if start <= segment.start_sec < start + 10]
                    if stt_event is not None and stt_event.status == "OK" else [])
        return api("interval_decoder", "SegmentFeaturePayload")(
            frame_vectors=vectors, transcript_segments=segments,
        )


class Producer:
    def __init__(self):
        self.records = []

    def produce(self, topic, value=None, key=None, **kwargs):
        self.records.append((topic, key, value))

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


def step(state, events, models=None, loader=None, now_ms=0):
    return state.process_events(
        events, model_client=models or Models(), feature_loader=loader or Features(), now_ms=now_ms,
    )


def state():
    return api("interval_decoder", "SessionStreamState")(SESSION)


def highlights(outputs):
    return [highlight for output in outputs for event in output.highlights_ready_events
            for highlight in event.highlights]
