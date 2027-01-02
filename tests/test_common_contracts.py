"""Verify shared v2 serving contracts without requiring live services."""

from __future__ import annotations

import copy
import json
import re
from datetime import date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import get_type_hints
from unittest.mock import MagicMock, Mock
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
import yaml
from botocore.exceptions import ClientError
from confluent_kafka import KafkaError, KafkaException
from pglast import ast, parse_sql
from pglast.stream import RawStream
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, Engine, create_engine, event, inspect, text
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

import serving
from serving.common import Settings, db, events, get_settings, inference, kafka, storage, stt

ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = ROOT / ".env.example"

SESSION_ID = "9f11a4f4-31be-450b-8c7e-1234567890ab"
OTHER_SESSION_ID = "11111111-2222-4333-8444-555555555555"
BUCKET = "highlight-lake"
CLIP_ID = "a1b2c3d4-0000-4000-8000-000000000001"
SEED_ID = str(uuid5(NAMESPACE_URL, f"seed:{SESSION_ID}:90:96"))
HIGHLIGHT_ID = str(uuid5(NAMESPACE_URL, f"highlight:{SESSION_ID}:400000:600000"))

SEG_TS_URI = f"s3://{BUCKET}/sessions/{SESSION_ID}/segments/seg_00002.ts"
AUDIO_FLAC_URI = f"s3://{BUCKET}/sessions/{SESSION_ID}/audio/seg_00002.flac"
FRAMES_TAR_URI = f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00002_frames.tar"
EVENTS_JSONL_URI = f"s3://{BUCKET}/sessions/{SESSION_ID}/events/seg_00002.jsonl"
FEATURES_PREFIX_URI = f"s3://{BUCKET}/features/{SESSION_ID}/"
FEATURES_FRAMES_URI = f"{FEATURES_PREFIX_URI}frames_000004_000005.parquet"
FEATURES_SEGMENTS_URI = f"{FEATURES_PREFIX_URI}segments_00002.jsonl"
CLIP_URI = f"s3://{BUCKET}/clips/{SESSION_ID}/{HIGHLIGHT_ID}.mp4"
PRODUCT_IMAGE_URI = f"s3://{BUCKET}/clips/{SESSION_ID}/{HIGHLIGHT_ID}_product.jpg"

V2_TOPICS = (
    "livestream.media.segments",
    "livestream.frames.ready",
    "livestream.highlights.seeds",
    "livestream.highlights.ready",
    "livestream.clips.cut",
    "livestream.clips.ready",
    "livestream.pipeline.dlq",
)

EXPECTED_ENV_VALUES = {
    "APP_ENV": "development",
    "LOG_LEVEL": "INFO",
    "POSTGRES_HOST": "localhost",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "highlight_db",
    "POSTGRES_USER": "highlight_user",
    "POSTGRES_PASSWORD": "highlight_dev_password",
    "MINIO_ENDPOINT": "http://localhost:9000",
    "MINIO_PUBLIC_ENDPOINT": "http://localhost:9000",
    "MINIO_ROOT_USER": "minioadmin",
    "MINIO_ROOT_PASSWORD": "minioadmin_dev_password",
    "MINIO_BUCKET": "highlight-lake",
    "MINIO_SECURE": "False",
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:29092",
    "KAFKA_TOPIC_MEDIA_SEGMENTS": "livestream.media.segments",
    "KAFKA_TOPIC_FRAMES_READY": "livestream.frames.ready",
    "KAFKA_TOPIC_HIGHLIGHTS_SEEDS": "livestream.highlights.seeds",
    "KAFKA_TOPIC_HIGHLIGHTS_READY": "livestream.highlights.ready",
    "KAFKA_TOPIC_CLIPS_CUT": "livestream.clips.cut",
    "KAFKA_TOPIC_CLIPS_READY": "livestream.clips.ready",
    "KAFKA_TOPIC_DLQ": "livestream.pipeline.dlq",
    "KAFKA_SEGMENT_PARTITIONS": "6",
    "KAFKA_FRAMES_PARTITIONS": "6",
    "KAFKA_HIGHLIGHT_PARTITIONS": "3",
    "COLLECTOR_MAX_CONCURRENT_CHANNELS": "2",
    "COLLECTOR_POLL_INTERVAL_SEC": "30",
    "COLLECTOR_LEASE_TTL_SEC": "90",
    "COLLECTOR_RELOAD_INTERVAL_SEC": "5",
    "SIGN_API_KEY": "",
    "TIKTOK_SESSIONID": "",
    "REPLAY_DEFAULT_SPEED": "4.0",
    "REPLAY_DATA_DIR": "/data/replay",
    "SEG_DURATION_SEC": "10",
    "FRAME_SEC": "5",
    "IMAGES_PER_FRAME": "1",
    "AUDIO_OVERLAP_SEC": "2.0",
    "AUDIO_SAMPLE_RATE_HZ": "16000",
    "SPARK_MASTER_URL": "spark://spark-master:7077",
    "SPARK_WORKER_MEMORY": "2g",
    "SPARK_WORKER_CORES": "2",
    "SPARK_EXECUTOR_MEMORY": "1g",
    "SPARK_TRIGGER_INTERVAL": "5 seconds",
    "SPARK_WATERMARK_DELAY": "60 seconds",
    "SPARK_CHECKPOINT_DIR": "/tmp/spark-checkpoints",
    "SEGMENT_JOIN_TIMEOUT_SEC": "30",
    "SPARK_COMPLETED_STATE_TTL_SEC": "3600",
    "SPARK_STALLED_STATE_TTL_SEC": "86400",
    "STT_PROVIDER": "mock",
    "STT_LANGUAGE": "vi",
    "STT_TIMEOUT_SEC": "60",
    "STT_MAX_RETRIES": "3",
    "STT_HALLUCINATION_FILTER_ENABLED": "True",
    "STT_HALLUCINATION_MAX_REPEAT": "3",
    "STT_HALLUCINATION_BLOCKLIST": "dang ky kenh,la la school,cam on cac ban da xem",
    "DEEPGRAM_API_KEY": "",
    "DEEPGRAM_MODEL": "nova-3",
    "GOOGLE_APPLICATION_CREDENTIALS": "",
    "AZURE_SPEECH_KEY": "",
    "AZURE_SPEECH_REGION": "",
    "MODEL_SERVICE_URL": "http://localhost:8001",
    "ENCODER_MODE": "mock",
    "ENCODER_MODEL_VERSION": "siglip-base-patch16-224",
    "ENCODER_ARTIFACT_URI": "s3://highlight-lake/models/active/encoder/siglip-base-patch16-224",
    "TEXT_ENCODER_MODE": "mock",
    "TEXT_ENCODER_MODEL_VERSION": "phobert-base",
    "TEXT_ENCODER_ARTIFACT_URI": "s3://highlight-lake/models/active/text_encoder/phobert-base",
    "ENABLE_SPEECH_EMBEDDING": "True",
    "ENABLE_COMMENT_EMBEDDING": "True",
    "MODEL2_MODE": "mock",
    "MODEL2_MODEL_VERSION": "model2-v1-mock",
    "MODEL2_ARTIFACT_URI": "s3://highlight-lake/models/active/model2/model2.onnx",
    "MODEL2_CTX_FRAMES": "12",
    "EXPANSION_HEAD_PATH": "models/active/expansion/expansion_head.json",
    "HIGHLIGHT_SEED_THRESHOLD": "0.50",
    "HIGHLIGHT_RUN_GAP_FRAMES": "2",
    "HIGHLIGHT_RUN_MIN_FRAMES": "3",
    "HIGHLIGHT_RUN_MAX_FRAMES": "12",
    "CLIP_MIN_DURATION_SEC": "20.0",
    "CLIP_MAX_DURATION_SEC": "300.0",
    "CLIP_CUT_MODE": "stream_copy",
    "CLIP_MAX_KEYFRAME_SNAP_SEC": "3.5",
    "CLIP_MAX_AV_SYNC_DRIFT_SEC": "0.05",
    "VLM_PROVIDER": "mock",
    "VLM_API_KEY": "",
    "VLM_BASE_URL": "",
    "VLM_MODEL": "gemini-2.5-flash",
    "VLM_TIMEOUT_SEC": "30",
    "VLM_MAX_RETRIES": "3",
    "VLM_RATE_LIMIT_RPM": "30",
    "EXPLANATION_LLM_PROVIDER": "mock",
    "EXPLANATION_LLM_API_KEY": "",
    "EXPLANATION_LLM_BASE_URL": "",
    "EXPLANATION_LLM_MODEL": "codex",
    "EXPLANATION_LLM_TIMEOUT_SEC": "60",
    "EXPLANATION_LLM_MAX_RETRIES": "3",
    "EXPLANATION_LLM_RATE_LIMIT_RPM": "30",
    "API_HOST": "0.0.0.0",
    "API_PORT": "8000",
    "CORS_ORIGINS": "http://localhost:5173",
    "VITE_API_BASE_URL": "http://localhost:8000",
    "MAX_UPLOAD_BYTES": "2147483648",
    "UPLOAD_CHUNK_SIZE_BYTES": "8388608",
    "UPLOAD_RETENTION_HOURS": "72",
    "EXPORT_ZIP_TTL_HOURS": "24",
}

SHOPPING_SNAPSHOT = {
    "product_id": "1729401234",
    "title": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "pinned_at_sec": 12.4,
}
SHOPPING_SNAPSHOT_AT_START = SHOPPING_SNAPSHOT | {"pinned_at_sec": 395.2}

FRAME_5S = {
    "frame_index": 4,
    "frame_entry": "frame_000004.jpg",
    "comments_count": 14,
    "sales_keywords_count": 6,
    "likes_count": 120,
    "gift_diamonds": 10,
    "shares_count": 2,
    "follows_count": 1,
    "joins_count": 8,
    "viewer_count": 540,
    "shopping_events_count": 1,
    "has_chat": True,
}

SEGMENT_METADATA = {
    "ws_status": "CONNECTED",
    "actual_start_sec": 20.04,
    "actual_end_sec": 30.08,
    "video_ts_uri": SEG_TS_URI,
    "frames_tar_uri": FRAMES_TAR_URI,
    "events_jsonl_uri": EVENTS_JSONL_URI,
    "active_shopping_snapshot": SHOPPING_SNAPSHOT,
    "frames_5s": [FRAME_5S],
}

MEDIA_SEGMENT_PAYLOAD = {
    "source_mode": "live",
    "ws_status": "CONNECTED",
    "segment_index": 2,
    "is_final_segment": False,
    "actual_start_sec": 20.04,
    "actual_end_sec": 30.08,
    "audio_start_sec": 18.04,
    "audio_end_sec": 30.08,
    "audio_overlap_sec": 2.0,
    "sample_rate_hz": 16000,
    "video_ts_uri": SEG_TS_URI,
    "audio_flac_uri": AUDIO_FLAC_URI,
    "frames_tar_uri": FRAMES_TAR_URI,
    "events_jsonl_uri": EVENTS_JSONL_URI,
    "active_shopping_snapshot": SHOPPING_SNAPSHOT,
    "frames_5s": [FRAME_5S],
}

FRAMES_READY_ENCODE_OK = {
    "segment_index": 2,
    "is_final_segment": False,
    "modality": "encode",
    "status": "OK",
    "frame_indices": [4, 5],
    "has_image_flags": [True, True],
    "has_text": None,
    "features_uri": FEATURES_PREFIX_URI,
    "artifact_uri": FEATURES_FRAMES_URI,
    "latency_ms": 620,
    "segment_metadata": SEGMENT_METADATA,
}

FRAMES_READY_STT_OK = FRAMES_READY_ENCODE_OK | {
    "modality": "stt",
    "has_image_flags": None,
    "has_text": True,
    "artifact_uri": FEATURES_SEGMENTS_URI,
    "latency_ms": 420,
}

HIGHLIGHT_SEED_PAYLOAD = {
    "model_version": "model2-v1-mock",
    "seed_id": SEED_ID,
    "run_start_frame": 90,
    "run_end_frame": 96,
    "seed_frame": 96,
    "seed_sec": 480.0,
    "run_frame_count": 7,
    "confidence": 0.87,
}

HIGHLIGHT_ITEM = {
    "highlight_id": HIGHLIGHT_ID,
    "source_seed_id": SEED_ID,
    "run_start_sec": 450.0,
    "seed_sec": 480.0,
    "start_sec": 400.0,
    "end_sec": 600.0,
    "confidence": 0.87,
    "expansion_mode": "learned",
    "head_version": "thu-nghiem-2026-12-28",
    "active_shopping_snapshot_at_start": SHOPPING_SNAPSHOT_AT_START,
    "segments": [
        {
            "segment_index": 40,
            "actual_start_sec": 399.8,
            "actual_end_sec": 409.9,
            "video_ts_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/segments/seg_00040.ts",
            "frames_tar_uri": f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00040_frames.tar",
        }
    ],
}

HIGHLIGHTS_READY_PAYLOAD = {
    "batch_seq": 0,
    "is_final_batch": False,
    "finalized_until_sec": 675.0,
    "total_highlights_emitted": 1,
    "highlights": [HIGHLIGHT_ITEM],
}

CLIP_CUT_PAYLOAD = {
    "clip_id": CLIP_ID,
    "highlight_id": HIGHLIGHT_ID,
    "batch_seq": 0,
    "is_final_batch": False,
    "start_sec": 400.0,
    "end_sec": 600.0,
    "seed_sec": 480.0,
    "clip_minio_uri": CLIP_URI,
    "features_uri": FEATURES_PREFIX_URI,
    "active_shopping_snapshot_at_start": SHOPPING_SNAPSHOT_AT_START,
    "frames_tar_uris": [f"s3://{BUCKET}/sessions/{SESSION_ID}/frames/seg_00040_frames.tar"],
    "events_jsonl_uris": [f"s3://{BUCKET}/sessions/{SESSION_ID}/events/seg_00040.jsonl"],
}

CLIPS_READY_PAYLOAD = {
    "clip_id": CLIP_ID,
    "highlight_id": HIGHLIGHT_ID,
    "batch_seq": 0,
    "is_final_batch": False,
    "status": "STREAMING",
    "vlm_status": "READY",
    "product_name": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "clip_count": 1,
}

PIPELINE_DLQ_PAYLOAD = {
    "stage": "vlm_enrich",
    "segment_index": None,
    "error_code": "VLM_TIMEOUT",
    "error_message": "VLM provider timed out after 3 retries",
    "original_payload": {"clip_minio_uri": CLIP_URI},
}

EVENT_CASES = {
    "MediaSegmentEvent": MEDIA_SEGMENT_PAYLOAD,
    "FramesReadyEvent": FRAMES_READY_ENCODE_OK,
    "HighlightSeedEvent": HIGHLIGHT_SEED_PAYLOAD,
    "HighlightsReadyEvent": HIGHLIGHTS_READY_PAYLOAD,
    "ClipCutEvent": CLIP_CUT_PAYLOAD,
    "ClipsReadyEvent": CLIPS_READY_PAYLOAD,
    "PipelineDlqEvent": PIPELINE_DLQ_PAYLOAD,
}

BANNED_MEDIA_FIELDS = (
    "video_bytes",
    "audio_bytes",
    "raw_pcm",
    "base64_video",
    "base64_audio",
    "frame_bytes",
    "base64_frame",
    "image_vector_bytes",
)
VIEWER_PII_FIELDS = ("username", "nickname", "user_id")

VALID_EXPANSION_MANIFEST = {
    "schema_version": "1.0",
    "head_version": "thu-nghiem-2026-12-28",
    "mode": "learned",
    "frame_sec": 5,
    "back_frames": 24,
    "ahead_frames": 36,
    "reference_frames": 3,
    "fallback_sec": [60, 120],
    "image_encoder": "siglip-base-patch16-224",
    "images_per_frame": 1,
    "features": ["image_same", "word_same", "word_cut", "cue_count", "minutes_before", "minutes_after"],
    "mean": [0.2899, 0.1306, 0.96, 0.1271, 0.4261, 0.8452],
    "std": [0.2954, 0.2144, 0.0624, 0.3988, 0.63, 0.9695],
    "weight": [0.7076, 1.3145, -1.562, -0.6879, -0.8154, -1.0782],
    "bias": 2.306,
}

MEDIA_SEGMENT_ROW = {
    "session_id": SESSION_ID,
    "segment_index": 2,
    "actual_start_sec": 20.04,
    "actual_end_sec": 30.08,
    "audio_overlap_sec": 2.0,
    "is_final_segment": False,
    "video_ts_uri": SEG_TS_URI,
    "audio_flac_uri": AUDIO_FLAC_URI,
    "frames_tar_uri": FRAMES_TAR_URI,
    "events_jsonl_uri": EVENTS_JSONL_URI,
    "status": "COLLECTED",
}

TIMELINE_FRAME_ROW = {
    "session_id": SESSION_ID,
    "frame_index": 4,
    "segment_index": 2,
    "start_sec": 20.0,
    "end_sec": 25.0,
    "has_image": True,
    "has_chat": True,
    "frames_tar_uri": FRAMES_TAR_URI,
    "frame_entry": "frame_000004.jpg",
    "comments_count": 14,
    "sales_keywords_count": 6,
    "likes_count": 120,
    "gift_diamonds": 10,
    "shares_count": 2,
    "follows_count": 1,
    "joins_count": 8,
    "viewer_count": 540,
    "shopping_events_count": 1,
    "model2_score": 0.87,
    "is_positive": True,
}

HIGHLIGHT_SEED_ROW = {
    "id": SEED_ID,
    "session_id": SESSION_ID,
    "run_start_frame": 90,
    "run_end_frame": 96,
    "seed_frame": 96,
    "seed_sec": 480.0,
    "run_frame_count": 7,
    "confidence": 0.87,
    "model_version": "model2-v1-mock",
    "status": "PENDING",
}

HIGHLIGHT_ROW = {
    "id": HIGHLIGHT_ID,
    "session_id": SESSION_ID,
    "batch_seq": 0,
    "source_seed_id": SEED_ID,
    "start_sec": 400.0,
    "end_sec": 600.0,
    "confidence": 0.87,
    "expansion_mode": "learned",
    "head_version": "thu-nghiem-2026-12-28",
    "metadata": {
        "run_start_sec": 450.0,
        "seed_sec": 480.0,
        "expansion_mode": "learned",
        "head_version": "thu-nghiem-2026-12-28",
    },
}

CLIP_CUT_ROW = {
    "id": CLIP_ID,
    "session_id": SESSION_ID,
    "highlight_id": HIGHLIGHT_ID,
    "cut_status": "READY",
    "cut_error": None,
    "clip_minio_uri": CLIP_URI,
    "cut_mode": "stream_copy",
    "actual_start_sec": 400.0,
    "actual_end_sec": 600.0,
    "duration_sec": 200.0,
    "file_size_bytes": 123456,
    "cut_latency_ms": 250,
}

PIPELINE_METRIC_ROW = {
    "session_id": SESSION_ID,
    "stage": "vlm_enrich",
    "deployment_mode": "served_ai",
    "duration_ms": 1200,
    "kafka_lag": 3,
    "items_processed": 1,
}

UPDATE_CLIP_VLM_ROW = {
    "id": CLIP_ID,
    "highlight_id": HIGHLIGHT_ID,
    "vlm_status": "READY",
    "product_name": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "promo_text": "Freeship trong live",
    "product_confidence": 0.94,
    "product_image_uri": PRODUCT_IMAGE_URI,
    "best_frame_index": 96,
    "vlm_model": "mock-vlm",
    "vlm_latency_ms": 120,
    "vlm_error": None,
}

DB_UPSERT_CASES = [
    ("upsert_media_segment", "media_segments", "(session_id, segment_index)", MEDIA_SEGMENT_ROW, "video_ts_uri"),
    ("upsert_timeline_frame_5s", "timeline_frames_5s", "(session_id, frame_index)", TIMELINE_FRAME_ROW, "frame_entry"),
    ("upsert_highlight_seed", "highlight_seeds", "(id)", HIGHLIGHT_SEED_ROW, "model_version"),
    ("upsert_highlight", "highlights", "(id)", HIGHLIGHT_ROW, "head_version"),
    ("upsert_clip_cut", "clips", "(highlight_id)", CLIP_CUT_ROW, "clip_minio_uri"),
]


def _symbol(module, name: str):
    assert hasattr(module, name), f"{module.__name__} must export {name}"
    return getattr(module, name)


def _parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for lineno, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        assert "=" in line, f"{path}:{lineno}: missing '=' in {line!r}"
        key, raw_value = (part.strip() for part in line.split("=", 1))
        assert key, f"{path}:{lineno}: empty key"
        assert key not in values, f"{path}:{lineno}: duplicate key {key}"
        value = raw_value
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def _assert_missing_rejected(model_cls, base: dict, field: str) -> None:
    model_cls.model_validate(base)
    missing = {key: value for key, value in base.items() if key != field}
    with pytest.raises(ValidationError):
        model_cls.model_validate(missing)


def _roundtrip_model(model_cls, payload: dict):
    instance = model_cls.model_validate(payload)
    assert model_cls.model_validate_json(instance.model_dump_json()) == instance
    return instance


def _executed_sql(connection: Mock) -> tuple[str, dict[str, object]]:
    args, kwargs = connection.execute.call_args
    assert args, "helper did not execute SQL"
    statement = args[0]
    compiled = statement.compile(dialect=dialect())
    explicit_params: dict[str, object] = {}
    if len(args) > 1 and isinstance(args[1], dict):
        explicit_params.update(args[1])
    for key in ("parameters", "params"):
        provided = kwargs.get(key)
        if isinstance(provided, dict):
            explicit_params.update(provided)
    return compiled.string, {**compiled.params, **explicit_params}


def _assert_parameterized(
    sql: str,
    bound: dict[str, object],
    *,
    forbidden_literals: list[str],
    required_values: tuple[object, ...],
) -> None:
    assert re.search(r"%\([a-zA-Z_][a-zA-Z0-9_]*\)s", sql), sql
    for literal in forbidden_literals:
        assert literal not in sql, f"literal {literal!r} leaked into SQL: {sql}"
    for value in required_values:
        assert value in bound.values(), f"missing bound parameter for {value!r}: {bound}"


def _mock_client_config(client_cls: Mock) -> dict:
    args, kwargs = client_cls.call_args
    if args:
        return args[0]
    return kwargs["conf"]


def _produce_arguments(producer: Mock) -> tuple[object, object, object, object]:
    args, kwargs = producer.produce.call_args
    topic = args[0] if args else kwargs.get("topic")
    value = args[1] if len(args) > 1 else kwargs.get("value")
    key = args[2] if len(args) > 2 else kwargs.get("key")
    on_delivery = kwargs.get("on_delivery")
    if on_delivery is None and len(args) > 4:
        on_delivery = args[4]
    return topic, key, value, on_delivery


class _FakePaginator:
    def __init__(self, client):
        self.client = client

    def paginate(self, Bucket, Prefix="", **kwargs):
        yield self.client.list_objects_v2(Bucket=Bucket, Prefix=Prefix)


class _FakeS3Client:
    def __init__(self, keys):
        self.objects = {key: {} for key in keys}
        self.deleted: list[str] = []

    def get_paginator(self, operation_name: str):
        assert operation_name == "list_objects_v2"
        return _FakePaginator(self)

    def list_objects_v2(self, Bucket, Prefix="", **kwargs):
        keys = sorted(key for key in self.objects if key.startswith(Prefix))
        return {"Contents": [{"Key": key} for key in keys], "KeyCount": len(keys), "IsTruncated": False}

    def delete_objects(self, Bucket, Delete, **kwargs):
        objects = list(Delete["Objects"])
        for obj in objects:
            key = obj["Key"]
            self.deleted.append(key)
            self.objects.pop(key, None)
        return {"Deleted": objects, "Errors": []}

    def delete_object(self, Bucket, Key, **kwargs):
        self.deleted.append(Key)
        self.objects.pop(Key, None)
        return {}


@pytest.fixture
def settings(monkeypatch):
    for key in EXPECTED_ENV_VALUES:
        monkeypatch.delenv(key, raising=False)
        monkeypatch.delenv(key.lower(), raising=False)
    return Settings(_env_file=ENV_PATH)


def test_serving_is_a_regular_package_with_common_import():
    assert Path(serving.__file__).resolve() == ROOT / "serving" / "__init__.py"
    assert serving.common.Settings is Settings


def test_env_example_matches_settings_fields_and_v2_defaults(settings):
    env_values = _parse_env_file(ENV_PATH)
    assert env_values == EXPECTED_ENV_VALUES
    assert not any(key.startswith("REDIS_") for key in env_values)
    assert set(Settings.model_fields) == {key.lower() for key in env_values}

    from_file = Settings(_env_file=ENV_PATH)
    defaults = Settings()
    assert from_file.model_dump() == defaults.model_dump()
    assert from_file.stt_provider == "mock"
    assert from_file.encoder_mode == "mock"
    assert from_file.model2_mode == "mock"
    assert from_file.vlm_provider == "mock"
    assert from_file.explanation_llm_provider == "mock"
    for secret_key in (
        "DEEPGRAM_API_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "AZURE_SPEECH_KEY",
        "VLM_API_KEY",
        "EXPLANATION_LLM_API_KEY",
        "SIGN_API_KEY",
        "TIKTOK_SESSIONID",
    ):
        assert env_values[secret_key] == ""
        assert getattr(from_file, secret_key.lower()) == ""

    assert from_file.seg_duration_sec == 10
    assert from_file.frame_sec == 5
    assert from_file.images_per_frame == 1
    assert from_file.audio_overlap_sec == 2.0
    assert from_file.highlight_seed_threshold == 0.5
    assert from_file.highlight_run_gap_frames == 2
    assert from_file.highlight_run_min_frames == 3
    assert from_file.highlight_run_max_frames == 12
    assert from_file.segment_join_timeout_sec == 30
    assert from_file.clip_max_keyframe_snap_sec == 3.5
    assert from_file.clip_max_av_sync_drift_sec == 0.05
    assert from_file.spark_completed_state_ttl_sec == 3600
    assert from_file.spark_stalled_state_ttl_sec == 86400
    assert from_file.expansion_head_path == "models/active/expansion/expansion_head.json"
    assert from_file.model_service_url == "http://localhost:8001"
    assert from_file.vlm_base_url == ""
    assert from_file.vlm_model == "gemini-2.5-flash"
    assert from_file.explanation_llm_base_url == ""
    assert from_file.explanation_llm_model == "codex"
    assert from_file.explanation_llm_timeout_sec == 60.0
    assert from_file.explanation_llm_max_retries == 3
    assert from_file.explanation_llm_rate_limit_rpm == 30
    assert from_file.collector_max_concurrent_channels == 2


def test_settings_conversion_and_helper_properties(settings):
    overrides = settings.model_dump() | {
        "postgres_password": "sample@:/?#%",
        "cors_origins": " a, ,b, ",
    }
    parsed = Settings(**overrides)
    postgres_url = make_url(parsed.postgres_dsn)
    assert postgres_url.drivername == "postgresql+psycopg"
    assert postgres_url.password == overrides["postgres_password"]
    assert parsed.cors_origin_list == ["a", "b"]
    assert settings.minio_secure is False
    assert settings.spark_worker_cores == 2
    assert settings.audio_sample_rate_hz == 16000

    get_settings.cache_clear()
    try:
        assert get_settings() is get_settings()
    finally:
        get_settings.cache_clear()


def test_settings_secret_values_are_excluded_from_repr(settings):
    secret_overrides = {
        "postgres_password": "pg-secret-sentinel",
        "minio_root_password": "minio-secret-sentinel",
        "deepgram_api_key": "deepgram-secret-sentinel",
        "google_application_credentials": "google-secret-sentinel",
        "azure_speech_key": "azure-secret-sentinel",
        "vlm_api_key": "vlm-secret-sentinel",
        "explanation_llm_api_key": "explanation-llm-secret-sentinel",
        "sign_api_key": "sign-secret-sentinel",
        "tiktok_sessionid": "tiktok-secret-sentinel",
    }
    rendered = repr(Settings(**(settings.model_dump() | secret_overrides)))
    for sentinel in secret_overrides.values():
        assert sentinel not in rendered


@pytest.mark.parametrize(
    "provider",
    ["mock", "gemini", "openai_compatible", "disabled"],
)
def test_settings_accepts_all_explanation_llm_providers_and_boundary_values(settings, provider):
    base = settings.model_dump()
    parsed = Settings(
        **(
            base
            | {
                "explanation_llm_provider": provider,
                "explanation_llm_max_retries": 0,
                "explanation_llm_rate_limit_rpm": 1,
            }
        )
    )
    assert parsed.explanation_llm_provider == provider
    assert parsed.explanation_llm_max_retries == 0
    assert parsed.explanation_llm_rate_limit_rpm == 1


@pytest.mark.parametrize(
    "mutation",
    [
        {"explanation_llm_provider": "anthropic"},
        {"explanation_llm_timeout_sec": 0.0},
        {"explanation_llm_timeout_sec": -1.0},
        {"explanation_llm_max_retries": -1},
        {"explanation_llm_rate_limit_rpm": 0},
    ],
)
def test_settings_rejects_invalid_explanation_llm_fields(settings, mutation):
    base = settings.model_dump()
    Settings(**base)
    assert len(mutation) == 1
    with pytest.raises(ValidationError):
        Settings(**(base | mutation))


@pytest.mark.parametrize(
    "mutation",
    [
        {"audio_overlap_sec": 10.0},
        {"audio_overlap_sec": 10.5},
        {"seg_duration_sec": 12},
        {"highlight_run_min_frames": 13},
        {"clip_min_duration_sec": 300.0},
        {"clip_min_duration_sec": 301.0},
        {"audio_sample_rate_hz": 8000},
        {"collector_poll_interval_sec": 4},
        {"clip_max_av_sync_drift_sec": -0.01},
    ],
)
def test_settings_cross_field_constraints(settings, mutation):
    base = settings.model_dump()
    Settings(**base)
    assert len(mutation) == 1
    with pytest.raises(ValidationError):
        Settings(**(base | mutation))


def test_settings_clip_max_av_sync_drift_sec_accepts_zero(settings):
    zero_drift = Settings(**(settings.model_dump() | {"clip_max_av_sync_drift_sec": 0.0}))
    assert zero_drift.clip_max_av_sync_drift_sec == 0.0


def test_sample_rate_env_accepts_only_16khz(settings, monkeypatch):
    monkeypatch.setenv("AUDIO_SAMPLE_RATE_HZ", "16000")
    assert Settings(_env_file=None).audio_sample_rate_hz == 16000
    monkeypatch.setenv("AUDIO_SAMPLE_RATE_HZ", "8000")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


@pytest.mark.parametrize(("event_name", "payload"), list(EVENT_CASES.items()))
def test_event_envelopes_strictly_validate_and_roundtrip(event_name, payload):
    event_cls = _symbol(events, event_name)
    event = event_cls.model_validate({"session_id": SESSION_ID, **payload})
    assert event.schema_version == "2.0"
    assert UUID(event.event_id).version == 4
    assert str(UUID(event.event_id)) == event.event_id
    assert event.session_id == SESSION_ID
    assert event.emitted_at.utcoffset() == timedelta(0)
    wire = event.model_dump_json()
    assert event.model_dump(mode="json")["emitted_at"].endswith("Z")
    assert event_cls.model_validate_json(wire) == event


@pytest.mark.parametrize(("event_name", "payload"), list(EVENT_CASES.items()))
def test_event_envelopes_reject_invalid_schema_ids_and_timestamps(event_name, payload):
    event_cls = _symbol(events, event_name)
    base = {"session_id": SESSION_ID, **payload}
    event_cls.model_validate(base)
    for mutation in (
        {"schema_version": "1.0"},
        {"session_id": "not-a-uuid"},
        {"session_id": SESSION_ID.upper()},
        {"event_id": SEED_ID},
        {"event_id": "not-a-uuid"},
        {"emitted_at": datetime(2026, 12, 6)},
        {"emitted_at": "2026-12-06T19:00:00+07:00"},
        {"emitted_at": 0},
        {"emitted_at": "0"},
    ):
        assert len(mutation) == 1
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | mutation)


@pytest.mark.parametrize("event_name", list(EVENT_CASES))
def test_event_models_forbid_undeclared_and_raw_media_fields(event_name):
    event_cls = _symbol(events, event_name)
    base = {"session_id": SESSION_ID, **EVENT_CASES[event_name]}
    event_cls.model_validate(base)
    for field in ("unexpected_field", *BANNED_MEDIA_FIELDS):
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | {field: "raw"})


def test_frame_5s_summary_rejects_viewer_pii_in_direct_and_nested_payloads():
    frame_cls = _symbol(events, "Frame5sSummary")
    frame_cls.model_validate(FRAME_5S)
    for pii_field in VIEWER_PII_FIELDS:
        with pytest.raises(ValidationError):
            frame_cls.model_validate(FRAME_5S | {pii_field: "viewer"})

    media_cls = _symbol(events, "MediaSegmentEvent")
    media_base = {"session_id": SESSION_ID, **MEDIA_SEGMENT_PAYLOAD}
    media_cls.model_validate(media_base)
    for pii_field in VIEWER_PII_FIELDS:
        with pytest.raises(ValidationError):
            media_cls.model_validate(media_base | {"frames_5s": [FRAME_5S | {pii_field: "viewer"}]})

    frames_ready_cls = _symbol(events, "FramesReadyEvent")
    frames_ready_base = {"session_id": SESSION_ID, **FRAMES_READY_ENCODE_OK}
    frames_ready_cls.model_validate(frames_ready_base)
    for pii_field in VIEWER_PII_FIELDS:
        metadata = SEGMENT_METADATA | {"frames_5s": [FRAME_5S | {pii_field: "viewer"}]}
        with pytest.raises(ValidationError):
            frames_ready_cls.model_validate(frames_ready_base | {"segment_metadata": metadata})


def test_media_segment_allows_nullable_active_shopping_snapshot():
    media_cls = _symbol(events, "MediaSegmentEvent")
    base = {"session_id": SESSION_ID, **MEDIA_SEGMENT_PAYLOAD}
    assert media_cls.model_validate(base | {"active_shopping_snapshot": None}).active_shopping_snapshot is None


@pytest.mark.parametrize(("payload", "modality"), [(FRAMES_READY_ENCODE_OK, "encode"), (FRAMES_READY_STT_OK, "stt")])
def test_frames_ready_requires_segment_metadata_on_both_modalities(payload, modality):
    event_cls = _symbol(events, "FramesReadyEvent")
    base = {"session_id": SESSION_ID, **payload}
    event = event_cls.model_validate(base)
    assert event.modality == modality
    assert event.segment_metadata is not None
    _assert_missing_rejected(event_cls, base, "segment_metadata")
    with pytest.raises(ValidationError):
        event_cls.model_validate(base | {"segment_metadata": None})


def test_frames_ready_status_artifacts_and_degraded_tombstones():
    event_cls = _symbol(events, "FramesReadyEvent")
    encode_ok = {"session_id": SESSION_ID, **FRAMES_READY_ENCODE_OK}
    stt_ok = {"session_id": SESSION_ID, **FRAMES_READY_STT_OK}
    encode_degraded = encode_ok | {"status": "DEGRADED", "artifact_uri": None, "has_image_flags": [False, False]}
    stt_degraded = stt_ok | {"status": "DEGRADED", "artifact_uri": None, "has_text": False}
    for base in (encode_ok, stt_ok, encode_degraded, stt_degraded):
        event_cls.model_validate(base)

    for base in (encode_ok, stt_ok):
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | {"artifact_uri": None})
    for base in (encode_degraded, stt_degraded):
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | {"artifact_uri": FEATURES_FRAMES_URI})
    for mutation in ({"has_image_flags": [True, False]}, {"has_image_flags": None}):
        with pytest.raises(ValidationError):
            event_cls.model_validate(encode_degraded | mutation)
    for mutation in ({"has_text": True}, {"has_text": None}):
        with pytest.raises(ValidationError):
            event_cls.model_validate(stt_degraded | mutation)


def test_frames_ready_rejects_cross_modality_fields_and_flag_length_mismatch():
    event_cls = _symbol(events, "FramesReadyEvent")
    encode = {"session_id": SESSION_ID, **FRAMES_READY_ENCODE_OK}
    stt = {"session_id": SESSION_ID, **FRAMES_READY_STT_OK}
    event_cls.model_validate(encode)
    event_cls.model_validate(stt)

    for has_text in (True, False):
        with pytest.raises(ValidationError):
            event_cls.model_validate(encode | {"has_text": has_text})
    for flags in ([True, True], []):
        with pytest.raises(ValidationError):
            event_cls.model_validate(stt | {"has_image_flags": flags})
    for has_text in (False, None):
        with pytest.raises(ValidationError):
            event_cls.model_validate(stt | {"has_text": has_text})
    with pytest.raises(ValidationError):
        event_cls.model_validate(encode | {"has_image_flags": [True]})
    with pytest.raises(ValidationError):
        event_cls.model_validate(encode | {"modality": "video"})


def test_highlights_ready_empty_batches_and_total_count_contract():
    event_cls = _symbol(events, "HighlightsReadyEvent")
    base = {"session_id": SESSION_ID, **HIGHLIGHTS_READY_PAYLOAD}
    event_cls.model_validate(base)

    with pytest.raises(ValidationError):
        event_cls.model_validate(base | {"highlights": []})
    with pytest.raises(ValidationError):
        event_cls.model_validate(base | {"total_highlights_emitted": 0})

    sentinel = event_cls.model_validate(
        base | {"is_final_batch": True, "highlights": [], "total_highlights_emitted": 0}
    )
    assert sentinel.highlights == []
    assert sentinel.is_final_batch is True
    cumulative = event_cls.model_validate(base | {"total_highlights_emitted": 2})
    assert cumulative.total_highlights_emitted == 2
    nullable_snapshot = event_cls.model_validate(
        base | {"highlights": [HIGHLIGHT_ITEM | {"active_shopping_snapshot_at_start": None}]}
    )
    assert nullable_snapshot.highlights[0].active_shopping_snapshot_at_start is None


def test_clips_ready_tombstone_and_required_identity_fields():
    event_cls = _symbol(events, "ClipsReadyEvent")
    base = {"session_id": SESSION_ID, **CLIPS_READY_PAYLOAD}
    event_cls.model_validate(base)

    sentinel = event_cls.model_validate(
        base
        | {
            "is_final_batch": True,
            "clip_count": 0,
            "clip_id": None,
            "highlight_id": None,
            "vlm_status": None,
            "status": "READY",
            "product_name": None,
            "price_text": None,
        }
    )
    assert (sentinel.clip_id, sentinel.highlight_id, sentinel.vlm_status) == (None, None, None)
    assert sentinel.clip_count == 0

    for field in ("clip_id", "highlight_id", "vlm_status"):
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | {field: None})

    final_with_clip = base | {"is_final_batch": True, "status": "READY"}
    event_cls.model_validate(final_with_clip)
    for field in ("clip_id", "highlight_id", "vlm_status"):
        with pytest.raises(ValidationError):
            event_cls.model_validate(final_with_clip | {field: None})


def test_pipeline_dlq_claim_check_payload_rejects_raw_media_fields():
    event_cls = _symbol(events, "PipelineDlqEvent")
    payload_cls = _symbol(events, "DlqClaimCheckPayload")
    base = {"session_id": SESSION_ID, **PIPELINE_DLQ_PAYLOAD}
    event_cls.model_validate(base)
    payload_cls.model_validate(PIPELINE_DLQ_PAYLOAD["original_payload"])

    for field in BANNED_MEDIA_FIELDS:
        nested = PIPELINE_DLQ_PAYLOAD["original_payload"] | {field: "raw"}
        with pytest.raises(ValidationError):
            payload_cls.model_validate(nested)
        with pytest.raises(ValidationError):
            event_cls.model_validate(base | {"original_payload": nested})


def test_seed_and_highlight_ids_are_deterministic_uuidv5():
    make_seed_id = _symbol(events, "make_seed_id")
    make_highlight_id = _symbol(events, "make_highlight_id")
    expected_seed = str(uuid5(NAMESPACE_URL, f"seed:{SESSION_ID}:90:96"))
    for session in (SESSION_ID, SESSION_ID.upper()):
        value = make_seed_id(session, 90, 96)
        assert value == expected_seed
        assert value == value.lower()
        assert UUID(value).version == 5

    expected_highlight = str(uuid5(NAMESPACE_URL, f"highlight:{SESSION_ID}:400000:600000"))
    for session in (SESSION_ID, SESSION_ID.upper(), UUID(SESSION_ID)):
        value = make_highlight_id(session, 400.0, 600.0)
        assert value == expected_highlight
        assert value == value.lower()
        assert UUID(value).version == 5

    rounded = str(uuid5(NAMESPACE_URL, f"highlight:{SESSION_ID}:124:2012"))
    assert make_highlight_id(SESSION_ID, 0.1237, 2.0118) == rounded
    assert make_highlight_id(SESSION_ID, 0.124, 2.012) == rounded
    assert make_highlight_id(SESSION_ID, 0.124, 2.013) != rounded


def test_seed_and_highlight_ids_reject_invalid_ranges_and_nonfinite_floats():
    make_seed_id = _symbol(events, "make_seed_id")
    make_highlight_id = _symbol(events, "make_highlight_id")
    assert UUID(make_seed_id(SESSION_ID, 96, 96)).version == 5
    with pytest.raises(ValueError):
        make_seed_id(SESSION_ID, 97, 96)

    make_highlight_id(SESSION_ID, 0.0, 1.0)
    for start_sec, end_sec in ((1.0, 1.0), (2.0, 1.0)):
        with pytest.raises(ValueError):
            make_highlight_id(SESSION_ID, start_sec, end_sec)
    for nonfinite in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError):
            make_highlight_id(SESSION_ID, nonfinite, 10.0)
        with pytest.raises(ValueError):
            make_highlight_id(SESSION_ID, 0.0, nonfinite)


def test_partition_keys_are_deterministic_and_normalized():
    media_segment_key = _symbol(events, "media_segment_key")
    frames_ready_key = _symbol(events, "frames_ready_key")
    highlight_seed_key = _symbol(events, "highlight_seed_key")
    highlights_ready_key = _symbol(events, "highlights_ready_key")
    clip_cut_key = _symbol(events, "clip_cut_key")
    clips_ready_key = _symbol(events, "clips_ready_key")
    dlq_key = _symbol(events, "dlq_key")

    assert media_segment_key(SESSION_ID, 8) == f"{SESSION_ID}:2"
    assert media_segment_key(SESSION_ID.upper(), 8, partitions=3) == f"{SESSION_ID}:2"
    assert frames_ready_key(SESSION_ID.upper()) == SESSION_ID
    assert highlight_seed_key(SESSION_ID.upper()) == SESSION_ID
    assert highlights_ready_key(SESSION_ID.upper()) == SESSION_ID
    assert clips_ready_key(SESSION_ID.upper()) == SESSION_ID
    assert dlq_key(SESSION_ID.upper()) == SESSION_ID
    assert clip_cut_key(CLIP_ID.upper()) == CLIP_ID


def test_storage_v2_layout_and_uri_validation():
    helpers = {
        name: _symbol(storage, name)
        for name in (
            "validate_uuid_str",
            "session_segment_ts_key",
            "session_audio_flac_key",
            "session_frames_tar_key",
            "session_events_jsonl_key",
            "session_transcript_jsonl_key",
            "frame_entry_name",
            "features_prefix",
            "features_frames_parquet_key",
            "features_segments_jsonl_key",
            "clip_video_key",
            "clip_product_image_key",
            "analytics_metrics_key",
            "model_active_key",
            "expansion_head_key",
            "build_s3_uri",
            "parse_s3_uri",
        )
    }

    validate_uuid_str = helpers["validate_uuid_str"]
    assert validate_uuid_str(UUID(SESSION_ID)) == SESSION_ID
    assert validate_uuid_str(SESSION_ID) == SESSION_ID
    for bad_uuid in (SESSION_ID.upper(), SESSION_ID.replace("-", ""), "not-a-uuid"):
        with pytest.raises(ValueError):
            validate_uuid_str(bad_uuid)

    assert helpers["session_segment_ts_key"](SESSION_ID, 12) == f"sessions/{SESSION_ID}/segments/seg_00012.ts"
    assert helpers["session_audio_flac_key"](SESSION_ID, 12) == f"sessions/{SESSION_ID}/audio/seg_00012.flac"
    assert helpers["session_frames_tar_key"](SESSION_ID, 12) == f"sessions/{SESSION_ID}/frames/seg_00012_frames.tar"
    assert helpers["session_events_jsonl_key"](SESSION_ID, 12) == f"sessions/{SESSION_ID}/events/seg_00012.jsonl"
    assert helpers["session_transcript_jsonl_key"](SESSION_ID) == f"sessions/{SESSION_ID}/transcript.jsonl"
    assert helpers["frame_entry_name"](4) == "frame_000004.jpg"
    assert helpers["features_prefix"](SESSION_ID) == f"features/{SESSION_ID}/"
    assert helpers["features_frames_parquet_key"](SESSION_ID, 4, 5) == (
        f"features/{SESSION_ID}/frames_000004_000005.parquet"
    )
    assert helpers["features_segments_jsonl_key"](SESSION_ID, 12) == f"features/{SESSION_ID}/segments_00012.jsonl"
    assert helpers["clip_video_key"](SESSION_ID, HIGHLIGHT_ID) == f"clips/{SESSION_ID}/{HIGHLIGHT_ID}.mp4"
    assert helpers["clip_product_image_key"](SESSION_ID, HIGHLIGHT_ID) == (
        f"clips/{SESSION_ID}/{HIGHLIGHT_ID}_product.jpg"
    )
    for metric_date in (date(2026, 12, 6), "2026-12-06"):
        assert helpers["analytics_metrics_key"](metric_date, "part.parquet") == (
            "analytics/metrics/date=2026-12-06/part.parquet"
        )
    for component in ("encoder", "model2", "expansion"):
        assert helpers["model_active_key"](component, "artifact.bin") == f"models/active/{component}/artifact.bin"
    assert helpers["expansion_head_key"]() == "models/active/expansion/expansion_head.json"
    assert helpers["build_s3_uri"](BUCKET, helpers["session_segment_ts_key"](SESSION_ID, 2)) == SEG_TS_URI
    assert helpers["parse_s3_uri"](SEG_TS_URI) == (BUCKET, f"sessions/{SESSION_ID}/segments/seg_00002.ts")

    for helper_name in (
        "session_segment_ts_key",
        "session_audio_flac_key",
        "session_frames_tar_key",
        "session_events_jsonl_key",
        "features_segments_jsonl_key",
    ):
        with pytest.raises(ValueError):
            helpers[helper_name](SESSION_ID, -1)
    with pytest.raises(ValueError):
        helpers["frame_entry_name"](-1)
    for bounds in ((6, 5), (-1, 5)):
        with pytest.raises(ValueError):
            helpers["features_frames_parquet_key"](SESSION_ID, *bounds)
    for bad_date in ("20261206", "2026-02-30"):
        with pytest.raises(ValueError):
            helpers["analytics_metrics_key"](bad_date, "part.parquet")
    for bad_component in ("decoder", "../encoder"):
        with pytest.raises(ValueError):
            helpers["model_active_key"](bad_component, "artifact.bin")
    for bad_uri in ("https://bucket/key", "s3:///key", "s3://bucket", "s3://bucket/", "s3://bucket/key?query"):
        with pytest.raises(ValueError):
            helpers["parse_s3_uri"](bad_uri)
    for helper_name, args in (
        ("session_segment_ts_key", (SESSION_ID.upper(), 12)),
        ("features_prefix", (SESSION_ID.upper(),)),
        ("clip_video_key", (SESSION_ID, HIGHLIGHT_ID.upper())),
        ("clip_product_image_key", (SESSION_ID.upper(), HIGHLIGHT_ID)),
    ):
        with pytest.raises(ValueError):
            helpers[helper_name](*args)


def test_storage_delete_session_objects_scopes_by_session_and_validates_id():
    delete_session_objects = _symbol(storage, "delete_session_objects")
    session_keys = {
        f"sessions/{SESSION_ID}/segments/seg_00002.ts",
        f"sessions/{SESSION_ID}/audio/seg_00002.flac",
        f"sessions/{SESSION_ID}/frames/seg_00002_frames.tar",
        f"sessions/{SESSION_ID}/events/seg_00002.jsonl",
        f"sessions/{SESSION_ID}/transcript.jsonl",
        f"features/{SESSION_ID}/frames_000004_000005.parquet",
        f"features/{SESSION_ID}/segments_00002.jsonl",
        f"clips/{SESSION_ID}/{HIGHLIGHT_ID}.mp4",
        f"clips/{SESSION_ID}/{HIGHLIGHT_ID}_product.jpg",
    }
    other_keys = {
        f"sessions/{OTHER_SESSION_ID}/segments/seg_00000.ts",
        f"features/{OTHER_SESSION_ID}/segments_00000.jsonl",
        f"clips/{OTHER_SESSION_ID}/{HIGHLIGHT_ID}.mp4",
        "models/active/model2/model2.onnx",
        "analytics/metrics/date=2026-12-06/part.parquet",
    }
    client = _FakeS3Client(session_keys | other_keys)

    with pytest.raises(ValueError):
        delete_session_objects(client, BUCKET, SESSION_ID.upper())
    assert client.deleted == []

    delete_session_objects(client, BUCKET, SESSION_ID)
    assert set(client.deleted) == session_keys
    assert set(client.objects) == other_keys


def test_storage_factory_and_bucket_bootstrap(settings, monkeypatch):
    create_s3_client = _symbol(storage, "create_s3_client")
    ensure_bucket_and_cors = _symbol(storage, "ensure_bucket_and_cors")
    endpoint_settings = Settings(
        **(
            settings.model_dump()
            | {"minio_endpoint": "http://minio:9000", "minio_public_endpoint": "http://localhost:9000"}
        )
    )
    factory = Mock()
    monkeypatch.setattr(storage.boto3, "client", factory)
    for public, endpoint in ((False, "http://minio:9000"), (True, "http://localhost:9000")):
        assert create_s3_client(endpoint_settings, public=public) is factory.return_value
        assert factory.call_args.kwargs["endpoint_url"] == endpoint
        assert factory.call_args.kwargs["config"].s3 == {"addressing_style": "path"}
        assert factory.call_args.kwargs["config"].signature_version == "s3v4"

    client = factory.return_value
    client.head_bucket.side_effect = [ClientError({"Error": {"Code": "404"}}, "HeadBucket"), None]
    client.get_bucket_lifecycle_configuration.return_value = {"Rules": []}
    ensure_bucket_and_cors(endpoint_settings)
    ensure_bucket_and_cors(endpoint_settings, client)
    client.create_bucket.assert_called_once_with(Bucket=endpoint_settings.minio_bucket)
    assert client.put_bucket_cors.call_count == 2
    rule, = client.put_bucket_cors.call_args.kwargs["CORSConfiguration"]["CORSRules"]
    assert rule["AllowedOrigins"] == endpoint_settings.cors_origin_list
    assert "PUT" in rule["AllowedMethods"]
    client.head_bucket.side_effect = None
    client.put_bucket_cors.side_effect = ClientError({"Error": {"Code": "NotImplemented"}}, "PutBucketCors")
    ensure_bucket_and_cors(endpoint_settings, client)
    client.put_bucket_cors.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "PutBucketCors")
    with pytest.raises(ClientError, match="AccessDenied"):
        ensure_bucket_and_cors(endpoint_settings, client)


def test_expansion_head_manifest_validation():
    canonical_features = _symbol(inference, "CANONICAL_EXPANSION_FEATURES")
    assert list(canonical_features) == [
        "image_same",
        "word_same",
        "word_cut",
        "cue_count",
        "minutes_before",
        "minutes_after",
    ]
    manifest_cls = _symbol(inference, "ExpansionHeadManifest")
    base = copy.deepcopy(VALID_EXPANSION_MANIFEST)
    manifest = _roundtrip_model(manifest_cls, base)
    assert list(manifest.features) == list(canonical_features)
    assert len(manifest.mean) == len(manifest.std) == len(manifest.weight) == 6
    assert manifest_cls.model_validate(base | {"mode": "fixed"}).mode == "fixed"

    invalid_single_field_mutations = [
        {"features": ["image", *base["features"][1:]]},
        {"features": list(reversed(base["features"]))},
        {"features": base["features"][:-1]},
        {"mean": base["mean"][:-1]},
        {"std": [*base["std"], 0.5]},
        {"weight": base["weight"][:-1]},
        {"std": [0.0, *base["std"][1:]]},
        {"std": [-0.1, *base["std"][1:]]},
        {"fallback_sec": [0, 120]},
        {"fallback_sec": [-60, 120]},
        {"fallback_sec": [60, 0]},
        {"mode": "unknown"},
    ]
    for mutation in invalid_single_field_mutations:
        assert len(mutation) == 1
        with pytest.raises(ValidationError):
            manifest_cls.model_validate(base | mutation)

    for field, nonfinite in (
        ("mean", float("nan")),
        ("std", float("inf")),
        ("weight", float("-inf")),
        ("bias", float("nan")),
        ("bias", float("inf")),
    ):
        if field == "bias":
            payload = base | {"bias": nonfinite}
        else:
            values = list(base[field])
            values[0] = nonfinite
            payload = base | {field: values}
        with pytest.raises(ValidationError):
            manifest_cls.model_validate(payload)


def test_expand_request_contract():
    request_cls = _symbol(inference, "ExpandRequest")
    base = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "seed_frame": 96,
        "available_frames": 135,
        "total_frames": 133,
        "features_uri": FEATURES_PREFIX_URI,
        "running_img_mean": [0.001] * 768,
        "running_df_counts": {"ao thun": 18, "cotton": 12, "99k": 6},
    }
    request = request_cls.model_validate(base)
    assert request.total_frames == 133
    assert request.available_frames == 135
    assert len(request.running_img_mean) == 768
    minimal = {key: value for key, value in base.items() if key != "running_img_mean"}
    assert request_cls.model_validate(minimal).seed_frame == 96
    assert request_cls.model_validate(base | {"total_frames": 135}).total_frames == 135
    assert request_cls.model_validate(base | {"running_img_mean": None}).seed_frame == 96
    assert request_cls.model_validate(base | {"running_df_counts": {"ao thun": 0}}).seed_frame == 96

    _assert_missing_rejected(request_cls, base, "total_frames")
    for mutation in (
        {"seed_frame": -1},
        {"seed_frame": 133},
        {"total_frames": 96},
        {"total_frames": 136},
        {"available_frames": 132},
        {"running_img_mean": [0.001] * 767},
        {"running_img_mean": [0.001] * 769},
        {"running_df_counts": {"ao thun": -1}},
    ):
        assert len(mutation) == 1
        with pytest.raises(ValidationError):
            request_cls.model_validate(base | mutation)

    for nonfinite in (float("nan"), float("inf"), float("-inf")):
        mean = list(base["running_img_mean"])
        mean[0] = nonfinite
        with pytest.raises(ValidationError):
            request_cls.model_validate(base | {"running_img_mean": mean})


def test_inference_v2_shapes_required_fields_and_protocols():
    component_cls = _symbol(inference, "ComponentHealth")
    models_cls = _symbol(inference, "ModelsHealthMap")
    health_cls = _symbol(inference, "ModelHealthResponse")
    encode_frame_cls = _symbol(inference, "EncodeFrameInput")
    encode_req_cls = _symbol(inference, "EncodeRequest")
    encode_res_cls = _symbol(inference, "EncodeResponse")
    model2_frame_cls = _symbol(inference, "Model2FrameInput")
    model2_req_cls = _symbol(inference, "Model2PredictRequest")
    model2_pred_cls = _symbol(inference, "Model2FramePrediction")
    model2_res_cls = _symbol(inference, "Model2PredictResponse")
    expand_res_cls = _symbol(inference, "ExpandResponse")

    for protocol_name in ("FrameEncoder", "Model2Predictor", "ClipExpander"):
        protocol = _symbol(inference, protocol_name)
        assert getattr(protocol, "_is_protocol", False) is True

    components = {
        "encoder": {"status": "ok", "model_version": "siglip-base-patch16-224", "mode": "mock"},
        "model2": {"status": "ok", "model_version": "model2-v1-mock", "mode": "mock"},
        "expansion": {"status": "ok", "model_version": "thu-nghiem-2026-12-28", "mode": "learned"},
    }
    for component in components.values():
        TypeAdapter(component_cls).validate_python(component)
    models_map = TypeAdapter(models_cls).validate_python(components)
    assert TypeAdapter(models_cls).validate_python(components) == models_map
    health_payload = {"status": "ok", "models": components}
    health = _roundtrip_model(health_cls, health_payload)
    assert health.model_dump(mode="json")["models"]["encoder"]["mode"] == "mock"

    encode_frame_payload = {"frame_index": 4, "frame_entry": "frame_000004.jpg"}
    _roundtrip_model(encode_frame_cls, encode_frame_payload)
    encode_req_payload = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "segment_index": 2,
        "frames_tar_uri": FRAMES_TAR_URI,
        "audio_flac_uri": AUDIO_FLAC_URI,
        "frames": [encode_frame_payload, {"frame_index": 5, "frame_entry": "frame_000005.jpg"}],
    }
    encode_request = _roundtrip_model(encode_req_cls, encode_req_payload)
    assert encode_request.schema_version == "2.0"
    assert encode_request.session_id == SESSION_ID
    assert encode_request.segment_index == 2

    encode_res_payload = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "model_version": "siglip-base-patch16-224",
        "artifact_uri": FEATURES_FRAMES_URI,
        "has_image_flags": [True, True],
        "inference_latency_ms": 620,
    }
    encode_response = _roundtrip_model(encode_res_cls, encode_res_payload)
    assert encode_response.artifact_uri == FEATURES_FRAMES_URI

    model2_frame_payload = {
        "frame_index": 96,
        "has_image": True,
        "has_audio": True,
        "has_text": True,
        "has_chat": True,
        "text": "Giam soc chi con 99k trong 2 phut nha",
        "chat_counts_z": {
            "comments_count": 2.4,
            "sales_keywords_count": 3.1,
            "likes_count": 1.8,
            "gift_diamonds": 0.5,
            "viewer_count": 0.9,
            "shopping_events_count": 2.0,
        },
    }
    _roundtrip_model(model2_frame_cls, model2_frame_payload)
    model2_req_payload = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "features_uri": FEATURES_PREFIX_URI,
        "frames": [model2_frame_payload],
    }
    model2_request = _roundtrip_model(model2_req_cls, model2_req_payload)
    assert model2_request.schema_version == "2.0"
    model2_prediction_payload = {"frame_index": 96, "score": 0.87, "is_positive": True}
    _roundtrip_model(model2_pred_cls, model2_prediction_payload)
    model2_res_payload = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "model_version": "model2-v1-mock",
        "inference_latency_ms": 9,
        "predictions": [model2_prediction_payload],
    }
    _roundtrip_model(model2_res_cls, model2_res_payload)

    expand_res_payload = {
        "schema_version": "2.0",
        "session_id": SESSION_ID,
        "seed_frame": 96,
        "start_sec": 400.0,
        "end_sec": 600.0,
        "mode": "learned",
        "head_version": "thu-nghiem-2026-12-28",
        "inference_latency_ms": 8,
    }
    _roundtrip_model(expand_res_cls, expand_res_payload)

    for model_cls, payload, required_field in (
        (health_cls, health_payload, "models"),
        (encode_req_cls, encode_req_payload, "frames_tar_uri"),
        (encode_res_cls, encode_res_payload, "artifact_uri"),
        (model2_req_cls, model2_req_payload, "frames"),
        (model2_res_cls, model2_res_payload, "predictions"),
        (expand_res_cls, expand_res_payload, "mode"),
    ):
        _assert_missing_rejected(model_cls, payload, required_field)

    model2_req_cls.model_validate(model2_req_payload)
    with pytest.raises(ValidationError):
        model2_req_cls.model_validate(model2_req_payload | {"frames": []})
    expand_res_cls.model_validate(expand_res_payload)
    with pytest.raises(ValidationError):
        expand_res_cls.model_validate(expand_res_payload | {"mode": "unknown"})


def test_stt_contract_types_and_protocol():
    word_cls = _symbol(stt, "TranscriptWord")
    segment_cls = _symbol(stt, "TranscriptSegment")
    request_cls = _symbol(stt, "STTRequest")
    response_cls = _symbol(stt, "STTResponse")
    provider_cls = _symbol(stt, "STTProvider")

    word = word_cls(start_sec=0.1, end_sec=0.5, text="sample")
    assert word.confidence is None
    segment = segment_cls(start_sec=0.0, end_sec=1.0, text="sample", words=[word])
    assert segment.confidence is None
    assert segment.words == [word]
    assert segment_cls(start_sec=0.0, end_sec=1.0, text="sample").words == []

    request = request_cls(session_id=SESSION_ID, segment_index=0, audio_bytes=b"fixture")
    assert (request.mime_type, request.language) == ("audio/flac", "vi")
    response = response_cls(provider="mock", language="vi", latency_ms=0, segments=[segment])
    assert response_cls.model_validate_json(response.model_dump_json()) == response

    assert isinstance(provider_cls, type) and getattr(provider_cls, "_is_protocol", False) is True
    assert get_type_hints(provider_cls) == {"name": str}
    assert get_type_hints(provider_cls.transcribe) == {"request": request_cls, "return": response_cls}


@pytest.mark.parametrize(
    ("model_name", "base", "mutation"),
    [
        ("TranscriptWord", {"start_sec": 0.1, "end_sec": 0.5, "text": "sample"}, {"start_sec": -0.1}),
        ("TranscriptWord", {"start_sec": 0.1, "end_sec": 0.5, "text": "sample"}, {"end_sec": -0.1}),
        ("TranscriptSegment", {"start_sec": 0.0, "end_sec": 1.0, "text": "sample"}, {"start_sec": -0.1}),
        ("TranscriptSegment", {"start_sec": 0.0, "end_sec": 1.0, "text": "sample"}, {"end_sec": -0.1}),
        (
            "STTRequest",
            {"session_id": SESSION_ID, "segment_index": 0, "audio_bytes": b"fixture"},
            {"segment_index": -1},
        ),
        (
            "STTResponse",
            {"provider": "mock", "language": "vi", "latency_ms": 0, "segments": []},
            {"latency_ms": -1},
        ),
    ],
)
def test_stt_rejects_negative_contract_fields(model_name, base, mutation):
    model_cls = _symbol(stt, model_name)
    model_cls.model_validate(base)
    assert len(mutation) == 1
    with pytest.raises(ValidationError):
        model_cls.model_validate(base | mutation)


def test_vlm_contract_types_and_protocol():
    keyframe_cls = _symbol(stt, "VLMKeyframeInput")
    request_cls = _symbol(stt, "VLMExtractRequest")
    response_cls = _symbol(stt, "VLMExtractResponse")
    provider_cls = _symbol(stt, "VLMProvider")

    keyframe = keyframe_cls(frame_index=96, image_bytes=b"fixture")
    assert keyframe.mime_type == "image/jpeg"
    request = request_cls(
        session_id=SESSION_ID,
        clip_id=CLIP_ID,
        highlight_id=HIGHLIGHT_ID,
        start_sec=10.0,
        end_sec=60.0,
        transcript="Giam gia 99k",
        keyframes=[keyframe],
    )
    assert request.shopping_snapshots == []
    response = response_cls(provider="mock", model="mock-vlm", latency_ms=0, best_frame_index=0)
    assert response.product_name is None
    assert response.price_text is None
    assert response.promo_text is None
    assert response.product_confidence == 0.0
    assert response_cls.model_validate_json(response.model_dump_json()) == response

    assert isinstance(provider_cls, type) and getattr(provider_cls, "_is_protocol", False) is True
    assert get_type_hints(provider_cls) == {"name": str}
    assert get_type_hints(provider_cls.extract_product) == {"request": request_cls, "return": response_cls}


@pytest.mark.parametrize(
    ("model_name", "base", "mutation"),
    [
        ("VLMKeyframeInput", {"frame_index": 96, "image_bytes": b"fixture"}, {"frame_index": -1}),
        (
            "VLMExtractRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "transcript": "Giam gia 99k",
                "keyframes": [{"frame_index": 96, "image_bytes": b"fixture"}],
            },
            {"start_sec": -0.1},
        ),
        (
            "VLMExtractRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 0.0,
                "end_sec": 60.0,
                "transcript": "Giam gia 99k",
                "keyframes": [{"frame_index": 96, "image_bytes": b"fixture"}],
            },
            {"end_sec": 0.0},
        ),
        (
            "VLMExtractRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "transcript": "Giam gia 99k",
                "keyframes": [{"frame_index": 96, "image_bytes": b"fixture"}],
            },
            {"end_sec": 10.0},
        ),
        (
            "VLMExtractRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "transcript": "Giam gia 99k",
                "keyframes": [{"frame_index": 96, "image_bytes": b"fixture"}],
            },
            {"end_sec": 5.0},
        ),
        (
            "VLMExtractRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "transcript": "Giam gia 99k",
                "keyframes": [{"frame_index": 96, "image_bytes": b"fixture"}],
            },
            {"keyframes": []},
        ),
        (
            "VLMExtractResponse",
            {"provider": "mock", "model": "mock-vlm", "latency_ms": 0, "best_frame_index": 0},
            {"latency_ms": -1},
        ),
        (
            "VLMExtractResponse",
            {"provider": "mock", "model": "mock-vlm", "latency_ms": 0, "best_frame_index": 0},
            {"product_confidence": -0.01},
        ),
        (
            "VLMExtractResponse",
            {"provider": "mock", "model": "mock-vlm", "latency_ms": 0, "best_frame_index": 0},
            {"product_confidence": 1.01},
        ),
        (
            "VLMExtractResponse",
            {"provider": "mock", "model": "mock-vlm", "latency_ms": 0, "best_frame_index": 0},
            {"best_frame_index": -1},
        ),
    ],
)
def test_vlm_rejects_invalid_contract_fields(model_name, base, mutation):
    model_cls = _symbol(stt, model_name)
    model_cls.model_validate(base)
    assert len(mutation) == 1
    with pytest.raises(ValidationError):
        model_cls.model_validate(base | mutation)


def test_ddl_parses_and_matches_canonical_contract():
    load_schema_sql = _symbol(db, "load_schema_sql")
    doc = (ROOT / "docs/contracts/database-schema-contract.md").read_text(encoding="utf-8")
    canonical_ddl = doc.split("```sql\n", 1)[1].split("```", 1)[0]
    actual = [raw.stmt for raw in parse_sql(load_schema_sql())]
    canonical = [raw.stmt for raw in parse_sql(canonical_ddl)]

    assert isinstance(actual[0], ast.CreateExtensionStmt) and actual[0].extname == "pgcrypto"
    assert actual[0].if_not_exists
    assert sum(isinstance(stmt, ast.CreateStmt) for stmt in actual) == 12
    assert sum(isinstance(stmt, ast.AlterTableStmt) for stmt in actual) == 7
    assert sum(isinstance(stmt, ast.IndexStmt) for stmt in actual) == 14
    assert [stmt.relation.relname for stmt in actual if isinstance(stmt, ast.CreateStmt)] == [
        "channels",
        "system_settings",
        "sessions",
        "media_segments",
        "timeline_frames_5s",
        "highlight_seeds",
        "highlights",
        "clips",
        "pipeline_metrics",
        "pipeline_trace_events",
        "upload_sessions",
        "export_jobs",
    ]
    for stmt in actual:
        if isinstance(stmt, (ast.CreateExtensionStmt, ast.CreateStmt, ast.IndexStmt)):
            assert stmt.if_not_exists
        elif isinstance(stmt, ast.AlterTableStmt):
            assert stmt.cmds
            assert all(isinstance(cmd, ast.AlterTableCmd) and cmd.missing_ok for cmd in stmt.cmds)
    assert [RawStream()(stmt) for stmt in actual] == [RawStream()(stmt) for stmt in canonical]


def test_db_exports_v2_tables_stages_and_strenums():
    table_constants = {
        "TABLE_CHANNELS": "channels",
        "TABLE_SYSTEM_SETTINGS": "system_settings",
        "TABLE_SESSIONS": "sessions",
        "TABLE_MEDIA_SEGMENTS": "media_segments",
        "TABLE_TIMELINE_FRAMES_5S": "timeline_frames_5s",
        "TABLE_HIGHLIGHT_SEEDS": "highlight_seeds",
        "TABLE_HIGHLIGHTS": "highlights",
        "TABLE_CLIPS": "clips",
        "TABLE_PIPELINE_METRICS": "pipeline_metrics",
        "TABLE_PIPELINE_TRACE_EVENTS": "pipeline_trace_events",
        "TABLE_UPLOAD_SESSIONS": "upload_sessions",
        "TABLE_EXPORT_JOBS": "export_jobs",
    }
    for name, expected_value in table_constants.items():
        assert _symbol(db, name) == expected_value
    all_tables = _symbol(db, "ALL_TABLES")
    assert len(all_tables) == 12
    assert set(all_tables) == set(table_constants.values())
    assert Path(_symbol(db, "SCHEMA_SQL_PATH")).resolve() == ROOT / "serving" / "db" / "schema.sql"

    tuple_constants = {
        "CHANNEL_PRIORITIES": ("high", "normal", "low"),
        "REVIEW_STATUSES": ("UNREVIEWED", "APPROVED", "REJECTED"),
        "TRACE_ENTITY_TYPES": ("segment", "seed", "clip", "session"),
        "TRACE_STATUSES": ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "RETRYING", "SKIPPED"),
        "UPLOAD_STATUSES": ("INITIATED", "UPLOADING", "VALIDATING", "COMPLETED", "ABORTED", "FAILED", "EXPIRED"),
        "EXPORT_SCOPES": ("selected", "session", "channel"),
        "EXPORT_STATUSES": ("PENDING", "BUILDING", "READY", "FAILED", "EXPIRED"),
    }
    for name, expected_tuple in tuple_constants.items():
        assert _symbol(db, name) == expected_tuple

    stages = (
        "collect_segment",
        "stt_api",
        "feature_encode",
        "model2_predict",
        "expand_clip",
        "spark_microbatch",
        "clip_cut",
        "vlm_enrich",
        "end_to_end_cut",
        "end_to_end_vlm",
    )
    metric_stages = _symbol(db, "PIPELINE_METRIC_STAGES")
    assert len(metric_stages) == 10
    assert set(metric_stages) == set(stages)

    enum_values = {
        "ChannelLiveStatus": {"OFFLINE", "LIVE", "RECORDING", "ERROR"},
        "ChannelPriority": {"high", "normal", "low"},
        "SessionSourceMode": {"live", "replay"},
        "SessionStatus": {"RECORDING", "STREAMING", "FINALIZING", "READY", "PARTIAL", "FAILED"},
        "WsStatus": {"CONNECTED", "DEGRADED", "REPLAY", "DISCONNECTED"},
        "SegmentStatus": {"COLLECTED", "FEATURES_READY", "SCORED", "FAILED"},
        "SeedStatus": {"PENDING", "EXPANDED", "SKIPPED_COVERED", "DROPPED_SHORT"},
        "ExpansionMode": {"learned", "fixed"},
        "ClipCutStatus": {"READY", "FAILED"},
        "ClipCutMode": {"stream_copy", "accurate_reencode"},
        "ClipVlmStatus": {"PENDING", "READY", "FAILED"},
        "ClipReviewStatus": {"UNREVIEWED", "APPROVED", "REJECTED"},
        "PipelineMetricStage": set(stages),
        "DeploymentMode": {"served_ai", "embedded_ai"},
        "TraceEntityType": {"segment", "seed", "clip", "session"},
        "TraceEventStatus": {"QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "RETRYING", "SKIPPED"},
        "UploadSessionStatus": {
            "INITIATED",
            "UPLOADING",
            "VALIDATING",
            "COMPLETED",
            "ABORTED",
            "FAILED",
            "EXPIRED",
        },
        "ExportJobScope": {"selected", "session", "channel"},
        "ExportJobStatus": {"PENDING", "BUILDING", "READY", "FAILED", "EXPIRED"},
    }
    for enum_name, expected_values in enum_values.items():
        enum_cls = _symbol(db, enum_name)
        assert issubclass(enum_cls, StrEnum), enum_name
        assert {member.value for member in enum_cls} == expected_values, enum_name


def test_settings_upload_and_export_defaults_overrides_and_validation(settings, monkeypatch):
    assert settings.max_upload_bytes == 2 * 1024 * 1024 * 1024
    assert settings.upload_chunk_size_bytes == 8 * 1024 * 1024
    assert settings.upload_retention_hours == 72
    assert settings.export_zip_ttl_hours == 24

    monkeypatch.setenv("MAX_UPLOAD_BYTES", "1048576")
    monkeypatch.setenv("UPLOAD_CHUNK_SIZE_BYTES", "262144")
    monkeypatch.setenv("UPLOAD_RETENTION_HOURS", "48")
    monkeypatch.setenv("EXPORT_ZIP_TTL_HOURS", "12")
    overridden = Settings(_env_file=None)
    assert overridden.max_upload_bytes == 1048576
    assert overridden.upload_chunk_size_bytes == 262144
    assert overridden.upload_retention_hours == 48
    assert overridden.export_zip_ttl_hours == 12

    base = settings.model_dump()
    for mutation in (
        {"max_upload_bytes": 0},
        {"max_upload_bytes": -1},
        {"upload_chunk_size_bytes": 0},
        {"upload_chunk_size_bytes": base["max_upload_bytes"] + 1},
        {"upload_retention_hours": 0},
        {"export_zip_ttl_hours": 0},
    ):
        with pytest.raises(ValidationError):
            Settings(**(base | mutation))


def test_vlm_explanation_contracts_and_backward_compatibility():
    evidence_cls = _symbol(stt, "HighlightEvidenceItem")
    explanation_cls = _symbol(stt, "HighlightExplanation")
    request_cls = _symbol(stt, "VLMExtractRequest")
    response_cls = _symbol(stt, "VLMExtractResponse")
    keyframe_cls = _symbol(stt, "VLMKeyframeInput")

    keyframe = keyframe_cls(frame_index=4, image_bytes=b"jpeg")
    legacy_req = request_cls(
        session_id=SESSION_ID,
        clip_id=CLIP_ID,
        highlight_id=HIGHLIGHT_ID,
        start_sec=10.0,
        end_sec=60.0,
        transcript="Ao thun giam gia 99k",
        keyframes=[keyframe],
    )
    assert legacy_req.clip_start_sec is None
    assert legacy_req.clip_end_sec is None
    assert legacy_req.interaction_stats is None
    assert legacy_req.boundary_context is None
    assert legacy_req.transcript_segments is None

    extended_req = request_cls(
        session_id=SESSION_ID,
        clip_id=CLIP_ID,
        highlight_id=HIGHLIGHT_ID,
        start_sec=10.0,
        end_sec=60.0,
        transcript="Ao thun giam gia 99k",
        keyframes=[keyframe],
        clip_start_sec=12.5,
        clip_end_sec=58.0,
        interaction_stats={"comments_count": 20, "sales_keywords_count": 7},
        boundary_context={"before_sec": 12.5, "after_sec": 10.0},
        transcript_segments=[{"start_sec": 12.5, "end_sec": 16.0, "text": "Chot don ngay"}],
    )
    assert extended_req.clip_start_sec == 12.5
    assert extended_req.clip_end_sec == 58.0

    for invalid_req in (
        {"clip_start_sec": -0.1},
        {"clip_end_sec": 0.0},
        {"clip_start_sec": 20.0, "clip_end_sec": 20.0},
        {"clip_start_sec": 25.0, "clip_end_sec": 20.0},
        {"unexpected": "value"},
    ):
        with pytest.raises(ValidationError):
            request_cls.model_validate(legacy_req.model_dump() | invalid_req)

    evidence = evidence_cls(
        source_type="transcript",
        timestamp_sec=15.0,
        quote="Chot don ao thun 99k ngay bay gio",
        label="flash_sale",
    )
    explanation = explanation_cls(
        highlight_type="flash_sale",
        summary="Streamer announces flash sale price for cotton t-shirt.",
        special_reason="Sharp spike in sales keywords and live comments.",
        call_to_action="Comment size to lock 99k price.",
        evidence=[evidence],
        boundary_reason_start="Host introduces the product SKU.",
        boundary_reason_end="Host switches to next item.",
        uncertainties=["Background music partially masks size options."],
        confidence=0.91,
    )
    assert explanation_cls.model_validate_json(explanation.model_dump_json()) == explanation

    for bad_ev in (
        {"source_type": ""},
        {"timestamp_sec": -0.1},
        {"quote": ""},
        {"extra_key": 1},
    ):
        with pytest.raises(ValidationError):
            evidence_cls.model_validate(evidence.model_dump() | bad_ev)

    for bad_exp in (
        {"highlight_type": ""},
        {"summary": ""},
        {"special_reason": ""},
        {"confidence": -0.01},
        {"confidence": 1.01},
        {"extra_key": 1},
    ):
        with pytest.raises(ValidationError):
            explanation_cls.model_validate(explanation.model_dump() | bad_exp)

    legacy_resp = response_cls(provider="mock", model="mock-vlm", latency_ms=5, best_frame_index=4)
    assert legacy_resp.explanation is None
    assert legacy_resp.visual_summary is None

    rich_resp = response_cls(
        provider="mock",
        model="mock-vlm",
        latency_ms=5,
        product_name="Ao thun cotton",
        best_frame_index=4,
        visual_summary="Host holds up cotton tee with 99k price overlay.",
        explanation=explanation,
    )
    assert response_cls.model_validate_json(rich_resp.model_dump_json()) == rich_resp


def test_highlight_explanation_split_contracts_and_protocol():
    explanation_cls = _symbol(stt, "HighlightExplanation")
    evidence_cls = _symbol(stt, "HighlightEvidenceItem")
    expl_req_cls = _symbol(stt, "HighlightExplanationRequest")
    expl_resp_cls = _symbol(stt, "HighlightExplanationResponse")
    expl_provider_cls = _symbol(stt, "HighlightExplanationProvider")

    minimal_req = expl_req_cls(
        session_id=SESSION_ID,
        clip_id=CLIP_ID,
        highlight_id=HIGHLIGHT_ID,
        start_sec=10.0,
        end_sec=60.0,
    )
    assert minimal_req.clip_start_sec is None
    assert minimal_req.clip_end_sec is None
    assert minimal_req.product_name is None
    assert minimal_req.price_text is None
    assert minimal_req.promo_text is None
    assert minimal_req.product_confidence == 0.0
    assert minimal_req.best_frame_index == 0
    assert minimal_req.visual_summary is None
    assert minimal_req.transcript == ""
    assert minimal_req.transcript_segments is None
    assert minimal_req.shopping_snapshots == []
    assert minimal_req.interaction_stats is None
    assert minimal_req.boundary_context is None

    rich_req = expl_req_cls(
        session_id=SESSION_ID,
        clip_id=CLIP_ID,
        highlight_id=HIGHLIGHT_ID,
        start_sec=10.0,
        end_sec=60.0,
        clip_start_sec=12.0,
        clip_end_sec=58.0,
        product_name="Ao thun cotton",
        price_text="99.000d",
        promo_text="Freeship hom nay",
        product_confidence=0.92,
        best_frame_index=6,
        visual_summary="Host demonstrates fabric stretch with 99k sticker.",
        transcript="Ao thun cotton 99k freeship hom nay",
        transcript_segments=[{"start_sec": 14.0, "end_sec": 18.0, "text": "Ao thun cotton 99k"}],
        shopping_snapshots=[SHOPPING_SNAPSHOT],
        interaction_stats={"comments_count": 20, "sales_keywords_count": 7},
        boundary_context={"seed_frame": 6, "expansion_mode": "learned"},
    )
    assert expl_req_cls.model_validate_json(rich_req.model_dump_json()) == rich_req

    empty_resp = expl_resp_cls(provider="mock", model="codex", latency_ms=0)
    assert empty_resp.explanation is None

    explanation = explanation_cls(
        highlight_type="flash_deal",
        summary="Deal hot ao thun cotton 99k freeship trong phien live.",
        special_reason="Luong binh luan va tu khoa chot don tang manh.",
        evidence=[
            evidence_cls(
                source_type="transcript",
                timestamp_sec=15.0,
                quote="Ao thun cotton 99k",
            )
        ],
        confidence=0.9,
    )
    rich_resp = expl_resp_cls(
        provider="openai_compatible",
        model="codex",
        latency_ms=45,
        explanation=explanation,
    )
    assert expl_resp_cls.model_validate_json(rich_resp.model_dump_json()) == rich_resp

    assert isinstance(expl_provider_cls, type) and getattr(expl_provider_cls, "_is_protocol", False) is True
    assert get_type_hints(expl_provider_cls) == {"name": str}
    assert get_type_hints(expl_provider_cls.explain) == {"request": expl_req_cls, "return": expl_resp_cls}


@pytest.mark.parametrize(
    ("model_name", "base", "mutation"),
    [
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"start_sec": -0.1},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 0.0,
                "end_sec": 60.0,
            },
            {"end_sec": 0.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"end_sec": 10.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"end_sec": 5.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"clip_start_sec": -0.1},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"clip_end_sec": 0.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "clip_start_sec": 20.0,
                "clip_end_sec": 50.0,
            },
            {"clip_end_sec": 20.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
                "clip_start_sec": 25.0,
                "clip_end_sec": 50.0,
            },
            {"clip_end_sec": 20.0},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"product_confidence": -0.01},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"product_confidence": 1.01},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"best_frame_index": -1},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"start_sec": float("nan")},
        ),
        (
            "HighlightExplanationRequest",
            {
                "session_id": SESSION_ID,
                "clip_id": CLIP_ID,
                "highlight_id": HIGHLIGHT_ID,
                "start_sec": 10.0,
                "end_sec": 60.0,
            },
            {"extra_key": "forbidden"},
        ),
        (
            "HighlightExplanationResponse",
            {"provider": "mock", "model": "codex", "latency_ms": 0},
            {"latency_ms": -1},
        ),
        (
            "HighlightExplanationResponse",
            {"provider": "mock", "model": "codex", "latency_ms": 0},
            {"extra_key": "forbidden"},
        ),
    ],
)
def test_highlight_explanation_contracts_reject_invalid_fields(model_name, base, mutation):
    model_cls = _symbol(stt, model_name)
    model_cls.model_validate(base)
    assert len(mutation) == 1
    with pytest.raises(ValidationError):
        model_cls.model_validate(base | mutation)


def test_sqlite_compat_schema_statements_executes_and_enforces_checks(tmp_path):
    sqlite_compat = _symbol(db, "sqlite_compat_schema_statements")
    statements = sqlite_compat()
    assert statements
    assert not any(stmt.upper().startswith("CREATE EXTENSION") for stmt in statements)
    assert not any(stmt.upper().startswith("ALTER TABLE") for stmt in statements)

    engine = create_engine(f"sqlite:///{tmp_path / 'compat.sqlite'}")

    @event.listens_for(engine, "connect")
    def _fk_on(dbapi_conn, _record):
        dbapi_conn.execute("PRAGMA foreign_keys=ON")

    try:
        with engine.begin() as conn:
            for stmt in statements:
                conn.execute(text(stmt))

        inspector = inspect(engine)
        assert set(db.ALL_TABLES).issubset(set(inspector.get_table_names()))
        channel_cols = {col["name"] for col in inspector.get_columns("channels")}
        assert {"priority", "group_name", "skip_reason"}.issubset(channel_cols)
        clip_cols = {col["name"] for col in inspector.get_columns("clips")}
        assert {"explanation_json", "review_status", "review_note", "reviewed_at"}.issubset(clip_cols)

        chan_id = str(uuid4())
        sess_id = str(uuid4())
        seed_id = str(uuid4())
        hl_id = str(uuid4())
        clip_id = str(uuid4())
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO channels (id, unique_id, priority) VALUES (:id, :uid, :priority)"
                ),
                {"id": chan_id, "uid": "shop_ok", "priority": "high"},
            )
            conn.execute(
                text(
                    "INSERT INTO sessions (id, channel_id, source_mode, status) "
                    "VALUES (:id, :cid, 'replay', 'STREAMING')"
                ),
                {"id": sess_id, "cid": chan_id},
            )
            conn.execute(
                text(
                    "INSERT INTO highlight_seeds "
                    "(id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec, "
                    "run_frame_count, confidence, model_version) "
                    "VALUES (:id, :sid, 1, 3, 3, 15.0, 3, 0.9, 'm2')"
                ),
                {"id": seed_id, "sid": sess_id},
            )
            conn.execute(
                text(
                    "INSERT INTO highlights "
                    "(id, session_id, source_seed_id, start_sec, end_sec, confidence, "
                    "expansion_mode, head_version) "
                    "VALUES (:id, :sid, :seed_id, 10.0, 40.0, 0.9, 'fixed', 'v1')"
                ),
                {"id": hl_id, "sid": sess_id, "seed_id": seed_id},
            )
            conn.execute(
                text(
                    "INSERT INTO clips "
                    "(id, session_id, highlight_id, cut_status, review_status) "
                    "VALUES (:id, :sid, :hid, 'FAILED', 'APPROVED')"
                ),
                {"id": clip_id, "sid": sess_id, "hid": hl_id},
            )
            conn.execute(
                text(
                    "INSERT INTO upload_sessions (id, status, minio_prefix, expires_at) "
                    "VALUES (:id, 'INITIATED', 'uploads/test/', '2026-12-31T00:00:00Z')"
                ),
                {"id": str(uuid4())},
            )
            conn.execute(
                text(
                    "INSERT INTO export_jobs (id, scope, status) VALUES (:id, 'selected', 'PENDING')"
                ),
                {"id": str(uuid4())},
            )

        for sql_stmt, params in (
            (
                "INSERT INTO channels (id, unique_id, priority) VALUES (:id, 'bad_prio', 'urgent')",
                {"id": str(uuid4())},
            ),
            (
                "INSERT INTO clips (id, session_id, highlight_id, cut_status, review_status) "
                "VALUES (:id, :sid, :hid, 'FAILED', 'MAYBE')",
                {"id": str(uuid4()), "sid": sess_id, "hid": hl_id},
            ),
            (
                "INSERT INTO pipeline_trace_events "
                "(session_id, entity_type, entity_id, stage, service_name, status) "
                "VALUES (:sid, 'unknown_entity', '1', 'stt_api', 'stt', 'QUEUED')",
                {"sid": sess_id},
            ),
            (
                "INSERT INTO pipeline_trace_events "
                "(session_id, entity_type, entity_id, stage, service_name, status) "
                "VALUES (:sid, 'segment', '1', 'stt_api', 'stt', 'UNKNOWN')",
                {"sid": sess_id},
            ),
            (
                "INSERT INTO upload_sessions (id, status, minio_prefix, expires_at) "
                "VALUES (:id, 'BAD_STATUS', 'uploads/x/', '2026-12-31T00:00:00Z')",
                {"id": str(uuid4())},
            ),
            (
                "INSERT INTO export_jobs (id, scope, status) VALUES (:id, 'global', 'PENDING')",
                {"id": str(uuid4())},
            ),
            (
                "INSERT INTO export_jobs (id, scope, status) VALUES (:id, 'session', 'DONE')",
                {"id": str(uuid4())},
            ),
        ):
            with pytest.raises(IntegrityError):
                with engine.begin() as conn:
                    conn.execute(text(sql_stmt), params)
    finally:
        engine.dispose()


def test_ensure_schema_columns_upgrades_legacy_sqlite_and_postgres(tmp_path):
    ensure_cols = _symbol(db, "ensure_schema_columns")
    engine = create_engine(f"sqlite:///{tmp_path / 'legacy.sqlite'}")
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE channels ("
                    "id TEXT PRIMARY KEY, unique_id TEXT NOT NULL UNIQUE, enabled INTEGER NOT NULL DEFAULT 1)"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE clips ("
                    "id TEXT PRIMARY KEY, session_id TEXT NOT NULL, cut_status TEXT NOT NULL)"
                )
            )
            conn.execute(text("INSERT INTO channels (id, unique_id) VALUES ('c1', 'legacy_shop')"))
            conn.execute(text("INSERT INTO clips (id, session_id, cut_status) VALUES ('k1', 's1', 'READY')"))

        ensure_cols(engine)
        ensure_cols(engine)

        inspector = inspect(engine)
        channel_cols = {col["name"] for col in inspector.get_columns("channels")}
        clip_cols = {col["name"] for col in inspector.get_columns("clips")}
        assert {"priority", "group_name", "skip_reason"}.issubset(channel_cols)
        assert {"explanation_json", "review_status", "review_note", "reviewed_at"}.issubset(clip_cols)

        with engine.connect() as conn:
            chan_row = conn.execute(text("SELECT unique_id, priority FROM channels WHERE id = 'c1'")).one()
            clip_row = conn.execute(text("SELECT cut_status, review_status FROM clips WHERE id = 'k1'")).one()
            assert chan_row == ("legacy_shop", "normal")
            assert clip_row == ("READY", "UNREVIEWED")
    finally:
        engine.dispose()

    pg_engine = MagicMock(spec=Engine)
    pg_engine.dialect = dialect()
    pg_conn = pg_engine.begin.return_value.__enter__.return_value
    ensure_cols(pg_engine)
    assert pg_engine.begin.call_count == 1
    assert pg_conn.exec_driver_sql.call_count == 7
    executed_sqls = [call.args[0] for call in pg_conn.exec_driver_sql.call_args_list]
    assert all("ADD COLUMN IF NOT EXISTS" in sql for sql in executed_sqls)


def test_insert_trace_event_supports_sqlite_and_postgres_bindings(tmp_path):
    insert_trace = _symbol(db, "insert_trace_event")
    sqlite_compat = _symbol(db, "sqlite_compat_schema_statements")
    engine = create_engine(f"sqlite:///{tmp_path / 'trace.sqlite'}")
    try:
        with engine.begin() as conn:
            for stmt in sqlite_compat():
                conn.execute(text(stmt))
            conn.execute(
                text("INSERT INTO sessions (id, source_mode, status) VALUES (:id, 'replay', 'STREAMING')"),
                {"id": SESSION_ID},
            )
            payload = {
                "session_id": SESSION_ID,
                "entity_type": "segment",
                "entity_id": "2",
                "stage": "stt_api",
                "service_name": "feature-fanout",
                "status": "SUCCEEDED",
                "metadata_json": {"segment_index": 2, "provider": "mock"},
            }
            original = copy.deepcopy(payload)
            insert_trace(conn, payload)
            assert payload == original

            row = conn.execute(
                text(
                    "SELECT session_id, entity_type, entity_id, stage, service_name, "
                    "status, retry_count, metadata_json "
                    "FROM pipeline_trace_events"
                )
            ).one()
            assert row[:7] == (SESSION_ID, "segment", "2", "stt_api", "feature-fanout", "SUCCEEDED", 0)
            assert json.loads(row[7]) == {"segment_index": 2, "provider": "mock"}

            for bad_payload in (
                payload | {"entity_type": "invalid"},
                payload | {"status": "INVALID"},
                payload | {"stage": ""},
                payload | {"retry_count": -1},
            ):
                with pytest.raises(ValueError):
                    insert_trace(conn, bad_payload)
    finally:
        engine.dispose()

    pg_conn = Mock(spec=Connection)
    pg_conn.dialect = dialect()
    pg_payload = {
        "session_id": SESSION_ID,
        "entity_type": "clip",
        "entity_id": CLIP_ID,
        "stage": "vlm_enrich",
        "service_name": "vlm-worker",
        "status": "RUNNING",
        "metadata_json": {"attempt": 1},
    }
    insert_trace(pg_conn, pg_payload)
    sql, bound = _executed_sql(pg_conn)
    assert "INSERT INTO pipeline_trace_events " in sql
    assert "CAST(" in sql and "AS UUID)" in sql.upper()
    _assert_parameterized(
        sql,
        bound,
        forbidden_literals=[SESSION_ID, CLIP_ID, "vlm_enrich", "vlm-worker"],
        required_values=(SESSION_ID, CLIP_ID, "vlm_enrich", "vlm-worker", "RUNNING"),
    )


def test_engine_session_and_schema_bootstrap(settings):
    engine = db.create_db_engine(settings, echo=False)
    try:
        assert engine.url == make_url(settings.postgres_dsn)
        with db.create_session_factory(engine)() as session:
            assert session.get_bind() is engine
            assert session.expire_on_commit is False
    finally:
        engine.dispose()
    engine_double = MagicMock(spec=Engine)
    connection = engine_double.begin.return_value.__enter__.return_value
    db.bootstrap_schema(engine_double)
    db.bootstrap_schema(engine_double)
    assert engine_double.begin.call_count == 2
    assert connection.exec_driver_sql.call_count == 2
    connection.exec_driver_sql.assert_called_with(db.load_schema_sql(), execution_options={"no_parameters": True})


@pytest.mark.parametrize(("helper_name", "table", "conflict", "payload", "required_value_key"), DB_UPSERT_CASES)
def test_db_upsert_helpers_use_parameterized_postgres_sql(
    helper_name, table, conflict, payload, required_value_key
):
    helper = _symbol(db, helper_name)
    connection = Mock(spec=Connection)
    original = copy.deepcopy(payload)
    helper(connection, payload)
    assert payload == original
    sql, bound = _executed_sql(connection)
    assert f"INSERT INTO {table} " in sql
    assert f"ON CONFLICT {conflict} DO UPDATE SET" in sql
    literals = [value for value in payload.values() if isinstance(value, str) and value]
    _assert_parameterized(
        sql,
        bound,
        forbidden_literals=literals,
        required_values=(payload[required_value_key],),
    )
    if table == "clips":
        assert "id =" not in sql.split("DO UPDATE SET", 1)[1]


def test_update_clip_vlm_uses_parameterized_postgres_sql():
    helper = _symbol(db, "update_clip_vlm")
    connection = Mock(spec=Connection)
    payload = copy.deepcopy(UPDATE_CLIP_VLM_ROW)
    original = copy.deepcopy(payload)
    helper(connection, payload)
    assert payload == original
    sql, bound = _executed_sql(connection)
    assert sql.startswith("UPDATE clips")
    assert "WHERE" in sql
    assert "vlm_status" in sql and "product_name" in sql
    literals = [value for value in payload.values() if isinstance(value, str) and value]
    _assert_parameterized(
        sql,
        bound,
        forbidden_literals=literals,
        required_values=("READY", "Ao thun cotton form rong"),
    )


def test_insert_pipeline_metric_uses_parameterized_postgres_sql():
    helper = _symbol(db, "insert_pipeline_metric")
    connection = Mock(spec=Connection)
    payload = copy.deepcopy(PIPELINE_METRIC_ROW)
    original = copy.deepcopy(payload)
    helper(connection, payload)
    assert payload == original
    sql, bound = _executed_sql(connection)
    assert "INSERT INTO pipeline_metrics " in sql
    assert "ON CONFLICT" not in sql
    literals = [value for value in payload.values() if isinstance(value, str) and value]
    _assert_parameterized(sql, bound, forbidden_literals=literals, required_values=("vlm_enrich",))


def test_kafka_topic_constants_and_default_specs(settings):
    assert _symbol(kafka, "MAX_EVENT_BYTES") == 64 * 1024
    topic_constants = {
        "TOPIC_MEDIA_SEGMENTS": "livestream.media.segments",
        "TOPIC_FRAMES_READY": "livestream.frames.ready",
        "TOPIC_HIGHLIGHTS_SEEDS": "livestream.highlights.seeds",
        "TOPIC_HIGHLIGHTS_READY": "livestream.highlights.ready",
        "TOPIC_CLIPS_CUT": "livestream.clips.cut",
        "TOPIC_CLIPS_READY": "livestream.clips.ready",
        "TOPIC_PIPELINE_DLQ": "livestream.pipeline.dlq",
    }
    for name, expected_value in topic_constants.items():
        assert _symbol(kafka, name) == expected_value
    all_topics = _symbol(kafka, "ALL_TOPICS")
    assert len(all_topics) == 7
    assert set(all_topics) == set(V2_TOPICS)

    topic_spec_cls = _symbol(kafka, "TopicSpec")
    default_topic_specs = _symbol(kafka, "default_topic_specs")
    specs = list(default_topic_specs(settings))
    assert len(specs) == 7
    assert all(isinstance(spec, topic_spec_cls) for spec in specs)
    assert [spec.name for spec in specs] == list(V2_TOPICS)
    assert [spec.num_partitions for spec in specs] == [6, 6, 3, 3, 3, 3, 3]
    assert all(spec.replication_factor == 1 for spec in specs)

    overridden_topics = [f"test.{topic}" for topic in V2_TOPICS]
    overrides = settings.model_dump() | {
        "kafka_segment_partitions": 24,
        "kafka_frames_partitions": 16,
        "kafka_highlight_partitions": 12,
        "kafka_topic_media_segments": overridden_topics[0],
        "kafka_topic_frames_ready": overridden_topics[1],
        "kafka_topic_highlights_seeds": overridden_topics[2],
        "kafka_topic_highlights_ready": overridden_topics[3],
        "kafka_topic_clips_cut": overridden_topics[4],
        "kafka_topic_clips_ready": overridden_topics[5],
        "kafka_topic_dlq": overridden_topics[6],
    }
    overridden_specs = list(default_topic_specs(Settings(**overrides)))
    assert [spec.name for spec in overridden_specs] == overridden_topics
    assert [spec.num_partitions for spec in overridden_specs] == [24, 16, 12, 12, 12, 12, 12]


def test_kafka_reexports_partition_key_helpers():
    key_calls = {
        "media_segment_key": (SESSION_ID.upper(), 8),
        "frames_ready_key": (SESSION_ID.upper(),),
        "highlight_seed_key": (SESSION_ID.upper(),),
        "highlights_ready_key": (SESSION_ID.upper(),),
        "clip_cut_key": (CLIP_ID.upper(),),
        "clips_ready_key": (SESSION_ID.upper(),),
        "dlq_key": (SESSION_ID.upper(),),
    }
    for name, args in key_calls.items():
        kafka_key = _symbol(kafka, name)
        events_key = _symbol(events, name)
        assert kafka_key(*args) == events_key(*args)


def test_kafka_factories_and_topic_bootstrap(settings, monkeypatch):
    specs = list(kafka.default_topic_specs(settings))
    create_producer = _symbol(kafka, "create_producer")
    create_consumer = _symbol(kafka, "create_consumer")
    ensure_topics = _symbol(kafka, "ensure_topics")
    producer_cls, consumer_cls = Mock(), Mock()
    monkeypatch.setattr(kafka, "Producer", producer_cls)
    monkeypatch.setattr(kafka, "Consumer", consumer_cls)

    assert create_producer(settings, **{"linger.ms": 10}) is producer_cls.return_value
    producer_config = _mock_client_config(producer_cls)
    assert producer_config["bootstrap.servers"] == "localhost:29092"
    assert producer_config["enable.idempotence"] is True
    assert producer_config["linger.ms"] == 10

    assert create_consumer(settings, "worker", (specs[0].name,)) is consumer_cls.return_value
    consumer_config = _mock_client_config(consumer_cls)
    assert consumer_config["bootstrap.servers"] == "localhost:29092"
    assert consumer_config["group.id"] == "worker"
    assert consumer_config["auto.offset.reset"] == "earliest"
    assert consumer_config["enable.auto.commit"] is False
    consumer_cls.return_value.subscribe.assert_called_once_with([specs[0].name])

    admin = Mock()
    futures = {spec.name: Mock() for spec in specs}
    admin.create_topics.return_value = futures
    futures[specs[0].name].result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))
    assert ensure_topics(settings, admin) == list(futures)
    assert ensure_topics(settings, admin) == list(futures)
    create_call = admin.create_topics.call_args
    topic_requests = create_call.args[0] if create_call.args else create_call.kwargs["new_topics"]
    assert [(topic.topic, topic.num_partitions) for topic in topic_requests] == [
        (spec.name, spec.num_partitions) for spec in specs
    ]
    futures[specs[0].name].result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        ensure_topics(settings, admin)


def test_publish_serializes_and_checks_delivery():
    publish_event = _symbol(kafka, "publish_event")
    event_cls = _symbol(events, "MediaSegmentEvent")
    topic = _symbol(kafka, "TOPIC_MEDIA_SEGMENTS")
    event = event_cls.model_validate({"session_id": SESSION_ID, **MEDIA_SEGMENT_PAYLOAD})
    producer = Mock()

    encoded = publish_event(producer, topic, SESSION_ID, event)
    produced_topic, produced_key, produced_value, _ = _produce_arguments(producer)
    assert produced_topic == topic
    assert produced_key == SESSION_ID.encode()
    assert produced_value == encoded
    producer.poll.assert_called_once_with(0)
    assert event_cls.model_validate_json(encoded) == event

    producer.flush.reset_mock()
    producer.flush.return_value = 1
    with pytest.raises(TimeoutError):
        publish_event(producer, topic, SESSION_ID, event, flush=True)
    assert producer.flush.called

    def simulate_delivery(_timeout):
        _, _, _, on_delivery = _produce_arguments(producer)
        assert on_delivery is not None
        on_delivery(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE), Mock())
        return 0

    producer.flush.side_effect = simulate_delivery
    with pytest.raises(KafkaException):
        publish_event(producer, topic, SESSION_ID, event, flush=True)


@pytest.mark.parametrize("overflow", [0, 1], ids=["exactly-64-kib", "one-byte-over"])
def test_publish_enforces_the_utf8_wire_size_limit(overflow):
    publish_event = _symbol(kafka, "publish_event")
    max_event_bytes = _symbol(kafka, "MAX_EVENT_BYTES")
    dlq_cls = _symbol(events, "PipelineDlqEvent")
    topic = _symbol(kafka, "TOPIC_PIPELINE_DLQ")
    assert max_event_bytes == 64 * 1024

    base = dlq_cls.model_validate({"session_id": SESSION_ID, **PIPELINE_DLQ_PAYLOAD})
    small = base.model_copy(update={"error_message": "x"})
    overhead = len(small.model_dump_json().encode("utf-8")) - 1
    pairs, remainder = divmod(max_event_bytes + overflow - overhead, 2)
    message = "\u00e9" * pairs + "x" * remainder
    event = base.model_copy(update={"error_message": message})
    assert len(event.model_dump_json().encode("utf-8")) == max_event_bytes + overflow

    producer = Mock()
    if overflow:
        with pytest.raises(ValueError, match="64 KiB"):
            publish_event(producer, topic, SESSION_ID, event)
        producer.produce.assert_not_called()
    else:
        encoded = publish_event(producer, topic, SESSION_ID, event)
        assert len(encoded) == max_event_bytes
        assert dlq_cls.model_validate_json(encoded) == event
        _, produced_key, produced_value, _ = _produce_arguments(producer)
        assert produced_key == SESSION_ID.encode()
        assert produced_value == encoded


def test_compose_profiles_memory_healthchecks_and_wiring():
    services = yaml.safe_load((ROOT / "serving/docker-compose.yml").read_text(encoding="utf-8"))["services"]
    expected_limits = {
        "postgres": "512m", "minio": "512m", "kafka": "768m", "spark-master": "512m", "spark-worker": "2200m",
        "model-service": "1024m", "api": "512m", "collector": "512m", "feature-fanout": "256m",
        "cutter": "384m", "vlm-worker": "256m", "spark-streaming": "1024m", "web": "128m",
    }
    assert {name: services[name]["mem_limit"] for name in expected_limits} == expected_limits
    core = {"postgres", "minio", "minio-init", "kafka", "kafka-init", "spark-master", "spark-worker"}
    assert {name for name, svc in services.items() if "profiles" not in svc} == core
    assert all(services[name]["healthcheck"]["test"] for name in core)
    assert sum(int(services[name]["mem_limit"].removesuffix("m")) for name in core) < 5 * 1024
    steady_state = {name: svc for name, svc in services.items() if name not in {"minio-init", "kafka-init"}}
    assert sum(int(svc["mem_limit"].removesuffix("m")) for svc in steady_state.values()) <= 8704
    assert sum(int(svc["mem_limit"].removesuffix("m")) for svc in services.values()) < 10 * 1024
    assert "./db/schema.sql:/docker-entrypoint-initdb.d/01-schema.sql:ro" in services["postgres"]["volumes"]
    assert services["kafka"]["environment"]["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert "--if-not-exists" in services["kafka-init"]["command"][0]
    for topic_var in (
        "KAFKA_TOPIC_MEDIA_SEGMENTS",
        "KAFKA_TOPIC_FRAMES_READY",
        "KAFKA_TOPIC_HIGHLIGHTS_SEEDS",
        "KAFKA_TOPIC_HIGHLIGHTS_READY",
        "KAFKA_TOPIC_CLIPS_CUT",
        "KAFKA_TOPIC_CLIPS_READY",
        "KAFKA_TOPIC_DLQ",
    ):
        assert topic_var in services["kafka-init"]["command"][0]
        assert topic_var in services["kafka-init"]["environment"]
    assert "--ignore-existing" in services["minio-init"]["command"][0]
    assert "volumes" not in services["minio-init"]
    assert "MINIO_API_CORS_ALLOW_ORIGIN" in services["minio"]["environment"]
    assert "ingest" not in services
    dir_map = {
        "spark-streaming": "spark",
        "feature-fanout": "spark",
        "model-service": "model_service",
        "vlm-worker": "vlm_worker",
    }
    for name in services.keys() - core:
        svc = services[name]
        directory = dir_map.get(name, name)
        assert svc["profiles"] == (["web"] if name == "web" else ["app"])
        build = {"context": "..", "dockerfile": f"serving/{directory}/Dockerfile"}
        if name == "web":
            build["args"] = {"VITE_API_BASE_URL": svc["environment"]["VITE_API_BASE_URL"]}
            assert svc["healthcheck"]["test"][-1] == "http://127.0.0.1:5173/health"
        assert svc["build"] == build
    for worker_name in ("collector", "feature-fanout", "cutter", "vlm-worker"):
        assert services[worker_name]["depends_on"]["kafka-init"]["condition"] == "service_completed_successfully"
    assert "CLIP_CUT_MODE" in services["cutter"]["environment"]
    assert "CLIP_MAX_KEYFRAME_SNAP_SEC" in services["cutter"]["environment"]
    assert (
        services["cutter"]["environment"]["CLIP_MAX_AV_SYNC_DRIFT_SEC"]
        == "${CLIP_MAX_AV_SYNC_DRIFT_SEC:-0.05}"
    )
    assert "STT_PROVIDER" in services["feature-fanout"]["environment"]
    assert "MODEL_SERVICE_URL" in services["feature-fanout"]["environment"]
    assert "VLM_PROVIDER" in services["vlm-worker"]["environment"]
    for expl_key in (
        "EXPLANATION_LLM_PROVIDER",
        "EXPLANATION_LLM_API_KEY",
        "EXPLANATION_LLM_BASE_URL",
        "EXPLANATION_LLM_MODEL",
        "EXPLANATION_LLM_TIMEOUT_SEC",
        "EXPLANATION_LLM_MAX_RETRIES",
        "EXPLANATION_LLM_RATE_LIMIT_RPM",
    ):
        assert expl_key in services["vlm-worker"]["environment"]
    assert services["vlm-worker"].get("extra_hosts") == ["host.docker.internal:host-gateway"]
    bindings = {
        "postgres": ["127.0.0.1:${POSTGRES_HOST_PORT:-5432}:5432"],
        "minio": ["127.0.0.1:${MINIO_HOST_PORT:-9000}:9000", "127.0.0.1:${MINIO_CONSOLE_HOST_PORT:-9001}:9001"],
        "kafka": ["127.0.0.1:${KAFKA_HOST_PORT:-29092}:29092"],
        "spark-master": ["127.0.0.1:${SPARK_UI_HOST_PORT:-8080}:8080"],
        "model-service": ["127.0.0.1:${MODEL_SERVICE_HOST_PORT:-8001}:8001"],
        "api": ["127.0.0.1:${API_HOST_PORT:-8000}:${API_PORT:-8000}"],
        "web": ["127.0.0.1:${WEB_HOST_PORT:-5173}:5173"],
    }
    for name, ports in bindings.items():
        assert services[name]["ports"] == ports
    assert services["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"].endswith(
        "HOST://127.0.0.1:${KAFKA_HOST_PORT:-29092}"
    )
    assert services["api"]["environment"] == {
        "MINIO_PUBLIC_ENDPOINT": "${MINIO_PUBLIC_ENDPOINT:-http://localhost:9000}",
        "CORS_ORIGINS": "${CORS_ORIGINS:-http://localhost:5173}",
        "MODEL_SERVICE_URL": "${MODEL_SERVICE_URL:-http://model-service:8001}",
        "REPLAY_DATA_DIR": "${REPLAY_DATA_DIR:-/data/replay}",
        "REPLAY_DEFAULT_SPEED": "${REPLAY_DEFAULT_SPEED:-4.0}",
    }
    assert services["spark-streaming"]["environment"]["MODEL_SERVICE_URL"] == (
        "${MODEL_SERVICE_URL:-http://model-service:8001}"
    )
    assert "environment" not in services["model-service"]
    assert services["spark-worker"]["volumes"] == services["spark-streaming"]["volumes"]
    m95 = yaml.safe_load((ROOT / "serving/docker-compose.m95.yml").read_text(encoding="utf-8"))["services"]
    assert m95["model-service"]["environment"]["MODEL2_MODE"] == "onnx"
    assert "MODEL_INFERENCE_MODE" not in m95["model-service"]["environment"]
    assert "MODEL_INFERENCE_MODE" not in m95["spark-streaming"]["environment"]
