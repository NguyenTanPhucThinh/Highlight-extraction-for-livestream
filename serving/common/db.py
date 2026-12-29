"""Database connection, schema bootstrap, canonical enums, and transactional write helpers."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any

from sqlalchemy import Connection, Engine, bindparam, create_engine, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session, sessionmaker

from .config import Settings

SCHEMA_SQL_PATH = Path(__file__).resolve().parents[1] / "db" / "schema.sql"

TABLE_CHANNELS = "channels"
TABLE_SESSIONS = "sessions"
TABLE_MEDIA_SEGMENTS = "media_segments"
TABLE_TIMELINE_FRAMES_5S = "timeline_frames_5s"
TABLE_HIGHLIGHT_SEEDS = "highlight_seeds"
TABLE_HIGHLIGHTS = "highlights"
TABLE_CLIPS = "clips"
TABLE_PIPELINE_METRICS = "pipeline_metrics"
ALL_TABLES = (
    TABLE_CHANNELS,
    TABLE_SESSIONS,
    TABLE_MEDIA_SEGMENTS,
    TABLE_TIMELINE_FRAMES_5S,
    TABLE_HIGHLIGHT_SEEDS,
    TABLE_HIGHLIGHTS,
    TABLE_CLIPS,
    TABLE_PIPELINE_METRICS,
)

PIPELINE_METRIC_STAGES = (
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


class ChannelLiveStatus(StrEnum):
    OFFLINE = "OFFLINE"
    LIVE = "LIVE"
    RECORDING = "RECORDING"
    ERROR = "ERROR"


class SessionSourceMode(StrEnum):
    live = "live"
    replay = "replay"


class SessionStatus(StrEnum):
    RECORDING = "RECORDING"
    STREAMING = "STREAMING"
    FINALIZING = "FINALIZING"
    READY = "READY"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"


class WsStatus(StrEnum):
    CONNECTED = "CONNECTED"
    DEGRADED = "DEGRADED"
    REPLAY = "REPLAY"
    DISCONNECTED = "DISCONNECTED"


class SegmentStatus(StrEnum):
    COLLECTED = "COLLECTED"
    FEATURES_READY = "FEATURES_READY"
    SCORED = "SCORED"
    FAILED = "FAILED"


class SeedStatus(StrEnum):
    PENDING = "PENDING"
    EXPANDED = "EXPANDED"
    SKIPPED_COVERED = "SKIPPED_COVERED"
    DROPPED_SHORT = "DROPPED_SHORT"


class ExpansionMode(StrEnum):
    learned = "learned"
    fixed = "fixed"


class ClipCutStatus(StrEnum):
    READY = "READY"
    FAILED = "FAILED"


class ClipCutMode(StrEnum):
    stream_copy = "stream_copy"
    accurate_reencode = "accurate_reencode"


class ClipVlmStatus(StrEnum):
    PENDING = "PENDING"
    READY = "READY"
    FAILED = "FAILED"


class PipelineMetricStage(StrEnum):
    collect_segment = "collect_segment"
    stt_api = "stt_api"
    feature_encode = "feature_encode"
    model2_predict = "model2_predict"
    expand_clip = "expand_clip"
    spark_microbatch = "spark_microbatch"
    clip_cut = "clip_cut"
    vlm_enrich = "vlm_enrich"
    end_to_end_cut = "end_to_end_cut"
    end_to_end_vlm = "end_to_end_vlm"


class DeploymentMode(StrEnum):
    served_ai = "served_ai"
    embedded_ai = "embedded_ai"


def create_db_engine(settings: Settings, **engine_kwargs: Any) -> Engine:
    """Create a psycopg-backed SQLAlchemy engine with connection liveness checks."""
    options = {"pool_pre_ping": True, **engine_kwargs}
    return create_engine(settings.postgres_dsn, **options)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return sessions that retain loaded values after commit."""
    return sessionmaker(bind=engine, expire_on_commit=False)


def load_schema_sql(schema_path: Path = SCHEMA_SQL_PATH) -> str:
    """Read the same idempotent DDL used by the PostgreSQL container."""
    return schema_path.read_text(encoding="utf-8")


def bootstrap_schema(engine: Engine, schema_path: Path = SCHEMA_SQL_PATH) -> None:
    """Apply the idempotent schema in a single transaction."""
    with engine.begin() as conn:
        conn.exec_driver_sql(load_schema_sql(schema_path), execution_options={"no_parameters": True})


_UPSERT_MEDIA_SEGMENT = text("""
INSERT INTO media_segments (
    session_id, segment_index, actual_start_sec, actual_end_sec, audio_overlap_sec,
    is_final_segment, video_ts_uri, audio_flac_uri, frames_tar_uri, events_jsonl_uri,
    status, stt_latency_ms, encode_latency_ms, error_message
)
VALUES (
    :session_id, :segment_index, :actual_start_sec, :actual_end_sec, :audio_overlap_sec,
    :is_final_segment, :video_ts_uri, :audio_flac_uri, :frames_tar_uri, :events_jsonl_uri,
    :status, :stt_latency_ms, :encode_latency_ms, :error_message
)
ON CONFLICT (session_id, segment_index) DO UPDATE SET
    actual_start_sec = EXCLUDED.actual_start_sec,
    actual_end_sec = EXCLUDED.actual_end_sec,
    audio_overlap_sec = EXCLUDED.audio_overlap_sec,
    is_final_segment = EXCLUDED.is_final_segment,
    video_ts_uri = EXCLUDED.video_ts_uri,
    audio_flac_uri = EXCLUDED.audio_flac_uri,
    frames_tar_uri = EXCLUDED.frames_tar_uri,
    events_jsonl_uri = EXCLUDED.events_jsonl_uri,
    status = EXCLUDED.status,
    stt_latency_ms = EXCLUDED.stt_latency_ms,
    encode_latency_ms = EXCLUDED.encode_latency_ms,
    error_message = EXCLUDED.error_message,
    updated_at = NOW()
""")

_UPSERT_TIMELINE_FRAME_5S = text("""
INSERT INTO timeline_frames_5s (
    session_id, frame_index, segment_index, start_sec, end_sec, has_image, has_chat,
    frames_tar_uri, frame_entry, comments_count, sales_keywords_count, likes_count,
    gift_diamonds, shares_count, follows_count, joins_count, viewer_count,
    shopping_events_count, model2_score, is_positive
)
VALUES (
    :session_id, :frame_index, :segment_index, :start_sec, :end_sec, :has_image, :has_chat,
    :frames_tar_uri, :frame_entry, :comments_count, :sales_keywords_count, :likes_count,
    :gift_diamonds, :shares_count, :follows_count, :joins_count, :viewer_count,
    :shopping_events_count, :model2_score, :is_positive
)
ON CONFLICT (session_id, frame_index) DO UPDATE SET
    segment_index = EXCLUDED.segment_index,
    start_sec = EXCLUDED.start_sec,
    end_sec = EXCLUDED.end_sec,
    has_image = EXCLUDED.has_image,
    has_chat = EXCLUDED.has_chat,
    frames_tar_uri = EXCLUDED.frames_tar_uri,
    frame_entry = EXCLUDED.frame_entry,
    comments_count = EXCLUDED.comments_count,
    sales_keywords_count = EXCLUDED.sales_keywords_count,
    likes_count = EXCLUDED.likes_count,
    gift_diamonds = EXCLUDED.gift_diamonds,
    shares_count = EXCLUDED.shares_count,
    follows_count = EXCLUDED.follows_count,
    joins_count = EXCLUDED.joins_count,
    viewer_count = EXCLUDED.viewer_count,
    shopping_events_count = EXCLUDED.shopping_events_count,
    model2_score = EXCLUDED.model2_score,
    is_positive = EXCLUDED.is_positive
""")

_UPSERT_HIGHLIGHT_SEED = text("""
INSERT INTO highlight_seeds (
    id, session_id, run_start_frame, run_end_frame, seed_frame, seed_sec,
    run_frame_count, confidence, model_version, status
)
VALUES (
    :id, :session_id, :run_start_frame, :run_end_frame, :seed_frame, :seed_sec,
    :run_frame_count, :confidence, :model_version, :status
)
ON CONFLICT (id) DO UPDATE SET
    run_start_frame = EXCLUDED.run_start_frame,
    run_end_frame = EXCLUDED.run_end_frame,
    seed_frame = EXCLUDED.seed_frame,
    seed_sec = EXCLUDED.seed_sec,
    run_frame_count = EXCLUDED.run_frame_count,
    confidence = EXCLUDED.confidence,
    model_version = EXCLUDED.model_version,
    status = EXCLUDED.status
""")

_UPSERT_HIGHLIGHT = text("""
INSERT INTO highlights (
    id, session_id, batch_seq, source_seed_id, start_sec, end_sec,
    confidence, expansion_mode, head_version, metadata
)
VALUES (
    :id, :session_id, :batch_seq, :source_seed_id, :start_sec, :end_sec,
    :confidence, :expansion_mode, :head_version, :metadata
)
ON CONFLICT (id) DO UPDATE SET
    batch_seq = EXCLUDED.batch_seq,
    source_seed_id = EXCLUDED.source_seed_id,
    start_sec = EXCLUDED.start_sec,
    end_sec = EXCLUDED.end_sec,
    confidence = EXCLUDED.confidence,
    expansion_mode = EXCLUDED.expansion_mode,
    head_version = EXCLUDED.head_version,
    metadata = EXCLUDED.metadata
""").bindparams(bindparam("metadata", type_=JSONB))

_UPSERT_CLIP_CUT = text("""
INSERT INTO clips (
    id, session_id, highlight_id, cut_status, cut_error, clip_minio_uri, cut_mode,
    actual_start_sec, actual_end_sec, duration_sec, file_size_bytes, cut_latency_ms
)
VALUES (
    COALESCE(CAST(:id AS uuid), gen_random_uuid()), :session_id, :highlight_id, :cut_status,
    :cut_error, :clip_minio_uri, :cut_mode, :actual_start_sec, :actual_end_sec, :duration_sec,
    :file_size_bytes, :cut_latency_ms
)
ON CONFLICT (highlight_id) DO UPDATE SET
    cut_status = EXCLUDED.cut_status,
    cut_error = EXCLUDED.cut_error,
    clip_minio_uri = EXCLUDED.clip_minio_uri,
    cut_mode = EXCLUDED.cut_mode,
    actual_start_sec = EXCLUDED.actual_start_sec,
    actual_end_sec = EXCLUDED.actual_end_sec,
    duration_sec = EXCLUDED.duration_sec,
    file_size_bytes = EXCLUDED.file_size_bytes,
    cut_latency_ms = EXCLUDED.cut_latency_ms,
    updated_at = NOW()
""")

_UPDATE_CLIP_VLM = text("""UPDATE clips
SET vlm_status = :vlm_status,
    product_name = :product_name,
    price_text = :price_text,
    promo_text = :promo_text,
    product_confidence = :product_confidence,
    product_image_uri = :product_image_uri,
    best_frame_index = :best_frame_index,
    vlm_model = :vlm_model,
    vlm_latency_ms = :vlm_latency_ms,
    vlm_error = :vlm_error,
    updated_at = NOW()
WHERE id = :id AND highlight_id = :highlight_id
""")

_INSERT_PIPELINE_METRIC = text("""
INSERT INTO pipeline_metrics (
    session_id, stage, deployment_mode, duration_ms, kafka_lag, items_processed
)
VALUES (
    :session_id, :stage, :deployment_mode, :duration_ms, :kafka_lag, :items_processed
)
""")


def upsert_media_segment(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update one rolling segment keyed by (session_id, segment_index)."""
    defaults = {
        "audio_overlap_sec": 2.0,
        "is_final_segment": False,
        "status": SegmentStatus.COLLECTED.value,
        "stt_latency_ms": None,
        "encode_latency_ms": None,
        "error_message": None,
    }
    conn.execute(_UPSERT_MEDIA_SEGMENT, {**defaults, **payload})


def upsert_timeline_frame_5s(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update one 5-second timeline frame keyed by (session_id, frame_index)."""
    defaults = {
        "has_image": True,
        "has_chat": True,
        "comments_count": 0,
        "sales_keywords_count": 0,
        "likes_count": 0,
        "gift_diamonds": 0,
        "shares_count": 0,
        "follows_count": 0,
        "joins_count": 0,
        "viewer_count": 0,
        "shopping_events_count": 0,
        "model2_score": None,
        "is_positive": False,
    }
    conn.execute(_UPSERT_TIMELINE_FRAME_5S, {**defaults, **payload})


def upsert_highlight_seed(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update a deterministic UUIDv5 seed keyed by id."""
    defaults = {"status": SeedStatus.PENDING.value}
    conn.execute(_UPSERT_HIGHLIGHT_SEED, {**defaults, **payload})


def upsert_highlight(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update a deterministic UUIDv5 highlight keyed by id."""
    defaults = {"batch_seq": 0, "metadata": {}}
    conn.execute(_UPSERT_HIGHLIGHT, {**defaults, **payload})


def upsert_clip_cut(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update a clip cut result keyed by UNIQUE(highlight_id), preserving clip id."""
    defaults = {"id": None, "cut_error": None}
    conn.execute(_UPSERT_CLIP_CUT, {**defaults, **payload})


def update_clip_vlm(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Persist asynchronous Pipeline 3 VLM enrichment without blocking clip playback."""
    defaults = {
        "product_name": None,
        "price_text": None,
        "promo_text": None,
        "product_confidence": None,
        "product_image_uri": None,
        "best_frame_index": None,
        "vlm_model": None,
        "vlm_latency_ms": None,
        "vlm_error": None,
    }
    conn.execute(_UPDATE_CLIP_VLM, {**defaults, **payload})


def insert_pipeline_metric(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Append a 10-stage metric to the caller's current transaction."""
    defaults = {
        "session_id": None,
        "deployment_mode": DeploymentMode.served_ai.value,
        "kafka_lag": None,
        "items_processed": 1,
    }
    conn.execute(_INSERT_PIPELINE_METRIC, {**defaults, **payload})
