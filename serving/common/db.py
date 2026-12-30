"""Database connection, schema bootstrap, canonical enums, and transactional write helpers."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine, bindparam, create_engine, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session, sessionmaker

from .config import Settings

SCHEMA_SQL_PATH = Path(__file__).resolve().parents[1] / "db" / "schema.sql"

TABLE_CHANNELS = "channels"
TABLE_SYSTEM_SETTINGS = "system_settings"
TABLE_SESSIONS = "sessions"
TABLE_MEDIA_SEGMENTS = "media_segments"
TABLE_TIMELINE_FRAMES_5S = "timeline_frames_5s"
TABLE_HIGHLIGHT_SEEDS = "highlight_seeds"
TABLE_HIGHLIGHTS = "highlights"
TABLE_CLIPS = "clips"
TABLE_PIPELINE_METRICS = "pipeline_metrics"
TABLE_PIPELINE_TRACE_EVENTS = "pipeline_trace_events"
TABLE_UPLOAD_SESSIONS = "upload_sessions"
TABLE_EXPORT_JOBS = "export_jobs"
SPARK_CHECKPOINT_LAG_SETTING_KEY = "operator.spark_checkpoint_lag"
ALL_TABLES = (
    TABLE_CHANNELS,
    TABLE_SYSTEM_SETTINGS,
    TABLE_SESSIONS,
    TABLE_MEDIA_SEGMENTS,
    TABLE_TIMELINE_FRAMES_5S,
    TABLE_HIGHLIGHT_SEEDS,
    TABLE_HIGHLIGHTS,
    TABLE_CLIPS,
    TABLE_PIPELINE_METRICS,
    TABLE_PIPELINE_TRACE_EVENTS,
    TABLE_UPLOAD_SESSIONS,
    TABLE_EXPORT_JOBS,
)

CHANNEL_PRIORITIES = ("high", "normal", "low")
REVIEW_STATUSES = ("UNREVIEWED", "APPROVED", "REJECTED")
TRACE_ENTITY_TYPES = ("segment", "seed", "clip", "session")
TRACE_STATUSES = ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "RETRYING", "SKIPPED")
UPLOAD_STATUSES = ("INITIATED", "UPLOADING", "VALIDATING", "COMPLETED", "ABORTED", "FAILED", "EXPIRED")
EXPORT_SCOPES = ("selected", "session", "channel")
EXPORT_STATUSES = ("PENDING", "BUILDING", "READY", "FAILED", "EXPIRED")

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


class ChannelPriority(StrEnum):
    high = "high"
    normal = "normal"
    low = "low"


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


class ClipReviewStatus(StrEnum):
    UNREVIEWED = "UNREVIEWED"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class TraceEntityType(StrEnum):
    segment = "segment"
    seed = "seed"
    clip = "clip"
    session = "session"


class TraceEventStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    SKIPPED = "SKIPPED"


class UploadSessionStatus(StrEnum):
    INITIATED = "INITIATED"
    UPLOADING = "UPLOADING"
    VALIDATING = "VALIDATING"
    COMPLETED = "COMPLETED"
    ABORTED = "ABORTED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


class ExportJobScope(StrEnum):
    selected = "selected"
    session = "session"
    channel = "channel"


class ExportJobStatus(StrEnum):
    PENDING = "PENDING"
    BUILDING = "BUILDING"
    READY = "READY"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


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


_CREATE_EXTENSION_RE = re.compile(r"^CREATE\s+EXTENSION\b", flags=re.IGNORECASE)
_ALTER_ADD_COLUMN_IF_NOT_EXISTS_RE = re.compile(
    r"^ALTER\s+TABLE\b.*\bADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\b",
    flags=re.IGNORECASE | re.DOTALL,
)
_DEFAULT_GEN_UUID_RE = re.compile(r"\s+DEFAULT\s+gen_random_uuid\(\)", flags=re.IGNORECASE)
_DEFAULT_NOW_RE = re.compile(r"\bDEFAULT\s+NOW\(\)", flags=re.IGNORECASE)
_EMPTY_JSONB_RE = re.compile(r"'\{\}'::jsonb", flags=re.IGNORECASE)
_BIGSERIAL_PK_RE = re.compile(r"\bBIGSERIAL\s+PRIMARY\s+KEY\b", flags=re.IGNORECASE)

_UPGRADE_SCHEMA_COLUMNS: tuple[tuple[str, str, str], ...] = (
    (
        TABLE_CHANNELS,
        "priority",
        "TEXT NOT NULL DEFAULT 'normal' CHECK (priority IN ('high', 'normal', 'low'))",
    ),
    (TABLE_CHANNELS, "group_name", "TEXT"),
    (TABLE_CHANNELS, "skip_reason", "TEXT"),
    (TABLE_CLIPS, "explanation_json", "JSONB"),
    (
        TABLE_CLIPS,
        "review_status",
        "TEXT NOT NULL DEFAULT 'UNREVIEWED' CHECK (review_status IN ('UNREVIEWED', 'APPROVED', 'REJECTED'))",
    ),
    (TABLE_CLIPS, "review_note", "TEXT"),
    (TABLE_CLIPS, "reviewed_at", "TIMESTAMPTZ"),
)


def _split_sql_statements(sql: str) -> list[str]:
    """Strip SQL '--' line comments and split statements on ';' outside single-quoted strings."""
    statements: list[str] = []
    buf: list[str] = []
    in_single_quote = False
    i = 0
    length = len(sql)
    while i < length:
        ch = sql[i]
        if in_single_quote:
            buf.append(ch)
            if ch == "'":
                if i + 1 < length and sql[i + 1] == "'":
                    buf.append("'")
                    i += 1
                else:
                    in_single_quote = False
        elif ch == "'":
            in_single_quote = True
            buf.append(ch)
        elif ch == "-" and i + 1 < length and sql[i + 1] == "-":
            newline_idx = sql.find("\n", i + 2)
            if newline_idx == -1:
                break
            buf.append("\n")
            i = newline_idx
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf.clear()
        else:
            buf.append(ch)
        i += 1
    trailing = "".join(buf).strip()
    if trailing:
        statements.append(trailing)
    return statements


def sqlite_compat_schema_statements(schema_sql: str | None = None) -> list[str]:
    """Convert the canonical PostgreSQL DDL into SQLite-executable statements."""
    raw_sql = load_schema_sql() if schema_sql is None else schema_sql
    statements: list[str] = []
    for raw_stmt in _split_sql_statements(raw_sql):
        if _CREATE_EXTENSION_RE.match(raw_stmt):
            continue
        if _ALTER_ADD_COLUMN_IF_NOT_EXISTS_RE.match(raw_stmt):
            continue
        stmt = _DEFAULT_GEN_UUID_RE.sub("", raw_stmt)
        stmt = _DEFAULT_NOW_RE.sub("DEFAULT CURRENT_TIMESTAMP", stmt)
        stmt = _EMPTY_JSONB_RE.sub("'{}'", stmt)
        stmt = _BIGSERIAL_PK_RE.sub("INTEGER PRIMARY KEY", stmt).strip()
        if stmt:
            statements.append(stmt)
    return statements


def _dialect_name(target: Engine | Connection) -> str | None:
    dialect_obj = getattr(target, "dialect", None)
    return getattr(dialect_obj, "name", None)


def ensure_schema_columns(engine: Engine) -> None:
    """Safely ensure upgraded channels and clips columns exist on an existing database."""
    with engine.begin() as conn:
        if _dialect_name(engine) == "sqlite":
            existing_cols_by_table: dict[str, set[str] | None] = {}
            for table_name, col_name, col_def in _UPGRADE_SCHEMA_COLUMNS:
                if table_name not in existing_cols_by_table:
                    rows = conn.exec_driver_sql(f"PRAGMA table_info({table_name})").fetchall()
                    existing_cols_by_table[table_name] = {row[1] for row in rows} if rows else None
                cols = existing_cols_by_table[table_name]
                if cols is None or col_name in cols:
                    continue
                conn.exec_driver_sql(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
                cols.add(col_name)
        else:
            for table_name, col_name, col_def in _UPGRADE_SCHEMA_COLUMNS:
                conn.exec_driver_sql(
                    f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col_name} {col_def}"
                )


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

_UPSERT_HIGHLIGHT_SQLITE = text("""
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
""")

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
    explanation_json = :explanation_json,
    updated_at = NOW()
WHERE id = :id AND highlight_id = :highlight_id
""").bindparams(bindparam("explanation_json", type_=JSONB))

_UPDATE_CLIP_VLM_SQLITE = text("""UPDATE clips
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
    explanation_json = :explanation_json,
    updated_at = CURRENT_TIMESTAMP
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

_INSERT_PIPELINE_TRACE_EVENT_PG = text("""
INSERT INTO pipeline_trace_events (
    session_id, entity_type, entity_id, stage, service_name, worker_id, status,
    queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count,
    metadata_json, error_message
)
VALUES (
    CAST(:session_id AS uuid), :entity_type, :entity_id, :stage, :service_name, :worker_id, :status,
    :queued_at, :started_at, :finished_at, :wait_ms, :processing_ms, :retry_count,
    :metadata_json, :error_message
)
""").bindparams(bindparam("metadata_json", type_=JSONB))

_INSERT_PIPELINE_TRACE_EVENT_SQLITE = text("""
INSERT INTO pipeline_trace_events (
    session_id, entity_type, entity_id, stage, service_name, worker_id, status,
    queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count,
    metadata_json, error_message
)
VALUES (
    :session_id, :entity_type, :entity_id, :stage, :service_name, :worker_id, :status,
    :queued_at, :started_at, :finished_at, :wait_ms, :processing_ms, :retry_count,
    :metadata_json, :error_message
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
    params: dict[str, Any] = {**defaults, **payload}
    meta = params.get("metadata")
    if _dialect_name(conn) == "sqlite":
        if meta is not None and not isinstance(meta, str):
            params["metadata"] = json.dumps(meta, ensure_ascii=False)
        conn.execute(_UPSERT_HIGHLIGHT_SQLITE, params)
    else:
        if isinstance(meta, str):
            params["metadata"] = json.loads(meta)
        conn.execute(_UPSERT_HIGHLIGHT, params)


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
        "explanation_json": None,
    }
    params: dict[str, Any] = {**defaults, **payload}
    expl = params.get("explanation_json")
    if _dialect_name(conn) == "sqlite":
        if expl is not None and not isinstance(expl, str):
            params["explanation_json"] = json.dumps(expl, ensure_ascii=False)
        conn.execute(_UPDATE_CLIP_VLM_SQLITE, params)
    else:
        if isinstance(expl, str):
            params["explanation_json"] = json.loads(expl)
        conn.execute(_UPDATE_CLIP_VLM, params)


def insert_pipeline_metric(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Append a 10-stage metric to the caller's current transaction."""
    defaults = {
        "session_id": None,
        "deployment_mode": DeploymentMode.served_ai.value,
        "kafka_lag": None,
        "items_processed": 1,
    }
    conn.execute(_INSERT_PIPELINE_METRIC, {**defaults, **payload})


def insert_trace_event(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Insert a pipeline trace event into pipeline_trace_events across PostgreSQL and SQLite."""
    defaults: dict[str, Any] = {
        "worker_id": None,
        "queued_at": None,
        "started_at": None,
        "finished_at": None,
        "wait_ms": None,
        "processing_ms": None,
        "retry_count": 0,
        "metadata_json": {},
        "error_message": None,
    }
    params: dict[str, Any] = {**defaults, **payload}
    for required_key in ("session_id", "entity_type", "entity_id", "stage", "service_name", "status"):
        value = params.get(required_key)
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ValueError(f"{required_key} is required for pipeline_trace_events")

    if isinstance(params["session_id"], UUID):
        params["session_id"] = str(params["session_id"])
    params["entity_type"] = TraceEntityType(params["entity_type"]).value
    params["status"] = TraceEventStatus(params["status"]).value

    if params["retry_count"] is None:
        params["retry_count"] = 0
    elif int(params["retry_count"]) < 0:
        raise ValueError("retry_count must be non-negative")

    metadata = params["metadata_json"]
    if metadata is None:
        metadata = {}

    if _dialect_name(conn) == "postgresql":
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        params["metadata_json"] = metadata
        conn.execute(_INSERT_PIPELINE_TRACE_EVENT_PG, params)
    else:
        params["metadata_json"] = metadata if isinstance(metadata, str) else json.dumps(metadata, ensure_ascii=False)
        conn.execute(_INSERT_PIPELINE_TRACE_EVENT_SQLITE, params)


_UPSERT_SYSTEM_SETTING_PG = text("""
INSERT INTO system_settings (key, value_json, updated_at)
VALUES (:key, :value_json, NOW())
ON CONFLICT (key) DO UPDATE SET
    value_json = EXCLUDED.value_json,
    updated_at = NOW()
""").bindparams(bindparam("value_json", type_=JSONB))

_UPSERT_SYSTEM_SETTING_SQLITE = text("""
INSERT INTO system_settings (key, value_json, updated_at)
VALUES (:key, :value_json, CURRENT_TIMESTAMP)
ON CONFLICT (key) DO UPDATE SET
    value_json = EXCLUDED.value_json,
    updated_at = CURRENT_TIMESTAMP
""")

_READ_SYSTEM_SETTING = text("SELECT value_json FROM system_settings WHERE key = :key")


def upsert_system_setting(target: Engine | Connection, key: str, value: Any) -> None:
    """Create or update a JSON setting in system_settings across PostgreSQL and SQLite."""
    def _write(conn: Connection) -> None:
        if _dialect_name(conn) == "postgresql":
            pg_val = json.loads(value) if isinstance(value, str) else value
            conn.execute(_UPSERT_SYSTEM_SETTING_PG, {"key": key, "value_json": pg_val})
        else:
            sqlite_val = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
            conn.execute(_UPSERT_SYSTEM_SETTING_SQLITE, {"key": key, "value_json": sqlite_val})

    if isinstance(target, Engine) or (hasattr(target, "connect") and not hasattr(target, "execute")):
        with target.begin() as conn:
            _write(conn)
    else:
        _write(target)


def read_system_setting(target: Engine | Connection, key: str) -> Any | None:
    """Read and parse one JSON value from system_settings, returning None when absent."""
    def _read(conn: Connection) -> Any | None:
        raw = conn.execute(_READ_SYSTEM_SETTING, {"key": key}).scalar_one_or_none()
        if raw is None:
            return None
        return json.loads(raw) if isinstance(raw, str) else raw

    if isinstance(target, Engine) or (hasattr(target, "connect") and not hasattr(target, "execute")):
        with target.connect() as conn:
            return _read(conn)
    return _read(target)
