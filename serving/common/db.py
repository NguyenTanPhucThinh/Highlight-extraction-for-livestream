"""Database connection, bootstrap, and transactional write helpers."""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from sqlalchemy import Connection, Engine, bindparam, create_engine, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session, sessionmaker

from .config import Settings

SCHEMA_SQL_PATH = Path(__file__).resolve().parents[1] / "db" / "schema.sql"


def create_db_engine(settings: Settings, **engine_kwargs: Any) -> Engine:
    """Create a psycopg-backed SQLAlchemy engine with connection liveness checks."""
    options = {"pool_pre_ping": True, **engine_kwargs}
    return create_engine(settings.postgres_dsn, **options)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return sessions that retain loaded values after commit."""
    return sessionmaker(bind=engine, expire_on_commit=False)


def load_schema_sql(schema_path: Path = SCHEMA_SQL_PATH) -> str:
    """Read the same DDL used by the PostgreSQL container."""
    return schema_path.read_text(encoding="utf-8")


def bootstrap_schema(engine: Engine, schema_path: Path = SCHEMA_SQL_PATH) -> None:
    """Apply the idempotent schema in a single transaction."""
    with engine.begin() as conn:
        conn.exec_driver_sql(load_schema_sql(schema_path), execution_options={"no_parameters": True})


_UPSERT_CHUNK = text("""
    INSERT INTO video_chunks (job_id, chunk_index, chunk_start_sec, chunk_end_sec, overlap_sec,
                              audio_minio_uri, status, stt_latency_ms, error_message)
    VALUES (:job_id, :chunk_index, :chunk_start_sec, :chunk_end_sec, :overlap_sec,
            :audio_minio_uri, :status, :stt_latency_ms, :error_message)
    ON CONFLICT (job_id, chunk_index) DO UPDATE SET
        chunk_start_sec = EXCLUDED.chunk_start_sec,
        chunk_end_sec = EXCLUDED.chunk_end_sec,
        overlap_sec = EXCLUDED.overlap_sec,
        audio_minio_uri = EXCLUDED.audio_minio_uri,
        status = EXCLUDED.status,
        stt_latency_ms = EXCLUDED.stt_latency_ms,
        error_message = EXCLUDED.error_message,
        updated_at = NOW()
""")

_UPSERT_SEGMENT = text("""
    INSERT INTO transcript_segments (job_id, chunk_index, segment_index, start_sec, end_sec, text, confidence)
    VALUES (:job_id, :chunk_index, :segment_index, :start_sec, :end_sec, :text, :confidence)
    ON CONFLICT (job_id, segment_index) DO UPDATE SET
        chunk_index = EXCLUDED.chunk_index,
        start_sec = EXCLUDED.start_sec,
        end_sec = EXCLUDED.end_sec,
        text = EXCLUDED.text,
        confidence = EXCLUDED.confidence
""")

_UPSERT_HIGHLIGHT = text("""
    INSERT INTO highlights (id, job_id, batch_seq, start_sec, end_sec, confidence, label, model_version, metadata)
    VALUES (:id, :job_id, :batch_seq, :start_sec, :end_sec, :confidence, :label, :model_version, :metadata)
    ON CONFLICT (id) DO UPDATE SET
        batch_seq = EXCLUDED.batch_seq,
        start_sec = EXCLUDED.start_sec,
        end_sec = EXCLUDED.end_sec,
        confidence = EXCLUDED.confidence,
        label = EXCLUDED.label,
        model_version = EXCLUDED.model_version,
        metadata = EXCLUDED.metadata
""").bindparams(bindparam("metadata", type_=JSONB))

_UPSERT_CLIP = text("""
    INSERT INTO clips (id, job_id, highlight_id, clip_minio_uri, cut_mode, actual_start_sec, actual_end_sec,
                       duration_sec, file_size_bytes, cut_latency_ms)
    VALUES (COALESCE(CAST(:id AS uuid), gen_random_uuid()), :job_id, :highlight_id, :clip_minio_uri, :cut_mode,
            :actual_start_sec, :actual_end_sec, :duration_sec, :file_size_bytes, :cut_latency_ms)
    ON CONFLICT (highlight_id) DO UPDATE SET
        clip_minio_uri = EXCLUDED.clip_minio_uri,
        cut_mode = EXCLUDED.cut_mode,
        actual_start_sec = EXCLUDED.actual_start_sec,
        actual_end_sec = EXCLUDED.actual_end_sec,
        duration_sec = EXCLUDED.duration_sec,
        file_size_bytes = EXCLUDED.file_size_bytes,
        cut_latency_ms = EXCLUDED.cut_latency_ms
""")

_INSERT_METRIC = text("""
    INSERT INTO pipeline_metrics (job_id, stage, deployment_mode, duration_ms, kafka_lag, items_processed)
    VALUES (:job_id, :stage, :deployment_mode, :duration_ms, :kafka_lag, :items_processed)
""")


def upsert_video_chunk(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update one chunk per job and chunk index."""
    conn.execute(_UPSERT_CHUNK, {"stt_latency_ms": None, "error_message": None, **payload})


def upsert_transcript_segment(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update one transcript segment per job and segment index."""
    conn.execute(_UPSERT_SEGMENT, {"confidence": None, **payload})


def upsert_highlight(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update a highlight using the caller's deterministic ID."""
    conn.execute(_UPSERT_HIGHLIGHT, {"batch_seq": 0, "label": "highlight", "metadata": {}, **payload})


def upsert_clip(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Create or update a clip while preserving the existing clip ID on retries."""
    conn.execute(_UPSERT_CLIP, {"id": None, **payload})


def insert_pipeline_metric(conn: Connection, payload: Mapping[str, Any]) -> None:
    """Append a metric to the caller's current transaction."""
    defaults = {"job_id": None, "deployment_mode": "served_ai", "kafka_lag": None, "items_processed": 1}
    conn.execute(_INSERT_METRIC, {**defaults, **payload})
