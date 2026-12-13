"""Typed runtime settings for every serving component.

Each field maps one-to-one to a key in the repository ``.env.example`` (matched case-insensitively),
so containers, tests, and local shells share a single configuration surface.
Defaults are zero-cost mock values and non-secret placeholders only.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


class Settings(BaseSettings):
    """Validated environment configuration (see ``.env.example`` for the canonical key list)."""

    model_config = SettingsConfigDict(extra="ignore", case_sensitive=False)

    # --- Core runtime profile ---
    app_env: str = "local"
    log_level: str = "INFO"

    # --- PostgreSQL ---
    postgres_host: str = "postgres"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = "highlight_db"
    postgres_user: str = "highlight_user"
    postgres_password: str = Field(default="change_me_local_postgres", repr=False)

    # --- MinIO (S3-compatible object storage) ---
    minio_endpoint: str = "http://minio:9000"
    minio_public_endpoint: str = "http://localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = Field(default="change_me_local_minio", repr=False)
    minio_bucket: str = "highlight-lake"
    minio_secure: bool = False
    upload_presigned_expiry_sec: int = Field(default=3600, ge=1)
    upload_max_size_bytes: int = Field(default=5_368_709_120, ge=1)

    # --- Apache Kafka (KRaft mode) ---
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_topic_video_uploaded: str = "livestream.video.uploaded"
    kafka_topic_audio_chunks: str = "livestream.audio.chunks"
    kafka_topic_highlights_ready: str = "livestream.highlights.ready"
    kafka_topic_clips_ready: str = "livestream.clips.ready"
    kafka_topic_dlq: str = "livestream.pipeline.dlq"
    kafka_chunk_partitions: int = Field(default=6, ge=1)

    # --- Apache Spark Structured Streaming ---
    spark_master_url: str = "spark://spark-master:7077"
    spark_worker_memory: str = "2g"
    spark_worker_cores: int = Field(default=2, ge=1)
    spark_executor_memory: str = "1536m"
    spark_trigger_interval: str = "5 seconds"
    spark_watermark_delay: str = "120 seconds"
    spark_checkpoint_dir: str = "/tmp/spark-checkpoints"
    spark_completed_state_ttl_sec: int = Field(default=3600, ge=1)
    spark_stalled_state_ttl_sec: int = Field(default=86400, ge=1)

    # --- Audio chunking and clip cutting ---
    chunk_duration_sec: int = Field(default=30, ge=1)
    chunk_overlap_sec: int = Field(default=5, ge=0)
    audio_sample_rate_hz: Literal[16000] = 16000
    clip_cut_mode: Literal["stream_copy", "accurate_reencode"] = "stream_copy"
    clip_max_keyframe_snap_sec: float = Field(default=2.0, ge=0.0)
    clip_merge_gap_sec: float = Field(default=10.0, ge=0.0)
    clip_min_duration_sec: float = Field(default=5.0, ge=0.0)

    # --- Third-party commercial STT provider ---
    stt_provider: Literal["mock", "deepgram", "google", "azure"] = "mock"
    stt_language: str = "vi"
    stt_timeout_sec: float = Field(default=60.0, gt=0.0)
    stt_max_retries: int = Field(default=3, ge=0)
    deepgram_api_key: str = Field(default="", repr=False)
    google_application_credentials: str = ""
    azure_speech_key: str = Field(default="", repr=False)
    azure_speech_region: str = ""

    # --- Served AI model inference service ---
    model_inference_mode: Literal["mock", "http"] = "mock"
    model_service_url: str = "http://model-service:8001"
    model_artifact_uri: str = "s3://highlight-lake/models/active/model.pt"
    model_version: str = "v1-mock"
    model_window_segments: int = Field(default=64, ge=1)
    model_window_stride: int = Field(default=32, ge=1)
    model_confidence_threshold: float = Field(default=0.50, ge=0.0, le=1.0)

    # --- FastAPI and React/Vite web workspace ---
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)
    cors_origins: str = "http://localhost:5173"
    vite_api_base_url: str = "http://localhost:8000"

    @field_validator("audio_sample_rate_hz", mode="before")
    @classmethod
    def _parse_sample_rate_env(cls, value: object) -> object:
        return 16000 if value == "16000" else value

    @model_validator(mode="after")
    def _validate_cross_field_rules(self) -> Settings:
        if self.chunk_overlap_sec >= self.chunk_duration_sec:
            raise ValueError("chunk_overlap_sec must be smaller than chunk_duration_sec")
        if self.model_window_stride > self.model_window_segments:
            raise ValueError("model_window_stride must not exceed model_window_segments")
        return self

    @property
    def postgres_dsn(self) -> str:
        """SQLAlchemy 2 DSN for the psycopg 3 driver with the password escaped safely."""
        url = URL.create(
            "postgresql+psycopg",
            username=self.postgres_user,
            password=self.postgres_password,
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )
        return url.render_as_string(hide_password=False)

    @property
    def cors_origin_list(self) -> list[str]:
        """Comma-separated ``CORS_ORIGINS`` split into a clean list of origins."""
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]



@lru_cache
def get_settings() -> Settings:
    """Return the process-wide cached settings instance."""
    return Settings()
