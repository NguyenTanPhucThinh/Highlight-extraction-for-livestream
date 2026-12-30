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
    app_env: str = "development"
    log_level: str = "INFO"

    # --- PostgreSQL ---
    postgres_host: str = "localhost"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = "highlight_db"
    postgres_user: str = "highlight_user"
    postgres_password: str = Field(default="highlight_dev_password", repr=False)

    # --- MinIO (S3-compatible object storage) ---
    minio_endpoint: str = "http://localhost:9000"
    minio_public_endpoint: str = "http://localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = Field(default="minioadmin_dev_password", repr=False)
    minio_bucket: str = "highlight-lake"
    minio_secure: bool = False

    # --- Apache Kafka (KRaft mode, 7 claim-check topics) ---
    kafka_bootstrap_servers: str = "localhost:29092"
    kafka_topic_media_segments: str = "livestream.media.segments"
    kafka_topic_frames_ready: str = "livestream.frames.ready"
    kafka_topic_highlights_seeds: str = "livestream.highlights.seeds"
    kafka_topic_highlights_ready: str = "livestream.highlights.ready"
    kafka_topic_clips_cut: str = "livestream.clips.cut"
    kafka_topic_clips_ready: str = "livestream.clips.ready"
    kafka_topic_dlq: str = "livestream.pipeline.dlq"
    kafka_segment_partitions: int = Field(default=6, ge=1)
    kafka_frames_partitions: int = Field(default=6, ge=1)
    kafka_highlight_partitions: int = Field(default=3, ge=1)

    # --- Tier 0A: auto-monitored live collector and live replay ---
    collector_max_concurrent_channels: int = Field(default=2, ge=1)
    collector_poll_interval_sec: int = Field(default=30, ge=5)
    collector_lease_ttl_sec: int = Field(default=90, ge=1)
    collector_reload_interval_sec: int = Field(default=5, ge=1)
    sign_api_key: str = Field(default="", repr=False)
    tiktok_sessionid: str = Field(default="", repr=False)
    replay_default_speed: float = Field(default=4.0, gt=0.0)
    replay_data_dir: str = "/data/replay"

    # --- Rolling segments, 5s frames and audio ---
    seg_duration_sec: int = Field(default=10, ge=1)
    frame_sec: int = Field(default=5, ge=1)
    images_per_frame: int = Field(default=1, ge=1, le=5)
    audio_overlap_sec: float = Field(default=2.0, ge=0.0)
    audio_sample_rate_hz: Literal[16000] = 16000

    # --- Apache Spark Structured Streaming ---
    spark_master_url: str = "spark://spark-master:7077"
    spark_worker_memory: str = "2g"
    spark_worker_cores: int = Field(default=2, ge=1)
    spark_executor_memory: str = "1g"
    spark_trigger_interval: str = "5 seconds"
    spark_watermark_delay: str = "60 seconds"
    spark_checkpoint_dir: str = "/tmp/spark-checkpoints"
    segment_join_timeout_sec: int = Field(default=30, ge=1)
    spark_completed_state_ttl_sec: int = Field(default=3600, ge=0)
    spark_stalled_state_ttl_sec: int = Field(default=86400, ge=0)

    # --- Tier 0B: pluggable commercial STT provider and hallucination filter ---
    stt_provider: Literal["mock", "deepgram", "google", "azure"] = "mock"
    stt_language: str = "vi"
    stt_timeout_sec: float = Field(default=60.0, gt=0.0)
    stt_max_retries: int = Field(default=3, ge=0)
    stt_hallucination_filter_enabled: bool = True
    stt_hallucination_max_repeat: int = Field(default=3, ge=1)
    stt_hallucination_blocklist: str = "dang ky kenh,la la school,cam on cac ban da xem"
    deepgram_api_key: str = Field(default="", repr=False)
    deepgram_model: str = "nova-3"
    google_application_credentials: str = Field(default="", repr=False)
    azure_speech_key: str = Field(default="", repr=False)
    azure_speech_region: str = ""

    # --- Served AI model inference service (encoder, model2 and expansion) ---
    model_service_url: str = "http://localhost:8001"
    encoder_mode: Literal["mock", "pytorch", "onnx"] = "mock"
    encoder_model_version: str = "siglip-base-patch16-224"
    encoder_artifact_uri: str = "s3://highlight-lake/models/active/encoder/siglip-base-patch16-224"
    text_encoder_mode: Literal["mock", "pytorch", "onnx"] = "mock"
    text_encoder_model_version: str = "phobert-base"
    text_encoder_artifact_uri: str = "s3://highlight-lake/models/active/text_encoder/phobert-base"
    enable_speech_embedding: bool = True
    enable_comment_embedding: bool = True
    model2_mode: Literal["mock", "pytorch", "onnx"] = "mock"
    model2_model_version: str = "model2-v1-mock"
    model2_artifact_uri: str = "s3://highlight-lake/models/active/model2/model2.onnx"
    model2_ctx_frames: int = Field(default=12, ge=1)
    expansion_head_path: str = "models/active/expansion/expansion_head.json"

    # --- Pipeline 1 and 2: highlight runs, expansion and zero-edit clip cutting ---
    highlight_seed_threshold: float = Field(default=0.5, ge=0.0, le=1.0)
    highlight_run_gap_frames: int = Field(default=2, ge=0)
    highlight_run_min_frames: int = Field(default=3, ge=1)
    highlight_run_max_frames: int = Field(default=12, ge=1)
    clip_min_duration_sec: float = Field(default=20.0, ge=0.0)
    clip_max_duration_sec: float = Field(default=300.0, gt=0.0)
    clip_cut_mode: Literal["stream_copy", "accurate_reencode"] = "stream_copy"
    clip_max_keyframe_snap_sec: float = Field(default=3.5, ge=0.0)
    clip_max_av_sync_drift_sec: float = Field(default=0.05, ge=0.0)

    # --- Pipeline 3: async post-clip VLM enrichment ---
    vlm_provider: Literal["mock", "gemini", "openai_compatible"] = "mock"
    vlm_api_key: str = Field(default="", repr=False)
    vlm_base_url: str = ""
    vlm_model: str = "gemini-2.5-flash"
    vlm_timeout_sec: float = Field(default=30.0, gt=0.0)
    vlm_max_retries: int = Field(default=3, ge=0)
    vlm_rate_limit_rpm: int = Field(default=30, ge=1)

    # --- Pipeline 3: async post-clip explanation LLM enrichment ---
    explanation_llm_provider: Literal["mock", "gemini", "openai_compatible", "disabled"] = "mock"
    explanation_llm_api_key: str = Field(default="", repr=False)
    explanation_llm_base_url: str = ""
    explanation_llm_model: str = "codex"
    explanation_llm_timeout_sec: float = Field(default=60.0, gt=0.0)
    explanation_llm_max_retries: int = Field(default=3, ge=0)
    explanation_llm_rate_limit_rpm: int = Field(default=30, ge=1)

    # --- FastAPI and React/Vite web workspace ---
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)
    cors_origins: str = "http://localhost:5173"
    vite_api_base_url: str = "http://localhost:8000"

    # --- Uploads and async zip exports ---
    max_upload_bytes: int = Field(default=2 * 1024 * 1024 * 1024, gt=0)
    upload_chunk_size_bytes: int = Field(default=8 * 1024 * 1024, gt=0)
    upload_retention_hours: int = Field(default=72, ge=1)
    export_zip_ttl_hours: int = Field(default=24, ge=1)

    @field_validator("audio_sample_rate_hz", mode="before")
    @classmethod
    def _parse_sample_rate_env(cls, value: object) -> object:
        return 16000 if value == "16000" else value

    @model_validator(mode="after")
    def _validate_cross_field_rules(self) -> Settings:
        if self.frame_sec > self.seg_duration_sec or self.seg_duration_sec % self.frame_sec != 0:
            raise ValueError("seg_duration_sec must be a positive multiple of frame_sec")
        if self.audio_overlap_sec >= self.seg_duration_sec:
            raise ValueError("audio_overlap_sec must be smaller than seg_duration_sec")
        if self.highlight_run_min_frames > self.highlight_run_max_frames:
            raise ValueError("highlight_run_min_frames must not exceed highlight_run_max_frames")
        if self.highlight_run_gap_frames >= self.highlight_run_min_frames:
            raise ValueError("highlight_run_gap_frames must be smaller than highlight_run_min_frames")
        if self.clip_min_duration_sec >= self.clip_max_duration_sec:
            raise ValueError("clip_min_duration_sec must be smaller than clip_max_duration_sec")
        if self.collector_lease_ttl_sec <= self.collector_reload_interval_sec:
            raise ValueError("collector_lease_ttl_sec must exceed collector_reload_interval_sec")
        if self.upload_chunk_size_bytes > self.max_upload_bytes:
            raise ValueError("upload_chunk_size_bytes must not exceed max_upload_bytes")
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
