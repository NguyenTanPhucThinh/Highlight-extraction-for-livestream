# PostgreSQL Database Schema Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Engine:** PostgreSQL 16 (`highlight_db`)
> **Scope:** Open single-workspace runtime state (no `users` or RBAC tables)

---

## 1. Entity Relationship Overview

```text
jobs (1) ──< video_chunks (N)
jobs (1) ──< transcript_segments (N)
jobs (1) ──< highlights (N) ── (1) clips
jobs (1) ──< pipeline_metrics (N)
```

---

## 2. Canonical DDL Specification

```sql
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE jobs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_filename     TEXT NOT NULL,
    video_minio_uri     TEXT NOT NULL,
    duration_sec        DOUBLE PRECISION,
    file_size_bytes     BIGINT NOT NULL,
    status              TEXT NOT NULL CHECK (
        status IN ('UPLOADED', 'CHUNKING', 'STREAMING', 'CUTTING', 'READY', 'FAILED')
    ),
    total_chunks         INTEGER NOT NULL DEFAULT 0,
    processed_chunks     INTEGER NOT NULL DEFAULT 0,
    highlights_finalized BOOLEAN NOT NULL DEFAULT FALSE,
    expected_clips       INTEGER,
    error_message        TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ
);

CREATE TABLE video_chunks (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    chunk_index         INTEGER NOT NULL,
    chunk_start_sec     DOUBLE PRECISION NOT NULL,
    chunk_end_sec       DOUBLE PRECISION NOT NULL,
    overlap_sec         DOUBLE PRECISION NOT NULL,
    audio_minio_uri     TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (
        status IN ('PENDING', 'TRANSCRIBED', 'CLASSIFIED', 'FAILED')
    ),
    stt_latency_ms      INTEGER,
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, chunk_index)
);

CREATE TABLE transcript_segments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    chunk_index         INTEGER NOT NULL,
    segment_index       INTEGER NOT NULL,
    start_sec           DOUBLE PRECISION NOT NULL,
    end_sec             DOUBLE PRECISION NOT NULL,
    text                TEXT NOT NULL,
    confidence          DOUBLE PRECISION,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, segment_index),
    CHECK (start_sec < end_sec)
);

CREATE TABLE highlights (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    batch_seq           INTEGER NOT NULL DEFAULT 0,
    start_sec           DOUBLE PRECISION NOT NULL,
    end_sec             DOUBLE PRECISION NOT NULL,
    confidence          DOUBLE PRECISION NOT NULL,
    label               TEXT NOT NULL DEFAULT 'highlight',
    model_version       TEXT NOT NULL,
    metadata            JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, start_sec, end_sec),
    CHECK (start_sec < end_sec)
);

CREATE TABLE clips (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id              UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    highlight_id        UUID NOT NULL UNIQUE REFERENCES highlights(id) ON DELETE CASCADE,
    clip_minio_uri      TEXT NOT NULL,
    cut_mode            TEXT NOT NULL CHECK (cut_mode IN ('stream_copy', 'accurate_reencode')),
    actual_start_sec    DOUBLE PRECISION NOT NULL,
    actual_end_sec      DOUBLE PRECISION NOT NULL,
    duration_sec        DOUBLE PRECISION NOT NULL,
    file_size_bytes     BIGINT NOT NULL,
    cut_latency_ms      INTEGER NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE pipeline_metrics (
    id                  BIGSERIAL PRIMARY KEY,
    job_id              UUID REFERENCES jobs(id) ON DELETE CASCADE,
    stage               TEXT NOT NULL CHECK (
        stage IN ('ingest_chunk', 'stt_api', 'model_predict', 'spark_microbatch', 'clip_cut', 'end_to_end')
    ),
    deployment_mode     TEXT NOT NULL DEFAULT 'served_ai' CHECK (
        deployment_mode IN ('served_ai', 'embedded_ai')
    ),
    duration_ms         INTEGER NOT NULL,
    kafka_lag           BIGINT,
    items_processed     INTEGER NOT NULL DEFAULT 1,
    recorded_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_jobs_status_created ON jobs (status, created_at DESC);
CREATE INDEX idx_chunks_job_status ON video_chunks (job_id, status);
CREATE INDEX idx_segments_job_time ON transcript_segments (job_id, start_sec);
CREATE INDEX idx_highlights_job_score ON highlights (job_id, confidence DESC, start_sec ASC);
CREATE INDEX idx_highlights_job_batch ON highlights (job_id, batch_seq);
CREATE INDEX idx_metrics_stage_time ON pipeline_metrics (stage, recorded_at DESC);
```

---

## 3. Lifecycle, Ranking, and Idempotency Rules

- **Streaming Lifecycle (`UPLOADED -> CHUNKING -> STREAMING -> CUTTING -> READY`):**
  - Mid-video highlight batches are emitted and cut into `clips` while `jobs.status` remains `'STREAMING'`.
  - When Spark commits `is_final_batch = true`, it sets `jobs.highlights_finalized = TRUE`, `jobs.expected_clips = total_highlights_emitted`, and transitions `jobs.status = 'CUTTING'` (where `status = 'STREAMING'`).
  - Only the FFmpeg Clip Cutter transitions `jobs.status = 'READY'` and sets `completed_at = NOW()` (where `status <> 'FAILED'`), and only after processing `is_final_batch = true` and verifying `COUNT(clips WHERE job_id = $1) == total_highlights_emitted`.
- **Dynamic Display Ranking:**
  - `highlights.id` is generated deterministically as lowercase UUIDv5 using `uuid.NAMESPACE_URL` and canonical key `f"highlight:{job_id}:{int(round(start_sec * 1000))}:{int(round(end_sec * 1000))}"`.
  - Display `rank` is computed dynamically at query time via `ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY confidence DESC, start_sec ASC)` (provisional while `'STREAMING'` or `'CUTTING'`, final once `'READY'`).
- **Idempotency & Upsert Rules:**
  - `video_chunks` uses `ON CONFLICT (job_id, chunk_index) DO UPDATE` when Spark or ingest workers retry.
  - `transcript_segments` uses `ON CONFLICT (job_id, segment_index) DO UPDATE` after overlap midpoint deduplication.
  - `highlights` uses `ON CONFLICT (id) DO UPDATE` keyed by deterministic UUIDv5 `id` so already-cut `clips.highlight_id` foreign keys remain immutable across incremental batches and Spark retries.
  - `clips` enforces `UNIQUE (highlight_id)` so retried cutter events replace rather than duplicate clip records.
