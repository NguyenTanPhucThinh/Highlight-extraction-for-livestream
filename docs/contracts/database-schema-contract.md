# PostgreSQL Database Schema Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Engine:** PostgreSQL 16 (`highlight_db`)
> **Scope:** Open single-workspace runtime state across 12 tables: channel leasing (`SKIP LOCKED`) & priority/grouping, runtime `system_settings`, 10-stage telemetry, per-entity `pipeline_trace_events`, resumable `upload_sessions`, and async `export_jobs` (no RBAC tables)

---

## 1. Entity Relationship Overview

The PostgreSQL 16 schema consists of 12 tables covering live channel management, runtime configuration, session/segment/frame/seed/highlight/clip persistence, aggregate telemetry, per-entity trace waterfalls, chunked uploads, and async zip exports:

```text
channels (1) ──< sessions (N)
channels (0..1) ──< upload_sessions (N) ──> (0..1) sessions
sessions (1) ──< media_segments (N)
sessions (1) ──< timeline_frames_5s (N)
sessions (1) ──< highlight_seeds (N)
sessions (1) ──< highlights (N) ── (1) clips
sessions (1) ──< pipeline_metrics (N)
sessions (1) ──< pipeline_trace_events (N)
system_settings (standalone runtime key/value JSONB)
export_jobs (standalone async multi-clip zip job state)
```

---

## 2. Canonical DDL Specification

```sql
-- Canonical PostgreSQL 16 schema for the v2.0 livestream highlight serving stack.
-- Source of truth: docs/contracts/database-schema-contract.md
-- Every statement is idempotent so the file can be re-applied safely on an existing database.

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS channels (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    unique_id           TEXT NOT NULL UNIQUE,
    display_name        TEXT,
    enabled             BOOLEAN NOT NULL DEFAULT TRUE,
    priority            TEXT NOT NULL DEFAULT 'normal' CHECK (
        priority IN ('high', 'normal', 'low')
    ),
    group_name          TEXT,
    skip_reason         TEXT,
    live_status         TEXT NOT NULL DEFAULT 'OFFLINE' CHECK (
        live_status IN ('OFFLINE', 'LIVE', 'RECORDING', 'ERROR')
    ),
    poll_interval_sec   INTEGER NOT NULL DEFAULT 30 CHECK (poll_interval_sec >= 5),
    active_session_id   UUID,
    lease_owner         TEXT,
    lease_expires_at    TIMESTAMPTZ,
    last_checked_at     TIMESTAMPTZ,
    last_live_at        TIMESTAMPTZ,
    last_error          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS system_settings (
    key                 TEXT PRIMARY KEY,
    value_json          JSONB NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sessions (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    channel_id           UUID REFERENCES channels(id) ON DELETE SET NULL,
    source_mode          TEXT NOT NULL CHECK (source_mode IN ('live', 'replay')),
    room_id              TEXT,
    room_title           TEXT,
    replay_source_ref    TEXT,
    replay_speed         DOUBLE PRECISION,
    status               TEXT NOT NULL CHECK (
        status IN ('RECORDING', 'STREAMING', 'FINALIZING', 'READY', 'PARTIAL', 'FAILED')
    ),
    ws_status            TEXT NOT NULL DEFAULT 'CONNECTED' CHECK (
        ws_status IN ('CONNECTED', 'DEGRADED', 'REPLAY', 'DISCONNECTED')
    ),
    total_segments       INTEGER NOT NULL DEFAULT 0,
    processed_segments   INTEGER NOT NULL DEFAULT 0,
    processed_minutes    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    duration_sec         DOUBLE PRECISION,
    highlights_finalized BOOLEAN NOT NULL DEFAULT FALSE,
    expected_clips       INTEGER,
    error_message        TEXT,
    started_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at             TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at         TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS media_segments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id          UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    segment_index       INTEGER NOT NULL,
    actual_start_sec    DOUBLE PRECISION NOT NULL,
    actual_end_sec      DOUBLE PRECISION NOT NULL,
    audio_overlap_sec   DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    is_final_segment    BOOLEAN NOT NULL DEFAULT FALSE,
    video_ts_uri        TEXT NOT NULL,
    audio_flac_uri      TEXT NOT NULL,
    frames_tar_uri      TEXT NOT NULL,
    events_jsonl_uri    TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (
        status IN ('COLLECTED', 'FEATURES_READY', 'SCORED', 'FAILED')
    ),
    stt_latency_ms      INTEGER,
    encode_latency_ms   INTEGER,
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (session_id, segment_index),
    CHECK (actual_start_sec < actual_end_sec)
);

CREATE TABLE IF NOT EXISTS timeline_frames_5s (
    session_id            UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    frame_index           INTEGER NOT NULL CHECK (frame_index >= 0),
    segment_index         INTEGER NOT NULL,
    start_sec             DOUBLE PRECISION NOT NULL,
    end_sec               DOUBLE PRECISION NOT NULL,
    has_image             BOOLEAN NOT NULL DEFAULT TRUE,
    has_chat              BOOLEAN NOT NULL DEFAULT TRUE,
    frames_tar_uri        TEXT NOT NULL,
    frame_entry           TEXT NOT NULL,
    comments_count        INTEGER NOT NULL DEFAULT 0,
    sales_keywords_count  INTEGER NOT NULL DEFAULT 0,
    likes_count           INTEGER NOT NULL DEFAULT 0,
    gift_diamonds         INTEGER NOT NULL DEFAULT 0,
    shares_count          INTEGER NOT NULL DEFAULT 0,
    follows_count         INTEGER NOT NULL DEFAULT 0,
    joins_count           INTEGER NOT NULL DEFAULT 0,
    viewer_count          INTEGER NOT NULL DEFAULT 0,
    shopping_events_count INTEGER NOT NULL DEFAULT 0,
    model2_score          DOUBLE PRECISION,
    is_positive           BOOLEAN NOT NULL DEFAULT FALSE,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, frame_index)
);

CREATE TABLE IF NOT EXISTS highlight_seeds (
    id                  UUID PRIMARY KEY,
    session_id          UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    run_start_frame     INTEGER NOT NULL,
    run_end_frame       INTEGER NOT NULL,
    seed_frame          INTEGER NOT NULL,
    seed_sec            DOUBLE PRECISION NOT NULL,
    run_frame_count     INTEGER NOT NULL,
    confidence          DOUBLE PRECISION NOT NULL,
    model_version       TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'PENDING' CHECK (
        status IN ('PENDING', 'EXPANDED', 'SKIPPED_COVERED', 'DROPPED_SHORT')
    ),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (session_id, run_start_frame, seed_frame)
);

CREATE TABLE IF NOT EXISTS highlights (
    id                  UUID PRIMARY KEY,
    session_id          UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    batch_seq           INTEGER NOT NULL DEFAULT 0,
    source_seed_id      UUID REFERENCES highlight_seeds(id) ON DELETE SET NULL,
    start_sec           DOUBLE PRECISION NOT NULL,
    end_sec             DOUBLE PRECISION NOT NULL,
    confidence          DOUBLE PRECISION NOT NULL,
    expansion_mode      TEXT NOT NULL CHECK (expansion_mode IN ('learned', 'fixed')),
    head_version        TEXT NOT NULL,
    metadata            JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (session_id, start_sec, end_sec),
    CHECK (start_sec < end_sec)
);

CREATE TABLE IF NOT EXISTS clips (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id          UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    highlight_id        UUID NOT NULL UNIQUE REFERENCES highlights(id) ON DELETE CASCADE,
    cut_status          TEXT NOT NULL DEFAULT 'READY' CHECK (
        cut_status IN ('READY', 'FAILED')
    ),
    cut_error           TEXT,
    clip_minio_uri      TEXT,
    cut_mode            TEXT CHECK (cut_mode IN ('stream_copy', 'accurate_reencode')),
    actual_start_sec    DOUBLE PRECISION,
    actual_end_sec      DOUBLE PRECISION,
    duration_sec        DOUBLE PRECISION,
    file_size_bytes     BIGINT,
    cut_latency_ms      INTEGER,
    vlm_status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (
        vlm_status IN ('PENDING', 'READY', 'FAILED')
    ),
    product_name        TEXT,
    price_text          TEXT,
    promo_text          TEXT,
    product_confidence  DOUBLE PRECISION,
    product_image_uri   TEXT,
    best_frame_index    INTEGER,
    vlm_model           TEXT,
    vlm_latency_ms      INTEGER,
    vlm_error           TEXT,
    explanation_json    JSONB,
    review_status       TEXT NOT NULL DEFAULT 'UNREVIEWED' CHECK (
        review_status IN ('UNREVIEWED', 'APPROVED', 'REJECTED')
    ),
    review_note         TEXT,
    reviewed_at         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (
        cut_status = 'FAILED'
        OR (
            clip_minio_uri IS NOT NULL
            AND cut_mode IS NOT NULL
            AND actual_start_sec IS NOT NULL
            AND actual_end_sec IS NOT NULL
            AND duration_sec IS NOT NULL
            AND file_size_bytes IS NOT NULL
            AND cut_latency_ms IS NOT NULL
        )
    )
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id                  BIGSERIAL PRIMARY KEY,
    session_id          UUID REFERENCES sessions(id) ON DELETE CASCADE,
    stage               TEXT NOT NULL CHECK (
        stage IN (
            'collect_segment',
            'stt_api',
            'feature_encode',
            'model2_predict',
            'expand_clip',
            'spark_microbatch',
            'clip_cut',
            'vlm_enrich',
            'end_to_end_cut',
            'end_to_end_vlm'
        )
    ),
    deployment_mode     TEXT NOT NULL DEFAULT 'served_ai' CHECK (
        deployment_mode IN ('served_ai', 'embedded_ai')
    ),
    duration_ms         INTEGER NOT NULL,
    kafka_lag           BIGINT,
    items_processed     INTEGER NOT NULL DEFAULT 1,
    recorded_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_trace_events (
    id                  BIGSERIAL PRIMARY KEY,
    session_id          UUID NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    entity_type         TEXT NOT NULL CHECK (
        entity_type IN ('segment', 'seed', 'clip', 'session')
    ),
    entity_id           TEXT NOT NULL,
    stage               TEXT NOT NULL,
    service_name        TEXT NOT NULL,
    worker_id           TEXT,
    status              TEXT NOT NULL CHECK (
        status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'RETRYING', 'SKIPPED')
    ),
    queued_at           TIMESTAMPTZ,
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,
    wait_ms             INTEGER,
    processing_ms       INTEGER,
    retry_count         INTEGER NOT NULL DEFAULT 0,
    metadata_json       JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS upload_sessions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    channel_id          UUID REFERENCES channels(id) ON DELETE SET NULL,
    status              TEXT NOT NULL CHECK (
        status IN ('INITIATED', 'UPLOADING', 'VALIDATING', 'COMPLETED', 'ABORTED', 'FAILED', 'EXPIRED')
    ),
    files_json          JSONB NOT NULL DEFAULT '{}'::jsonb,
    bytes_received      BIGINT NOT NULL DEFAULT 0,
    total_bytes         BIGINT NOT NULL DEFAULT 0,
    minio_prefix        TEXT NOT NULL,
    session_id          UUID REFERENCES sessions(id) ON DELETE SET NULL,
    error_message       TEXT,
    expires_at          TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS export_jobs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scope               TEXT NOT NULL CHECK (scope IN ('selected', 'session', 'channel')),
    filter_json         JSONB NOT NULL DEFAULT '{}'::jsonb,
    status              TEXT NOT NULL CHECK (
        status IN ('PENDING', 'BUILDING', 'READY', 'FAILED', 'EXPIRED')
    ),
    total_clips         INTEGER NOT NULL DEFAULT 0,
    processed_clips     INTEGER NOT NULL DEFAULT 0,
    file_size_bytes     BIGINT,
    zip_minio_uri       TEXT,
    include_thumbnails  BOOLEAN NOT NULL DEFAULT FALSE,
    include_rejected    BOOLEAN NOT NULL DEFAULT FALSE,
    error_message       TEXT,
    expires_at          TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE channels ADD COLUMN IF NOT EXISTS priority TEXT NOT NULL DEFAULT 'normal' CHECK (priority IN ('high', 'normal', 'low'));
ALTER TABLE channels ADD COLUMN IF NOT EXISTS group_name TEXT;
ALTER TABLE channels ADD COLUMN IF NOT EXISTS skip_reason TEXT;
ALTER TABLE clips ADD COLUMN IF NOT EXISTS explanation_json JSONB;
ALTER TABLE clips ADD COLUMN IF NOT EXISTS review_status TEXT NOT NULL DEFAULT 'UNREVIEWED' CHECK (review_status IN ('UNREVIEWED', 'APPROVED', 'REJECTED'));
ALTER TABLE clips ADD COLUMN IF NOT EXISTS review_note TEXT;
ALTER TABLE clips ADD COLUMN IF NOT EXISTS reviewed_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_channels_enabled_lease ON channels (enabled, live_status, lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_channels_priority_enabled ON channels (priority, enabled, live_status);
CREATE INDEX IF NOT EXISTS idx_sessions_status_started ON sessions (status, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_segments_session_status ON media_segments (session_id, status);
CREATE INDEX IF NOT EXISTS idx_frames_session_idx ON timeline_frames_5s (session_id, frame_index);
CREATE INDEX IF NOT EXISTS idx_seeds_session_status ON highlight_seeds (session_id, status, seed_frame);
CREATE INDEX IF NOT EXISTS idx_highlights_session_score ON highlights (session_id, confidence DESC, start_sec ASC);
CREATE INDEX IF NOT EXISTS idx_clips_session_vlm ON clips (session_id, vlm_status);
CREATE INDEX IF NOT EXISTS idx_clips_review_status ON clips (session_id, review_status);
CREATE INDEX IF NOT EXISTS idx_metrics_stage_time ON pipeline_metrics (stage, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_trace_session_entity ON pipeline_trace_events (session_id, entity_type, entity_id);
CREATE INDEX IF NOT EXISTS idx_trace_session_stage_time ON pipeline_trace_events (session_id, stage, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_uploads_status_expires ON upload_sessions (status, expires_at);
CREATE INDEX IF NOT EXISTS idx_exports_status_created ON export_jobs (status, created_at DESC);
```

---

## 3. Lifecycle, Collector Leasing & Idempotency Rules

- **Collector Leasing, Priority & Runtime Settings (`SKIP LOCKED` + `system_settings`):**
  - Replicas claim enabled channels ordered by priority (`high`, then `normal`, then `low`) and `last_checked_at NULLS FIRST` using `FOR UPDATE SKIP LOCKED`.
  - `channels.priority` (`high | normal | low`, default `'normal'`) orders live capture preference when concurrent slots are constrained.
  - `channels.group_name` supports logical shop/campaign grouping for watchlist filtering and bulk actions.
  - `channels.skip_reason` records why an enabled live channel was deferred or skipped (for example, concurrency limit reached or backoff cooldown) and clears when recording starts or the channel goes offline.
  - `system_settings` stores runtime configuration overrides as JSONB under string keys such as `collector.max_concurrent_recordings`; when that key is absent, the collector and API fall back to the `COLLECTOR_MAX_CONCURRENT_CHANNELS` environment setting.
- **Session Lifecycle (`RECORDING -> STREAMING -> FINALIZING -> READY | PARTIAL | FAILED`):**
  - `serving/collector/` inserts `sessions` as `'RECORDING'` and advances to `'STREAMING'` once segment 0 publishes.
  - Reconnects after disconnect create a **new `sessions` row** so `frame_index = 0, 1, 2, ...` stays gapless.
  - When Spark commits `is_final_batch = true`, it sets `highlights_finalized = TRUE`, `expected_clips` (`DROPPED_SHORT` and `SKIPPED_COVERED` seeds are excluded), and transitions `sessions.status = 'FINALIZING'`.
  - On permanent cut failure, `serving/cutter/` upserts a `clips` row with `cut_status = 'FAILED'`, `vlm_status = 'FAILED'`, and `cut_error` keyed on `UNIQUE(highlight_id)` (100% replay-idempotent) and emits DLQ (`stage="clip_cut"`).
  - `serving/cutter/` transitions `sessions.status` to `'READY'` (or `'PARTIAL'` if `ws_status = 'DEGRADED'` OR any clip row has `cut_status = 'FAILED'`) once `COUNT(clips WHERE session_id = $1) == total_highlights_emitted` on `is_final_batch = true`.
  - `clips.vlm_status` transitions independently (`PENDING -> READY | FAILED`) without blocking `sessions.status = 'READY'`.
- **Clip Explanations & Human Review (`clips`):**
  - `clips.explanation_json` persists the serialized `HighlightExplanation` JSON payload defined in [`stt-provider-contract.md`](stt-provider-contract.md) (nullable when a provider omits explanations or while `vlm_status = 'PENDING'`).
  - `clips.review_status` tracks curator moderation state (`'UNREVIEWED'`, `'APPROVED'`, `'REJECTED'`, defaulting to `'UNREVIEWED'`), alongside optional `review_note` and `reviewed_at` timestamp updated by `PATCH /api/v1/clips/{clip_id}/review`.
- **Per-Entity Trace Waterfalls (`pipeline_trace_events`):**
  - Every pipeline stage records execution spans scoped by `session_id`, `entity_type` (`'segment' | 'seed' | 'clip' | 'session'`), `entity_id`, `stage`, `service_name`, optional `worker_id`, and `status` (`'QUEUED' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'RETRYING' | 'SKIPPED'`).
  - Waterfall timing separates `wait_ms` (queue/buffer delay between `queued_at` and `started_at`) from `processing_ms` (execution duration between `started_at` and `finished_at`), tracks `retry_count`, and stores compact structured context in `metadata_json` without raw media or PII.
- **Chunked Upload Lifecycle (`upload_sessions`):**
  - Browser uploads progress through `INITIATED -> UPLOADING -> VALIDATING -> COMPLETED | ABORTED | FAILED | EXPIRED` with a 72-hour default TTL (`UPLOAD_RETENTION_HOURS`).
  - `files_json` records expected and received file roles (`video`, optional `events`, optional `transcript`, optional `metadata`) and uploaded part manifests under `minio_prefix` (`uploads/<upload_id>/`).
  - Completing validation links the newly created replay `sessions.id` onto `upload_sessions.session_id`.
- **Async Zip Export Lifecycle (`export_jobs`):**
  - Export jobs progress through `PENDING -> BUILDING -> READY | FAILED | EXPIRED` with a 24-hour archive TTL (`EXPORT_ZIP_TTL_HOURS`) stored in `expires_at` once `READY`.
  - `scope` (`'selected' | 'session' | 'channel'`) and `filter_json` define which clips enter the zip archive, and `include_rejected` defaults strictly to `FALSE` so rejected clips are excluded unless explicitly requested.
- **Metadata & Idempotency:**
  - `highlights.metadata` always stores `run_start_sec`, `seed_sec`, `expansion_mode`, and `head_version`.
  - All child tables upsert deterministically (`(session_id, segment_index)`, `(session_id, frame_index)`, UUIDv5 `highlight_seeds.id`, UUIDv5 `highlights.id`, `UNIQUE(highlight_id)` on `clips`).
  - Every statement in `serving/db/schema.sql` uses `CREATE TABLE IF NOT EXISTS`, `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, and `CREATE INDEX IF NOT EXISTS` so re-applying the file on existing PostgreSQL 16 volumes is completely idempotent without data loss.
  - For SQLite unit and integration tests, `serving/common/db.py` provides `sqlite_compat_schema_statements()` (translating PostgreSQL DDL into SQLite-compatible DDL) and `ensure_schema_columns(engine)` (adding missing columns cleanly on legacy schemas).
