# FastAPI REST & SSE Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Base Path:** `/api/v1`
> **Auth:** None (open single-workspace dashboard; Operator Mode endpoints under `/api/v1/operator/*` require no login per ADR-006 and ADR-012)

---

## 1. Endpoints Matrix

### 1.1. Health, Channels & Runtime Settings

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | API process liveness without dependency probes |
| `GET` | `/api/v1/health` | Readiness for PostgreSQL, MinIO, Kafka, and `model-service` (`encoder`, `model2`, `expansion`) |
| `GET` | `/api/v1/channels` | List watched TikTok channels with live status, `priority`, `group_name`, `skip_reason`, and lease metadata |
| `POST` | `/api/v1/channels` | Add a TikTok `@username` or LIVE URL to the watchlist with optional `priority` and `group_name` |
| `POST` | `/api/v1/channels/bulk` | Batch add or upsert multiple channels with per-item validation and outcome summary |
| `PATCH` | `/api/v1/channels/{channel_id}` | Toggle `enabled`, update `display_name`, `poll_interval_sec`, `priority`, or `group_name` |
| `DELETE` | `/api/v1/channels/{channel_id}` | Remove a channel from the watchlist |
| `GET` | `/api/v1/settings/collector` | Read effective collector concurrency settings (`max_concurrent_recordings` and source) |
| `PATCH` | `/api/v1/settings/collector` | Persist runtime `max_concurrent_recordings` override in `system_settings` |

### 1.2. Sessions, Chunked Uploads & Replay

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/api/v1/sessions` | List live and replay sessions ordered newest first with optional `status`, `limit` (`1..1000`), and `offset` (`>= 0`) pagination |
| `GET` | `/api/v1/sessions/{session_id}` | Full session detail: 5s frames summary, `seeds`, ranked `highlights`, and `clips` with product info, `explanation`, and review state |
| `GET` | `/api/v1/sessions/{session_id}/progress` | Per-stage progress counts, live edge lag, throughput, ETA, latest error, and retryable item list |
| `POST` | `/api/v1/sessions/replay` | Operator/dev fixture replay endpoint launching deterministic Live Replay from `REPLAY_DATA_DIR` (`video.mp4` + optional `events.jsonl`) |
| `POST` | `/api/v1/sessions/{session_id}/stop` | Gracefully stop an active live capture or replay session |
| `DELETE` | `/api/v1/sessions/{session_id}` | Delete a terminal session (`READY`, `PARTIAL`, `FAILED`) and MinIO objects |
| `GET` | `/api/v1/sessions/stream` | Workspace SSE pushing channel, session, seed, 2-phase clip, upload, export, and review events |
| `POST` | `/api/v1/uploads/init` | Initialize a resumable chunked browser upload session in `upload_sessions` and MinIO `uploads/<upload_id>/` |
| `PUT` | `/api/v1/uploads/{upload_id}/parts/{part_number}` | Upload a single video chunk or optional sidecar file part into MinIO staging |
| `GET` | `/api/v1/uploads/{upload_id}` | Inspect upload session progress, received part numbers, byte counters, and expiry |
| `POST` | `/api/v1/uploads/{upload_id}/complete` | Validate uploaded chunks, assemble `video.mp4`, create a pipeline `session`, and return `session_id` |
| `DELETE` | `/api/v1/uploads/{upload_id}` | Abort an upload session and delete staged MinIO objects under `uploads/<upload_id>/` |

### 1.3. Clips, 3-Level Library, Exports & Telemetry

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/api/v1/clips/{clip_id}/stream` | HTTP `206 Partial Content` range-capable MP4 video stream |
| `GET` | `/api/v1/clips/{clip_id}/download` | Attachment download (`Content-Disposition: attachment`) of raw short `.mp4` |
| `GET` | `/api/v1/clips/{clip_id}/product-image` | Serves VLM-selected thumbnail JPEG (`clips/<session_id>/<highlight_id>_product.jpg`) |
| `PATCH` | `/api/v1/clips/{clip_id}/review` | Update clip `review_status` (`UNREVIEWED | APPROVED | REJECTED`) and optional `review_note` |
| `POST` | `/api/v1/clips/{clip_id}/retry-vlm` | Re-queue async VLM enrichment for a clip (`vlm_status` reset to `PENDING`) |
| `GET` | `/api/v1/library/channels` | Level 1 library folders: channels with session counts, clip counts, live status, and latest session |
| `GET` | `/api/v1/library/channels/{channel_id}/sessions` | Level 2 library sessions ordered newest first with cover thumbnail and top product |
| `GET` | `/api/v1/library/clips` | Level 3 & cross-library clip search and filtering with pagination |
| `POST` | `/api/v1/exports` | Enqueue an async server-side multi-clip `.zip` export job (`selected`, `session`, or `channel`) |
| `GET` | `/api/v1/exports` | List recent export jobs ordered newest first |
| `GET` | `/api/v1/exports/{job_id}` | Poll async zip export job status, clip progress, archive size, and expiry |
| `GET` | `/api/v1/exports/{job_id}/download` | Stream completed `exports/<job_id>.zip` archive from MinIO without buffering in API memory |
| `DELETE` | `/api/v1/exports/{job_id}` | Delete an export job record and remove its MinIO `.zip` archive |
| `GET` | `/api/v1/telemetry/summary` | SE363 10-stage metrics: `p50`/`p95`, throughput (`live_min_per_wall_min`), Kafka lag, active counts |

### 1.4. Operator Observability & Recovery

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/api/v1/operator/dataflow` | Session or global DAG node health, in/out counts, queue depth, error/retry counts, latencies, and model versions |
| `GET` | `/api/v1/operator/sessions/{session_id}/trace` | Real `pipeline_trace_events` waterfall spans with stage, entity, status, `only_slow_or_failed`, `q`, `limit`, and `offset` pagination |
| `GET` | `/api/v1/operator/sessions/{session_id}/trace/summary` | Level-1 session funnel summary across all 7 canonical stages and ranked highlights |
| `GET` | `/api/v1/operator/sessions/{session_id}/highlights/{clip_id}/lineage` | Level-2 causal 7-step highlight lineage drill-down with grouped segment span pagination |
| `GET` | `/api/v1/operator/kafka` | Multi-topic broker probe across all 7 v2 topics, consumer group lag, Spark checkpoint attribution, and DLQ counts |
| `GET` | `/api/v1/operator/services` | Per-service readiness, version, loaded models, worker counts, uptime/restarts, and last error |
| `GET` | `/api/v1/operator/logs` | SQL-paginated pipeline events and failed session logs filtered by `level`, `service`, `session_id`, `q`, `limit`, and `offset` |
| `POST` | `/api/v1/operator/retry` | Targeted recovery retry for a failed clip VLM job, clip cut, or DLQ/stage item |
| `GET` | `/api/v1/operator/stream` | Operator SSE streaming `trace.event`, `dataflow.snapshot`, `kafka.lag`, `alert.raised`, and `operator.resync` |

---

## 2. Channels, Bulk Watchlist & Collector Settings

### 2.1. Channel Fields (`GET`, `POST`, `PATCH /api/v1/channels`)
All existing channel fields (`channel_id`, `unique_id`, `display_name`, `enabled`, `live_status`, `poll_interval_sec`, `active_session_id`, `lease_owner`, `lease_expires_at`, `last_checked_at`, `last_live_at`, `last_error`, `created_at`, `updated_at`) remain intact.
Three new fields are added:
- `priority`: `"high" | "normal" | "low"` (default `"normal"`), writable on `POST` and `PATCH`.
- `group_name`: `string | null` (max 80 chars), writable on `POST` and `PATCH`.
- `skip_reason`: `string | null` (read-only runtime reason set by `serving/collector/` when a live channel is deferred due to concurrency limits or cooldown).

### 2.2. `POST /api/v1/channels/bulk`
Accepts a batch of channel handles or TikTok LIVE URLs (1 to 100 items) plus optional shared defaults (`priority`, `group_name`, `poll_interval_sec`, `enabled`).
Supports `on_conflict`: `"skip"` (default) or `"update"` (updates `display_name`, `priority`, `group_name`, `poll_interval_sec`, `enabled` for existing `unique_id` rows).
```json
{
  "items": [
    {"unique_id": "@shop_alpha", "display_name": "Shop Alpha", "priority": "high", "group_name": "beauty"},
    {"unique_id": "https://www.tiktok.com/@shop_beta/live", "priority": "normal"}
  ],
  "on_conflict": "skip"
}
```
Response (`200 OK`):
```json
{
  "created_count": 1,
  "updated_count": 0,
  "skipped_count": 1,
  "invalid_count": 0,
  "results": [
    {
      "input": "@shop_alpha",
      "unique_id": "shop_alpha",
      "status": "created",
      "channel": {
        "channel_id": "550e8400-e29b-41d4-a716-446655440001",
        "unique_id": "shop_alpha",
        "priority": "high",
        "group_name": "beauty",
        "skip_reason": null
      },
      "error": null
    },
    {
      "input": "https://www.tiktok.com/@shop_beta/live",
      "unique_id": "shop_beta",
      "status": "skipped",
      "channel": null,
      "error": "Channel @shop_beta is already watched."
    }
  ]
}
```

### 2.3. `GET /api/v1/settings/collector` & `PATCH /api/v1/settings/collector`
Reads or updates `system_settings["collector.max_concurrent_recordings"]`.
When unset in `system_settings`, the API returns the configured `COLLECTOR_MAX_CONCURRENT_CHANNELS` environment value with `"source": "env_default"`.
`PATCH` request body:
```json
{
  "max_concurrent_recordings": 3
}
```
Validation enforces `max_concurrent_recordings >= 1` and `<= 64` (returning `422 INVALID_SETTING_VALUE` otherwise).
Response (`200 OK`):
```json
{
  "max_concurrent_recordings": 3,
  "source": "database",
  "updated_at": "2026-12-30T10:15:00Z"
}
```

---

## 3. Resumable Chunked Video Uploads & Replay

Browser users upload local videos through resumable chunks staged in MinIO (`uploads/<upload_id>/`), without exposing server filesystem paths.
Operator and CI fixture replays continue to use `POST /api/v1/sessions/replay` backed by `REPLAY_DATA_DIR`.

### 3.1. `POST /api/v1/uploads/init`
Request (`application/json`):
```json
{
  "channel_id": "550e8400-e29b-41d4-a716-446655440001",
  "total_bytes": 104857600,
  "chunk_size_bytes": 8388608,
  "files": {
    "video_filename": "live_recording.mp4",
    "events_filename": "events.jsonl",
    "transcript_filename": null,
    "metadata_filename": "session.json"
  }
}
```
Validation rejects `total_bytes <= 0` or `total_bytes > MAX_UPLOAD_BYTES` (`413 UPLOAD_TOO_LARGE`) and `chunk_size_bytes > UPLOAD_CHUNK_SIZE_BYTES` (`422 VALIDATION_ERROR`).
Response (`201 Created`):
```json
{
  "upload_id": "8a4f2d10-12ab-4c3d-9e01-abcdef123456",
  "channel_id": "550e8400-e29b-41d4-a716-446655440001",
  "status": "INITIATED",
  "chunk_size_bytes": 8388608,
  "total_parts": 13,
  "total_bytes": 104857600,
  "bytes_received": 0,
  "minio_prefix": "uploads/8a4f2d10-12ab-4c3d-9e01-abcdef123456/",
  "expires_at": "2027-01-02T10:15:00Z"
}
```

### 3.2. `PUT /api/v1/uploads/{upload_id}/parts/{part_number}`
Uploads one binary chunk for the primary video (`file_role=video`, 1-indexed `part_number >= 1`) or an optional sidecar file (`file_role=events | transcript | metadata`, with `part_number=1`).
Accepts `application/octet-stream` raw request body and updates `upload_sessions.bytes_received` and `status = 'UPLOADING'`.
Response (`200 OK`):
```json
{
  "upload_id": "8a4f2d10-12ab-4c3d-9e01-abcdef123456",
  "file_role": "video",
  "part_number": 1,
  "part_bytes": 8388608,
  "etag": "d41d8cd98f00b204e9800998ecf8427e",
  "bytes_received": 8388608,
  "total_bytes": 104857600,
  "status": "UPLOADING"
}
```

### 3.3. `GET /api/v1/uploads/{upload_id}`
Returns upload progress so browser clients can resume interrupted transfers after page reload:
```json
{
  "upload_id": "8a4f2d10-12ab-4c3d-9e01-abcdef123456",
  "channel_id": "550e8400-e29b-41d4-a716-446655440001",
  "status": "UPLOADING",
  "bytes_received": 25165824,
  "total_bytes": 104857600,
  "received_parts": [1, 2, 3],
  "sidecars_received": ["events"],
  "session_id": null,
  "error_message": null,
  "expires_at": "2027-01-02T10:15:00Z",
  "created_at": "2026-12-30T10:15:00Z",
  "updated_at": "2026-12-30T10:16:12Z"
}
```

### 3.4. `POST /api/v1/uploads/{upload_id}/complete`
Verifies all expected video chunks are present (`409 UPLOAD_INCOMPLETE` if parts are missing), transitions `upload_sessions.status` through `VALIDATING -> COMPLETED`, assembles `uploads/<upload_id>/video.mp4` in MinIO, inserts a `sessions` row (`source_mode='replay'`, `replay_source_ref='s3://<bucket>/uploads/<upload_id>/'`), triggers pipeline ingestion, and returns `202 Accepted`:
```json
{
  "upload_id": "8a4f2d10-12ab-4c3d-9e01-abcdef123456",
  "status": "COMPLETED",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab"
}
```

### 3.5. `DELETE /api/v1/uploads/{upload_id}`
Marks the upload session `ABORTED` (unless already `COMPLETED`) and removes staged objects under `uploads/<upload_id>/`.
Response (`200 OK`):
```json
{
  "upload_id": "8a4f2d10-12ab-4c3d-9e01-abcdef123456",
  "status": "ABORTED",
  "deleted_objects": 4
}
```

---

## 4. Async Multi-Clip Zip Exports

### 4.1. `POST /api/v1/exports`
Creates an `export_jobs` row (`status='PENDING'`) and starts background zip assembly into MinIO `exports/<job_id>.zip` with a 24-hour TTL (`EXPORT_ZIP_TTL_HOURS`).
`include_rejected` defaults strictly to `false` per ADR-012.
When `scope` is `"channel"`, `channel_id` accepts either a channel `UUID` or `"unassigned"` (to package clips from sessions where `channel_id IS NULL` under `unassigned/<session_folder>/`).
The web workspace enqueues exports directly from the Shorts Library or Session Detail into the global floating `DownloadTray`, which tracks SSE and polling updates until the archive auto-downloads.
```json
{
  "scope": "session",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "channel_id": null,
  "clip_ids": [],
  "filter": {
    "review_status": ["APPROVED", "UNREVIEWED"],
    "vlm_status": ["READY"],
    "highlight_type": null,
    "min_confidence": 0.5
  },
  "include_thumbnails": true,
  "include_rejected": false
}
```
Response (`202 Accepted`):
```json
{
  "job_id": "e1234567-89ab-4cde-8012-112233445566",
  "scope": "session",
  "status": "PENDING",
  "total_clips": 6,
  "processed_clips": 0,
  "file_size_bytes": null,
  "include_thumbnails": true,
  "include_rejected": false,
  "download_url": null,
  "expires_at": null,
  "created_at": "2026-12-30T10:20:00Z"
}
```

### 4.2. `GET /api/v1/exports`, `GET /api/v1/exports/{job_id}`, `GET /api/v1/exports/{job_id}/download`, `DELETE /api/v1/exports/{job_id}`
- `GET /api/v1/exports` accepts optional `status` and `limit` (default 50) query parameters and returns export job summaries ordered newest first.
- `GET /api/v1/exports/{job_id}` returns full status (`PENDING | BUILDING | READY | FAILED | EXPIRED`), `total_clips`, `processed_clips`, `file_size_bytes`, `download_url` (`/api/v1/exports/{job_id}/download` once `READY`), `expires_at`, and `error_message`.
- `GET /api/v1/exports/{job_id}/download` streams `exports/<job_id>.zip` directly from MinIO (`Content-Type: application/zip`, `Content-Disposition: attachment; filename="highlights-<job_id>.zip"`), returning `409 EXPORT_NOT_READY` if not `READY` or `410 EXPORT_EXPIRED` if past `expires_at`.
- `DELETE /api/v1/exports/{job_id}` deletes the job row and removes `exports/<job_id>.zip` from MinIO.

### 4.3. Zip Archive Contents
Every generated `.zip` archive contains:
- `<channel>/<session>/highlight-<rank>_<start>-<end>.mp4`: Zero-edit extracted clip MP4s grouped by sanitized channel slug and session timestamp/ID.
- `<channel>/<session>/highlight-<rank>_<start>-<end>_product.jpg`: Included when `include_thumbnails = true` and a product image exists.
- `manifest.json`: Structured JSON array of exported clips with `clip_id`, `session_id`, `channel`, `rank`, `start_sec`, `end_sec`, `duration_sec`, `confidence`, `expansion_mode`, `review_status`, `product_name`, `price_text`, `promo_text`, and `explanation`.
- `manifest.csv`: Flat tabular CSV summary matching `manifest.json` columns for spreadsheet workflows.

---

## 5. 3-Level Shorts Library, Session Progress, Clip Review & Session Detail

### 5.1. `GET /api/v1/library/channels` (Level 1)
Returns channel folder summaries ordered by `latest_session_at DESC`:
```json
[
  {
    "channel_id": "550e8400-e29b-41d4-a716-446655440001",
    "unique_id": "shop_alpha",
    "display_name": "Shop Alpha",
    "priority": "high",
    "group_name": "beauty",
    "live_status": "LIVE",
    "session_count": 4,
    "clip_count": 28,
    "approved_count": 19,
    "latest_session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
    "latest_session_at": "2026-12-30T09:30:00Z"
  }
]
```

### 5.2. `GET /api/v1/library/channels/{channel_id}/sessions` (Level 2)
Returns sessions for a channel ordered newest first (`started_at DESC`), with optional `limit` and `offset`:
```json
[
  {
    "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
    "channel_id": "550e8400-e29b-41d4-a716-446655440001",
    "source_mode": "live",
    "status": "READY",
    "started_at": "2026-12-30T09:30:00Z",
    "duration_sec": 1820.4,
    "clip_count": 7,
    "approved_count": 5,
    "cover_thumbnail_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/product-image",
    "top_product_name": "Ao thun cotton form rong"
  }
]
```

### 5.3. `GET /api/v1/library/clips` (Level 3 & Cross-Library Search)
Query parameters:
- `channel_id` (UUID, optional)
- `session_id` (UUID, optional)
- `q` (full-text match across `product_name`, `promo_text`, `explanation_json.summary`, `explanation_json.special_reason`, `unique_id`, optional)
- `review_status` (`UNREVIEWED | APPROVED | REJECTED`, optional)
- `vlm_status` (`PENDING | READY | FAILED`, optional)
- `highlight_type` (optional, matches `explanation_json.highlight_type`)
- `min_confidence` (`float` in `[0, 1]`, optional)
- `date_from`, `date_to` (ISO-8601 timestamps, optional)
- `sort` (`newest | confidence | duration | rank`, default `newest`)
- `limit` (`1..200`, default `50`), `offset` (`>= 0`, default `0`)

Response (`200 OK`):
```json
{
  "items": [
    {
      "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
      "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
      "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
      "channel_id": "550e8400-e29b-41d4-a716-446655440001",
      "unique_id": "shop_alpha",
      "rank": 1,
      "start_sec": 400.0,
      "end_sec": 600.0,
      "duration_sec": 200.0,
      "confidence": 0.87,
      "expansion_mode": "learned",
      "cut_status": "READY",
      "vlm_status": "READY",
      "review_status": "APPROVED",
      "review_note": "Strong flash deal hook",
      "reviewed_at": "2026-12-30T10:12:00Z",
      "stream_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/stream",
      "download_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/download",
      "product": {
        "product_name": "Ao thun cotton form rong",
        "price_text": "99.000d",
        "promo_text": "Freeship trong live",
        "product_confidence": 0.94,
        "best_frame_index": 96,
        "image_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/product-image"
      },
      "explanation": {
        "highlight_type": "flash_deal",
        "summary": "Host drops cotton tee price to 99.000d with live free shipping.",
        "special_reason": "Comments and sales keywords spike simultaneously when pinned price updates.",
        "call_to_action": "Tap basket #1 before live ends",
        "evidence": [
          {"source_type": "transcript", "timestamp_sec": 478.0, "quote": "Giam con 99k freeship ngay trong live", "label": "price_callout"}
        ],
        "boundary_reason_start": "Host picks up shirt and starts sizing intro",
        "boundary_reason_end": "Topic switches to next SKU",
        "uncertainties": [],
        "confidence": 0.91
      },
      "created_at": "2026-12-30T09:42:00Z"
    }
  ],
  "total": 1,
  "limit": 50,
  "offset": 0
}
```

### 5.4. `GET /api/v1/sessions/{session_id}/progress`
Returns per-stage progress counters, live edge lag, throughput, ETA, latest error, and actionable retry items:
```json
{
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "status": "STREAMING",
  "stages": {
    "collect": {"completed": 24, "total": 24, "failed": 0},
    "stt": {"completed": 23, "total": 24, "failed": 0},
    "encode": {"completed": 23, "total": 24, "failed": 0},
    "model2": {"completed": 22, "total": 24, "failed": 0},
    "expand": {"completed": 5, "total": 6, "failed": 0},
    "cut": {"completed": 5, "total": 5, "failed": 0},
    "vlm": {"completed": 4, "total": 5, "failed": 1}
  },
  "live_edge_lag_sec": 12.4,
  "throughput_live_min_per_wall_min": 4.8,
  "eta_sec": 18.0,
  "latest_error": "VLM rate limit exceeded for clip a1b2c3d4-...-0005",
  "retryable_items": [
    {"target_type": "clip_vlm", "target_id": "a1b2c3d4-0000-4000-8000-000000000005", "stage": "vlm_enrich", "error": "429 Too Many Requests"}
  ]
}
```

### 5.5. `GET /api/v1/sessions/{session_id}` (Enhanced Clip Payload)
Displays two-phase clip state: a cut clip is immediately playable while `vlm_status` is `"PENDING"`; product fields and `explanation` populate automatically once `vlm_status` reaches `"READY"`.
Each clip now also includes `review_status`, `review_note`, `reviewed_at`, and `explanation` (`HighlightExplanation | null`).
If permanent cutting failure occurs, `cut_status` is `"FAILED"` with `stream_url` and `download_url` set to `null`.
```json
{
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "unique_id": "example_shop_live",
  "source_mode": "live",
  "status": "READY",
  "ws_status": "CONNECTED",
  "processed_minutes": 30.3,
  "duration_sec": 1820.4,
  "highlights_finalized": true,
  "seeds": [
    {
      "seed_id": "6c4e12aa-4d5e-5f11-9001-123456789001",
      "run_start_frame": 90,
      "run_end_frame": 96,
      "seed_frame": 96,
      "seed_sec": 480.0,
      "confidence": 0.87,
      "status": "EXPANDED"
    }
  ],
  "highlights": [
    {
      "highlight_id": "795e2c81-893c-590f-bad5-12744fc5fc83",
      "rank": 1,
      "start_sec": 400.0,
      "end_sec": 600.0,
      "confidence": 0.87,
      "expansion_mode": "learned",
      "head_version": "thu-nghiem-2026-12-28",
      "clip": {
        "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
        "cut_status": "READY",
        "cut_mode": "stream_copy",
        "duration_sec": 200.0,
        "stream_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/stream",
        "download_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/download",
        "vlm_status": "READY",
        "review_status": "UNREVIEWED",
        "review_note": null,
        "reviewed_at": null,
        "product": {
          "product_name": "Ao thun cotton form rong",
          "price_text": "99.000d",
          "promo_text": "Freeship trong live",
          "product_confidence": 0.94,
          "best_frame_index": 96,
          "image_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/product-image"
        },
        "explanation": {
          "highlight_type": "flash_deal",
          "summary": "Host announces 99.000d flash price with free live shipping.",
          "special_reason": "Sharp comment velocity surge paired with pinned cart update.",
          "call_to_action": "Order via pinned basket #1",
          "evidence": [
            {"source_type": "transcript", "timestamp_sec": 478.0, "quote": "99k freeship trong live", "label": "offer"}
          ],
          "boundary_reason_start": "Starts as host holds up garment",
          "boundary_reason_end": "Ends after price recap",
          "uncertainties": [],
          "confidence": 0.91
        }
      }
    }
  ]
}
```

### 5.6. `PATCH /api/v1/clips/{clip_id}/review` & `POST /api/v1/clips/{clip_id}/retry-vlm`
- `PATCH /api/v1/clips/{clip_id}/review`:
  Request:
  ```json
  {
    "review_status": "APPROVED",
    "review_note": "Clear price callout and tight framing"
  }
  ```
  Updates `clips.review_status`, `clips.review_note`, and `clips.reviewed_at`, publishes `clip.reviewed` on `/api/v1/sessions/stream`, and returns `200 OK` with updated review fields.
- `POST /api/v1/clips/{clip_id}/retry-vlm`:
  Validates `cut_status == "READY"` (`409 CLIP_CUT_FAILED` otherwise), resets `vlm_status = 'PENDING'`, clears `vlm_error`, republishes `livestream.clips.cut`, and returns `202 Accepted` (`{"clip_id": "...", "vlm_status": "PENDING", "queued": true}`).

---

## 6. Telemetry & Operator Observability Endpoints

### 6.1. `GET /api/v1/telemetry/summary`
Returns `p50` and `p95` latencies across all 10 pipeline stages:
```json
{
  "window_minutes": 60,
  "active_sessions": 2,
  "completed_sessions": 8,
  "watched_channels": 5,
  "live_channels": 1,
  "kafka_consumer_lag": 3,
  "throughput_live_min_per_wall_min": 6.2,
  "stage_latency_ms": {
    "collect_segment": {"p50": 380, "p95": 740},
    "stt_api": {"p50": 820, "p95": 1650},
    "feature_encode": {"p50": 620, "p95": 950},
    "model2_predict": {"p50": 9, "p95": 24},
    "expand_clip": {"p50": 8, "p95": 22},
    "spark_microbatch": {"p50": 1300, "p95": 2800},
    "clip_cut": {"p50": 260, "p95": 680},
    "vlm_enrich": {"p50": 3200, "p95": 6400},
    "end_to_end_cut": {"p50": 205000, "p95": 235000},
    "end_to_end_vlm": {"p50": 209000, "p95": 242000}
  }
}
```

### 6.2. `GET /api/v1/operator/dataflow`
Accepts optional `session_id` (UUID) and `window_minutes` (default `60`).
Returns pipeline DAG nodes (`collector`, `stt`, `encoder`, `spark_p1`, `spark_p2`, `cutter`, `vlm_worker`) and edges with `in_count`, `out_count`, `queue_depth`, `error_count`, `retry_count`, `p50_ms`, `p95_ms`, `status` (`ok | degraded | error`), and `model_version`:
```json
{
  "scope": "global",
  "session_id": null,
  "window_minutes": 60,
  "nodes": [
    {
      "node_id": "vlm_worker",
      "label": "Async VLM Worker",
      "stage": "vlm_enrich",
      "status": "ok",
      "in_count": 42,
      "out_count": 41,
      "queue_depth": 1,
      "error_count": 1,
      "retry_count": 2,
      "p50_ms": 3100,
      "p95_ms": 6200,
      "model_version": "gemini-2.5-flash"
    }
  ],
  "edges": [
    {"from": "cutter", "to": "vlm_worker", "topic": "livestream.clips.cut", "lag": 1}
  ],
  "generated_at": "2026-12-30T10:22:00Z"
}
```

### 6.3. `GET /api/v1/operator/sessions/{session_id}/trace`
Returns real waterfall spans from `pipeline_trace_events` without fabricating fallback spans for legacy sessions.
Sessions with zero `pipeline_trace_events` rows return `200 OK` with `has_trace_data: false`, `spans: []`, `total: 0`, `has_more: false`, `limit: 30`, and `offset: 0`.
Sessions with at least one real `pipeline_trace_events` row always return `has_trace_data: true`, even when active filters match zero spans.
Supported query parameters:
- `entity_type`: `segment | seed | clip | session`
- `entity_id`: exact string match
- `stage`: stage name
- `status`: `QUEUED | RUNNING | SUCCEEDED | FAILED | RETRYING | SKIPPED`
- `only_slow_or_failed`: boolean (default `false`; returns `FAILED`, `RETRYING`, or spans exceeding stage `p95` threshold)
- `q`: case-insensitive substring filter across span identifiers, worker ID, error message, and sanitized metadata
- `limit`: integer in `1..500` (default `30`)
- `offset`: integer `>= 0` (default `0`)
```json
{
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "has_trace_data": true,
  "total": 1,
  "has_more": false,
  "limit": 30,
  "offset": 0,
  "spans": [
    {
      "trace_id": 1042,
      "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
      "entity_type": "clip",
      "entity_id": "a1b2c3d4-0000-4000-8000-000000000001",
      "stage": "vlm_enrich",
      "service_name": "vlm-worker",
      "worker_id": "vlm-worker-1",
      "status": "SUCCEEDED",
      "queued_at": "2026-12-30T09:42:00.000Z",
      "started_at": "2026-12-30T09:42:00.140Z",
      "finished_at": "2026-12-30T09:42:03.240Z",
      "wait_ms": 140,
      "processing_ms": 3100,
      "total_ms": 3240,
      "retry_count": 0,
      "metadata_json": {"provider": "gemini", "keyframes": 5},
      "error_message": null
    }
  ]
}
```

### 6.3.1. `GET /api/v1/operator/sessions/{session_id}/trace/summary`
Returns the Level-1 funnel summary across all 7 canonical stages in exact pipeline order (`collect_segment`, `stt_api`, `feature_encode`, `model2_predict`, `expand_clip`, `clip_cut`, `vlm_enrich`) plus per-highlight lineage rollups ordered by `rank ASC`.
Returns `404 SESSION_NOT_FOUND` when the session does not exist.
```json
{
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "has_trace_data": true,
  "total_spans": 7,
  "stages": [
    {
      "stage": "collect_segment",
      "label": "Capture Segments",
      "service_name": "collector",
      "total_count": 2,
      "succeeded_count": 2,
      "failed_count": 0,
      "retrying_count": 0,
      "skipped_count": 0,
      "p50_ms": 120.0,
      "p95_ms": 147.0,
      "avg_ms": 120.0,
      "avg_wait_ms": 10.0
    }
  ],
  "highlights": [
    {
      "highlight_id": "b2c3d4e5-0000-4000-8000-000000000001",
      "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
      "source_seed_id": "c3d4e5f6-0000-4000-8000-000000000001",
      "rank": 1,
      "start_sec": 0.0,
      "end_sec": 20.0,
      "duration_sec": 20.0,
      "confidence": 0.94,
      "expansion_mode": "learned",
      "cut_status": "READY",
      "vlm_status": "READY",
      "product_name": "Serum Pro",
      "price_text": "$19",
      "promo_text": "Flash 20%",
      "covered_segment_count": 2,
      "has_trace_data": true,
      "failed_stage_count": 0,
      "total_processing_ms": 3920
    }
  ]
}
```

### 6.3.2. `GET /api/v1/operator/sessions/{session_id}/highlights/{clip_id}/lineage`
Returns the Level-2 causal 7-step lineage drill-down for one clip inside a session.
Returns `404 SESSION_NOT_FOUND` when the session is missing and `404 CLIP_NOT_FOUND` when the clip is missing or belongs to another session.
When the clip has no matched real `pipeline_trace_events`, the response returns `has_trace_data: false` and `steps: []` alongside `highlight_summary`.
When matched spans exist, `steps` contains all 7 ordered steps (`step_number` `1..7`), with `is_grouped: true` on steps 1-3 (paginated via `segment_offset` default `0` and `segment_limit` `1..200` default `10`) and `is_grouped: false` on steps 4-7.
Each step aggregates chronological latest status per `(entity_type, entity_id)` using precedence `FAILED > RETRYING > RUNNING > PENDING > SUCCEEDED > SKIPPED` (with `QUEUED` mapped to `PENDING` and empty steps marked `MISSING`).
```json
{
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
  "highlight_id": "b2c3d4e5-0000-4000-8000-000000000001",
  "has_trace_data": true,
  "segment_offset": 0,
  "segment_limit": 10,
  "highlight_summary": {
    "highlight_id": "b2c3d4e5-0000-4000-8000-000000000001",
    "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
    "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
    "source_seed_id": "c3d4e5f6-0000-4000-8000-000000000001",
    "rank": 1,
    "start_sec": 0.0,
    "end_sec": 20.0,
    "duration_sec": 20.0,
    "confidence": 0.94,
    "expansion_mode": "learned",
    "head_version": "head-v1",
    "cut_status": "READY",
    "vlm_status": "READY",
    "product_name": "Serum Pro",
    "price_text": "$19",
    "promo_text": "Flash 20%",
    "covered_segment_count": 2,
    "covered_segment_indices": [0, 1],
    "seed_frame": 2,
    "seed_sec": 10.0
  },
  "steps": [
    {
      "step_number": 1,
      "stage": "collect_segment",
      "label": "Capture Segments",
      "service_name": "collector",
      "entity_type": "segment",
      "is_grouped": true,
      "status": "SUCCEEDED",
      "total_spans": 2,
      "succeeded_count": 2,
      "failed_count": 0,
      "retrying_count": 0,
      "skipped_count": 0,
      "total_wait_ms": 20,
      "total_processing_ms": 240,
      "avg_processing_ms": 120.0,
      "p95_processing_ms": 138.0,
      "started_at": "2026-12-30T09:40:00.000Z",
      "finished_at": "2026-12-30T09:40:20.000Z",
      "worker_ids": ["collector-1"],
      "business_context": "Captured 2 covered segment(s) across 20.0s highlight window (2/2 succeeded).",
      "error_message": null,
      "spans": [],
      "has_more_spans": false
    }
  ]
}
```

### 6.4. `GET /api/v1/operator/kafka`
Probes all 7 canonical v2 topics (`livestream.media.segments`, `livestream.frames.ready`, `livestream.highlights.seeds`, `livestream.highlights.ready`, `livestream.clips.cut`, `livestream.clips.ready`, `livestream.pipeline.dlq`), consumer groups, Spark checkpoint lag attribution, and DLQ counts:
```json
{
  "probe_status": "ok",
  "topics": [
    {
      "topic": "livestream.clips.cut",
      "partitions": [
        {"partition": 0, "low_offset": 0, "high_offset": 18},
        {"partition": 1, "low_offset": 0, "high_offset": 14},
        {"partition": 2, "low_offset": 0, "high_offset": 10}
      ],
      "total_messages": 42,
      "consumer_groups": [
        {"group_id": "vlm-worker-group", "committed_offset": 41, "lag": 1}
      ]
    }
  ],
  "spark_checkpoint_lag": {
    "source_topic": "livestream.frames.ready",
    "latest_batch_id": 128,
    "committed_offsets": {"0": 210, "1": 195},
    "estimated_lag": 0,
    "last_batch_at": "2026-12-30T10:21:55Z"
  },
  "dlq_count": 1,
  "generated_at": "2026-12-30T10:22:00Z"
}
```

### 6.5. `GET /api/v1/operator/services`
Returns per-service runtime status, version, loaded model metadata, worker counts, last error, and uptime/restart counts across `api`, `collector`, `stt`, `model-service`, `spark`, `cutter`, and `vlm-worker`.

### 6.6. `GET /api/v1/operator/logs`
Queries structured pipeline events and failed session records in SQL without a 1000-row cap.
Supports filtering by `level` (`info | warn | error`), `service`, `session_id`, and `q`, with `limit` (default `30`, range `1..500`) and `offset` (default `0`, `>= 0`).
Returns `items`, exact `total`, and `has_more`, while redacting secrets and never exposing raw tracebacks.

### 6.7. `POST /api/v1/operator/retry`
Executes a safe targeted retry without restarting containers:
```json
{
  "target_type": "clip_vlm",
  "target_id": "a1b2c3d4-0000-4000-8000-000000000005",
  "session_id": "9f11a4f4-31be-450b-8c7e-1234567890ab"
}
```
Supported `target_type` values: `clip_vlm`, `clip_cut`, `dlq_item`, and `segment_stage`.
Returns `202 Accepted` with `{"accepted": true, "target_type": "clip_vlm", "target_id": "...", "retry_queued_at": "..."}` or `409 RETRY_NOT_ALLOWED` when the target state cannot be safely retried.

---

## 7. Server-Sent Events (SSE) Contracts

### 7.1. `GET /api/v1/sessions/stream` (Workspace SSE)
Emits progressive workspace events:
- `channel.status`: watched channel flips between `OFFLINE`, `LIVE`, `RECORDING`, `ERROR` (or `skip_reason` changes).
- `session.progress`: `processed_minutes` or `status` advances.
- `session.seed_detected`: Pipeline 1 closes a run and emits `livestream.highlights.seeds`.
- `session.clip_cut`: Cutter finishes cutting a clip (`livestream.clips.cut`; video is immediately playable while `vlm_status = "PENDING"`).
- `session.clip_enriched`: Async VLM finishes (`livestream.clips.ready`; product info and `explanation` appear).
- `session.completed`: Final batch completes (`status = "READY"` or `"PARTIAL"`).
- `session.failed`: Session transitions to `"FAILED"`.
- `upload.progress`: Chunked upload `bytes_received` or terminal status updates (`INITIATED -> UPLOADING -> COMPLETED | FAILED | ABORTED`).
- `export.progress`: Async zip export advances `processed_clips / total_clips`.
- `export.ready`: Async zip export reaches `READY` (or `FAILED`) with `download_url`.
- `clip.reviewed`: Clip `review_status`, `review_note`, and `reviewed_at` update.
- `session.resync`: Emitted on SSE reconnect when exact delta recovery is unavailable.

### 7.2. `GET /api/v1/operator/stream` (Operator SSE)
Streams live diagnostics for Operator Mode with `Last-Event-ID` reconnect support:
- `trace.event`: Newly recorded `pipeline_trace_events` row.
- `dataflow.snapshot`: Periodic node throughput/latency/queue snapshot.
- `kafka.lag`: Periodic per-topic and Spark checkpoint lag update.
- `alert.raised`: New `FAILED` trace span, DLQ event, or dependency degradation.
- `operator.resync`: Emitted when the client falls behind the replay buffer and must refetch `/api/v1/operator/*`.
- **Client Pause/Resume Note:** Operator UI screens MUST provide an explicit **Pause / Resume Live Stream** toggle that buffers or suspends incoming `operator/stream` updates in the browser so rows and waterfalls never jump while inspecting an incident.

---

## 8. Error Envelope (`ProblemDetails`)

All 4xx/5xx responses return `application/problem+json` without internal tracebacks:
```json
{
  "type": "https://highlight-system.local/errors/session-active",
  "title": "Session is still active",
  "status": 409,
  "detail": "Stop the active session before deleting it.",
  "error_code": "SESSION_ACTIVE_CONFLICT"
}
```

### Canonical `error_code` Reference

| HTTP Status | `error_code` | Trigger Condition |
| :---: | :--- | :--- |
| `400` | `INVALID_REPLAY_PATH` | Replay input path is invalid or escapes `REPLAY_DATA_DIR` |
| `400` | `INVALID_UPLOAD_PART` | Chunk part number or byte range violates upload contract |
| `404` | `CHANNEL_NOT_FOUND` | Referenced `channel_id` does not exist |
| `404` | `SESSION_NOT_FOUND` | Referenced `session_id` does not exist |
| `404` | `CLIP_NOT_FOUND` | Referenced `clip_id` or its `.mp4` object does not exist |
| `404` | `PRODUCT_IMAGE_NOT_FOUND` | VLM product thumbnail is not available |
| `404` | `UPLOAD_NOT_FOUND` | Referenced `upload_id` does not exist |
| `404` | `EXPORT_NOT_FOUND` | Referenced `job_id` does not exist |
| `409` | `CHANNEL_ALREADY_EXISTS` | Duplicate `unique_id` on single channel creation |
| `409` | `SESSION_ACTIVE_CONFLICT` | Attempting to delete a non-terminal session |
| `409` | `CLIP_CUT_FAILED` | Streaming/downloading/retrying VLM for a clip whose cut failed |
| `409` | `UPLOAD_INCOMPLETE` | `complete` called before all required chunks were uploaded |
| `409` | `EXPORT_NOT_READY` | Zip download requested before export job reached `READY` |
| `409` | `RETRY_NOT_ALLOWED` | Operator or VLM retry target is already running or invalid for retry |
| `410` | `UPLOAD_EXPIRED` | Upload session exceeded `UPLOAD_RETENTION_HOURS` |
| `410` | `EXPORT_EXPIRED` | Export archive exceeded `EXPORT_ZIP_TTL_HOURS` |
| `413` | `UPLOAD_TOO_LARGE` | Declared or received upload exceeds `MAX_UPLOAD_BYTES` |
| `416` | `RANGE_NOT_SATISFIABLE` | Byte `Range` header is outside clip object bounds |
| `422` | `VALIDATION_ERROR` | Request schema or query parameter validation failed |
| `422` | `INVALID_SETTING_VALUE` | Runtime setting value violates domain bounds |
| `422` | `INVALID_REVIEW_STATUS` | Review status is outside `UNREVIEWED | APPROVED | REJECTED` |
| `422` | `EXPORT_EMPTY_SELECTION` | Export scope and filters matched zero eligible clips |
| `503` | `DATABASE_UNAVAILABLE` | PostgreSQL query or connection failure |
| `503` | `STORAGE_UNAVAILABLE` | MinIO object read, write, or delete failure |
| `503` | `REPLAY_UNAVAILABLE` | Replay runner could not start |
| `503` | `OPERATOR_PROBE_UNAVAILABLE` | Kafka admin or service health probe failed |
| `500` | `INTERNAL_ERROR` | Unhandled server error |
