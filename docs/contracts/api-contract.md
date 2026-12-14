# FastAPI REST & SSE Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Base Path:** `/api/v1`
> **Auth:** None (open single-workspace dashboard)

---

## 1. Endpoints Matrix

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | API process liveness without dependency probes |
| `GET` | `/api/v1/health` | Phase 5 dependency readiness for PostgreSQL, MinIO, Kafka, and the model service |
| `POST` | `/api/v1/uploads/init` | Validate `.mp4` metadata and return a `job_id` + short-lived presigned MinIO `PUT` URL (`MINIO_PUBLIC_ENDPOINT`) |
| `POST` | `/api/v1/uploads/{job_id}/complete` | Verify uploaded object via MinIO `HEAD`, create `UPLOADED` job row, and emit `livestream.video.uploaded` |
| `GET` | `/api/v1/jobs` | List jobs with status, chunk progress (`processed_chunks / total_chunks`), and clip counts |
| `GET` | `/api/v1/jobs/{job_id}` | Detailed job view including transcript segments, ranked highlights, and cut clips |
| `DELETE` | `/api/v1/jobs/{job_id}` | Delete a terminal (`READY` or `FAILED`) job record and associated MinIO objects |
| `GET` | `/api/v1/jobs/stream` | Server-Sent Events (SSE) pushing live status, chunk progress, and clip readiness |
| `GET` | `/api/v1/clips/{clip_id}/stream` | HTTP range-capable MP4 video stream for browser playback |
| `GET` | `/api/v1/clips/{clip_id}/download` | Attachment download (`Content-Disposition: attachment`) of raw short `.mp4` |
| `GET` | `/api/v1/telemetry/summary` | SE363 system metrics: latency percentiles, throughput, Kafka lag, and stage breakdown |

---

## 2. Core Request & Response Contracts

Both upload control-plane POST routes accept `application/json` metadata bodies up to 16 KiB, including streamed requests without `Content-Length`.
They reject other media types with `415` (`UNSUPPORTED_MEDIA_TYPE`) and oversized metadata with `413` (`REQUEST_BODY_TOO_LARGE`).

### 2.1. `POST /api/v1/uploads/init`
Validates `.mp4` upload metadata and issues a short-lived single-PUT presigned URL signed against `MINIO_PUBLIC_ENDPOINT`.
Does not insert a PostgreSQL `jobs` row on `init` to avoid orphaned records on abandoned uploads.
Rejects invalid extensions, unsupported content types, or `file_size_bytes <= 0` / `> UPLOAD_MAX_SIZE_BYTES` (default 5 GiB) with `400` / `413` `ProblemDetails` (`INVALID_VIDEO_FORMAT`, `UPLOAD_TOO_LARGE`).
The filename must be an MP4 basename with at most 255 characters and no path separators, `..`, or control characters.
The browser must send all `required_headers` on the PUT request.

- **Request (`application/json`):**
```json
{
  "source_filename": "live_001.mp4",
  "content_type": "video/mp4",
  "file_size_bytes": 524288000
}
```
- **Status `200 OK`:**
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "object_key": "uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4",
  "upload_url": "http://localhost:9000/highlight-lake/uploads/9f11a4f4-31be-450b-8c7e-1234567890ab/video.mp4?X-Amz-Algorithm=...",
  "method": "PUT",
  "required_headers": {
    "Content-Type": "video/mp4",
    "x-amz-tagging": "upload_state=unconfirmed",
    "If-None-Match": "*"
  },
  "expires_in_sec": 3600
}
```

### 2.2. `POST /api/v1/uploads/{job_id}/complete`
Verifies `uploads/{job_id}/video.mp4` via MinIO `HEAD` (`stat_object`), returning `404` (`UPLOAD_OBJECT_NOT_FOUND`) if missing or `400` (`EMPTY_UPLOAD`) if `Content-Length == 0`.
Returns `413` (`UPLOAD_TOO_LARGE`) if the stored size exceeds `UPLOAD_MAX_SIZE_BYTES`.
After verifying the object, removes its unconfirmed tag before acknowledging the upload.
Uses MinIO `Content-Length` as the authoritative `file_size_bytes` and commits the idempotent `jobs (status='UPLOADED')` insert before publishing `livestream.video.uploaded` on first creation.
The committed `UPLOADED` row records the dispatch intent and is never deleted on publish failure.
The first call returns `503` (`UPLOAD_PUBLISH_FAILED`) on definitive Kafka non-delivery or `503` (`UPLOAD_PUBLISH_TIMEOUT`) on uncertain delivery, while retaining the job in both cases.
Repeat calls return `202 Accepted` with the existing job record without publishing again, including after an API restart or while the first publication is pending.
The ingest worker claims at most one stale `UPLOADED` job per sweep and commits its refreshed timestamp before publishing to Kafka.
If publishing fails, the refreshed timestamp delays that job's next attempt for the recovery grace period so other stale jobs can proceed.
`INGEST_UPLOAD_RECOVERY_INTERVAL_SEC` defaults to 5 seconds and `INGEST_UPLOAD_RECOVERY_GRACE_SEC` defaults to 15 seconds.
Delayed delivery and recovery can produce multiple events with the same job key, but replay does not create duplicate chunks or metrics for a completed ingest.

- **Request (`application/json`):**
```json
{
  "source_filename": "live_001.mp4"
}
```
- **Status `202 Accepted`:**
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "source_filename": "live_001.mp4",
  "status": "UPLOADED",
  "file_size_bytes": 524288000,
  "created_at": "2026-12-06T12:00:00Z"
}
```

### 2.3. `GET /api/v1/jobs`
Returns a JSON array of jobs ordered newest first by `created_at`.
Each item includes the completion response fields plus `duration_sec`, `total_chunks`, `processed_chunks`, `clip_count`, `highlights_finalized`, `error_message`, `updated_at`, and `completed_at`.

### 2.4. `GET /api/v1/jobs/{job_id}`
While `status` is `'STREAMING'` or `'CUTTING'`, `highlights` already lists finalized intervals discovered so far, ordered by `confidence DESC, start_sec ASC` with dynamically computed `rank` (provisional until `status = 'READY'`).
Each highlight includes `clip` as soon as its short has been cut, or `"clip": null` while cutting is still in flight.
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "source_filename": "live_001.mp4",
  "status": "READY",
  "duration_sec": 3600.5,
  "total_chunks": 144,
  "processed_chunks": 144,
  "highlights_finalized": true,
  "highlights": [
    {
      "highlight_id": "e1c11820-90b5-4d2e-9440-100000000001",
      "rank": 1,
      "start_sec": 160.2,
      "end_sec": 214.8,
      "confidence": 0.91,
      "label": "highlight",
      "clip": {
        "clip_id": "a1b2c3d4-0000-4000-8000-000000000001",
        "cut_mode": "stream_copy",
        "duration_sec": 54.6,
        "stream_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/stream",
        "download_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/download"
      }
    }
  ]
}
```

### 2.5. `DELETE /api/v1/jobs/{job_id}`
Deletes a terminal job (`status` in `READY` or `FAILED`), its MinIO objects under `uploads/{job_id}/`, `chunks/{job_id}/`, `transcripts/{job_id}/`, and `clips/{job_id}/`, and its PostgreSQL `jobs` row (cascading child rows).
Locks the job row (`SELECT ... FOR UPDATE` on PostgreSQL) before deleting objects so in-flight workers cannot recreate orphaned media.
Returns `409 Conflict` (`ProblemDetails`, `error_code: "JOB_ACTIVE_CONFLICT"`) when the job is still active (`UPLOADED`, `CHUNKING`, `STREAMING`, or `CUTTING`).
Returns `404` (`JOB_NOT_FOUND`) when the job does not exist and `503` (`STORAGE_UNAVAILABLE`) if MinIO deletion fails.
- **Status `200 OK`:**
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "deleted": true,
  "deleted_objects": 5
}
```

### 2.6. `GET /api/v1/telemetry/summary`
```json
{
  "window_minutes": 60,
  "active_jobs": 3,
  "completed_jobs": 12,
  "kafka_consumer_lag": 4,
  "throughput_audio_min_per_wall_min": 8.4,
  "stage_latency_ms": {
    "ingest_chunk": {"p50": 420, "p95": 890},
    "stt_api": {"p50": 1150, "p95": 2400},
    "model_predict": {"p50": 18, "p95": 45},
    "spark_microbatch": {"p50": 1800, "p95": 3500},
    "clip_cut": {"p50": 210, "p95": 650}
  }
}
```

### 2.7. `GET /api/v1/jobs/stream` (SSE)
Server-Sent Events endpoint pushing live chunk progress, mid-video clip availability, and terminal job states from `livestream.clips.ready` plus PostgreSQL delta polling.
- **`job.progress`**: emitted as `processed_chunks` or `status` advances.
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "status": "STREAMING",
  "total_chunks": 144,
  "processed_chunks": 36,
  "clip_count": 1
}
```
- **`job.clips_updated`**: emitted whenever a mid-video cutter batch finishes cutting new clips while `status` remains `"STREAMING"` or `"CUTTING"`.
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "batch_seq": 0,
  "status": "STREAMING",
  "new_clip_ids": [
    "a1b2c3d4-0000-4000-8000-000000000001"
  ],
  "clip_count": 1
}
```
- **`job.completed`**: emitted once `is_final_batch = true` finishes and `jobs.status` transitions to `"READY"`.
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "status": "READY",
  "clip_count": 4
}
```
- **`job.failed`**: emitted if a job enters `"FAILED"` state.
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "status": "FAILED",
  "error_message": "STT provider timed out after max retries"
}
```
- **`job.resync`**: emitted once upon database recovery when neither a pre-connect MVCC snapshot nor database commit timestamps were available to identify changes committed during recovery.
Clients must perform a full REST resynchronization when this event arrives.
PostgreSQL with either visibility mechanism and normal SQLite subscriptions without an initial read outage do not emit this event.
```json
{
  "reason": "snapshot_unavailable"
}
```

---

### 2.8. `GET /health` and `GET /api/v1/health`

`GET /health` returns `200 OK` with `{"status":"ok"}` without contacting dependencies.
`GET /api/v1/health` returns `200 OK` with `status: "ok"` when every dependency responds, or `status: "degraded"` when any check fails.
The `dependencies` object contains `postgres`, `minio`, `kafka`, and `model_service`, each with `status` (`"ok"` or `"error"`), `latency_ms` (number or `null`), and `detail` (safe string or `null`).

---

## 3. Error Envelope (`ProblemDetails`)

All 4xx/5xx responses return `application/problem+json` without internal tracebacks:
```json
{
  "type": "https://highlight-system.local/errors/invalid-media",
  "title": "Unsupported video upload",
  "status": 400,
  "detail": "File 'notes.txt' does not match supported container .mp4",
  "error_code": "INVALID_VIDEO_FORMAT"
}
```
