# FastAPI REST & SSE Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Base Path:** `/api/v1`
> **Auth:** None (open single-workspace dashboard)

---

## 1. Endpoints Matrix

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/api/v1/health` | Liveness and dependency readiness (`postgres`, `minio`, `kafka`, `model_service`) |
| `POST` | `/api/v1/jobs/batch` | Parallel multi-video multipart upload creating N streaming jobs |
| `GET` | `/api/v1/jobs` | List jobs with status, chunk progress (`processed_chunks / total_chunks`), and clip counts |
| `GET` | `/api/v1/jobs/{job_id}` | Detailed job view including transcript segments, ranked highlights, and cut clips |
| `DELETE` | `/api/v1/jobs/{job_id}` | Delete job record and associated MinIO objects |
| `GET` | `/api/v1/jobs/stream` | Server-Sent Events (SSE) pushing live status, chunk progress, and clip readiness |
| `GET` | `/api/v1/clips/{clip_id}/stream` | HTTP range-capable MP4 video stream for browser playback |
| `GET` | `/api/v1/clips/{clip_id}/download` | Attachment download (`Content-Disposition: attachment`) of raw short `.mp4` |
| `GET` | `/api/v1/telemetry/summary` | SE363 system metrics: latency percentiles, throughput, Kafka lag, and stage breakdown |

---

## 2. Core Request & Response Contracts

### 2.1. `POST /api/v1/jobs/batch`
- **Content-Type:** `multipart/form-data` (`files`: repeated `.mp4` uploads).
- **Status `202 Accepted`:**
```json
{
  "jobs": [
    {
      "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
      "source_filename": "live_001.mp4",
      "status": "UPLOADED",
      "file_size_bytes": 524288000,
      "created_at": "2026-12-06T12:00:00Z"
    }
  ]
}
```

### 2.2. `GET /api/v1/jobs/{job_id}`
```json
{
  "job_id": "9f11a4f4-31be-450b-8c7e-1234567890ab",
  "source_filename": "live_001.mp4",
  "status": "READY",
  "duration_sec": 3600.5,
  "total_chunks": 144,
  "processed_chunks": 144,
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

### 2.3. `GET /api/v1/telemetry/summary`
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
