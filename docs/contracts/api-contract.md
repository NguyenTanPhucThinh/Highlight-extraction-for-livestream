# FastAPI REST & SSE Contract

> **Layer:** Layer 2 - Contracts (SSoT)
> **Base Path:** `/api/v1`
> **Auth:** None (open single-workspace dashboard)

---

## 1. Endpoints Matrix

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | API process liveness without dependency probes |
| `GET` | `/api/v1/health` | Readiness for PostgreSQL, MinIO, Kafka, and `model-service` (`encoder`, `model2`, `expansion`) |
| `GET` | `/api/v1/channels` | List watched TikTok channels with live status and lease metadata |
| `POST` | `/api/v1/channels` | Add a TikTok `@username` or LIVE URL to the watchlist |
| `PATCH` | `/api/v1/channels/{channel_id}` | Toggle `enabled`, update `display_name`, or change `poll_interval_sec` |
| `DELETE` | `/api/v1/channels/{channel_id}` | Remove a channel from the watchlist |
| `GET` | `/api/v1/sessions` | List live and replay sessions ordered newest first (with `processed_minutes`) |
| `GET` | `/api/v1/sessions/{session_id}` | Full session detail: 5s frames summary, `seeds`, ranked `highlights`, and `clips` with VLM product/price info |
| `POST` | `/api/v1/sessions/replay` | Launch deterministic Live Replay (`video.mp4` + optional `events.jsonl`) |
| `POST` | `/api/v1/sessions/{session_id}/stop` | Gracefully stop an active live capture or replay session |
| `DELETE` | `/api/v1/sessions/{session_id}` | Delete a terminal session (`READY`, `PARTIAL`, `FAILED`) and MinIO objects |
| `GET` | `/api/v1/sessions/stream` | SSE pushing channel status, progress, seeds, `clip_cut`, `clip_enriched`, and terminal states |
| `GET` | `/api/v1/clips/{clip_id}/stream` | HTTP `206 Partial Content` range-capable MP4 video stream |
| `GET` | `/api/v1/clips/{clip_id}/download` | Attachment download (`Content-Disposition: attachment`) of raw short `.mp4` |
| `GET` | `/api/v1/clips/{clip_id}/product-image` | Serves VLM-selected thumbnail JPEG (`clips/<session_id>/<highlight_id>_product.jpg`) |
| `GET` | `/api/v1/telemetry/summary` | SE363 10-stage metrics: `p50`/`p95`, throughput (`live_min_per_wall_min`), Kafka lag, active counts |

---

## 2. Key Response Payloads

### 2.1. `GET /api/v1/sessions/{session_id}`
Displays two-phase clip state: a cut clip is immediately playable while `vlm_status` is `"PENDING"`; product name, price, promo, and thumbnail populate automatically once `vlm_status` reaches `"READY"`.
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
        "product": {
          "product_name": "Ao thun cotton form rong",
          "price_text": "99.000d",
          "promo_text": "Freeship trong live",
          "product_confidence": 0.94,
          "best_frame_index": 96,
          "image_url": "/api/v1/clips/a1b2c3d4-0000-4000-8000-000000000001/product-image"
        }
      }
    }
  ]
}
```

### 2.2. `GET /api/v1/telemetry/summary`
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

### 2.3. `GET /api/v1/sessions/stream` (2-Phase SSE Events)
- `channel.status`: watched channel flips between `OFFLINE`, `LIVE`, `RECORDING`, `ERROR`.
- `session.progress`: `processed_minutes` or `status` advances.
- `session.seed_detected`: Pipeline 1 closes a run and emits `livestream.highlights.seeds`.
- `session.clip_cut`: Cutter finishes cutting a clip (`livestream.clips.cut`; video is immediately playable while `vlm_status = "PENDING"`).
- `session.clip_enriched`: Async VLM finishes (`livestream.clips.ready`; product name, price, promo, and thumbnail appear).
- `session.completed`: Final batch completes (`status = "READY"` or `"PARTIAL"`).
- `session.failed`: Session transitions to `"FAILED"`.
- `session.resync`: Emitted on SSE reconnect when exact delta recovery is unavailable.

---

## 3. Error Envelope (`ProblemDetails`)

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
