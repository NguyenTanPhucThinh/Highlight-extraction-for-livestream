# Feature Specification: Web Dashboard, Clip Player & SE363 Telemetry

> **Status:** Approved
> **Target Modules:** `serving/api/` (query, SSE, clip stream, telemetry routes) + `serving/web/` (React 19 + Vite SPA)
> **Related Contracts:** [`api-contract.md`](../../contracts/api-contract.md), [`screens-inventory.md`](../../ui-ux/screens-inventory.md), [`design-tokens.md`](../../ui-ux/design-tokens.md)

---

## 1. Goal & Scope

### Primary Goal
Deliver a clean, open single-workspace web interface enabling concurrent multi-video uploads, live SSE pipeline tracking, interactive highlight timeline exploration, direct short-clip playback/download, and real-time SE363 Big Data telemetry charts.

### In-Scope
- [x] Parallel multi-file dropzone uploading N recorded `.mp4` files with per-file progress bars.
- [x] Live Jobs Queue updating automatically over `GET /api/v1/jobs/stream` (SSE) with growing mid-video `clip_count` via `job.clips_updated`.
- [x] Job Detail view displaying video metadata, timeline markers, dynamically ranked highlights (`rank`, `start_sec`, `end_sec`, `confidence` - provisional while `STREAMING`/`CUTTING`, final on `READY`), inline `<video>` player (`Range` requests) usable mid-video as clips arrive, and one-click `.mp4` download.
- [x] SE363 System Telemetry dashboard visualizing `p50`/`p95` stage latency (`ingest_chunk`, `stt_api`, `model_predict`, `spark_microbatch`, `clip_cut`), throughput (`audio-min/wall-min`), and Kafka lag via Recharts.

### Out-of-Scope
- Login screens, user registration, role switching, or video timeline trimming/editing controls in the UI.

---

## 2. Data & Control Flow

```mermaid
sequenceDiagram
    autonumber
    participant User as Operator Browser
    participant Web as React/Vite SPA
    participant API as FastAPI Backend
    participant PG as PostgreSQL
    participant MinIO as MinIO

    User->>Web: Drop N recorded MP4 files
    par Parallel per-file upload
        Web->>API: POST /api/v1/uploads/init
        API-->>Web: job_id + presigned PUT URL
        Web->>MinIO: Direct PUT video.mp4 (per-file progress)
        Web->>API: POST /api/v1/uploads/{job_id}/complete
        API-->>Web: 202 Accepted (job_id)
    end
    Web->>API: Subscribe GET /api/v1/jobs/stream (SSE)
    API-->>Web: Push job.progress, job.clips_updated (mid-video), job.completed
    User->>Web: Open job detail (during STREAMING or READY) & click cut clip
    Web->>API: GET /api/v1/clips/{clip_id}/stream (Range bytes)
    API->>MinIO: Stream byte range
    MinIO-->>Web: Playable short MP4
    Web->>API: GET /api/v1/telemetry/summary
    API->>PG: Aggregate pipeline_metrics & Kafka lag
    PG-->>Web: Render Recharts telemetry panels
```

---

## 3. Invariants & Edge Cases

- **No Raw Video Buffering in API Memory:** FastAPI never handles raw video upload bytes (clients upload directly to MinIO via presigned `PUT` URLs) and proxies range-byte clip playback without loading entire multi-GB files into Python heap.
- **SSE Reconnect Safety:** Client handles transient SSE disconnects using `EventSource` automatic reconnect plus fallback polling on `GET /api/v1/jobs`.
- **Page Line Budget:** Keep individual React page files under 300 lines by separating hooks (`useJobStream`, `useTelemetry`) and modular UI cards.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Upload multiple videos and watch live progress to clip playback
  Given the user opens the open single-workspace dashboard
  When the user uploads 2 .mp4 videos in parallel
  Then both jobs appear immediately in the live queue and advance from UPLOADED -> CHUNKING -> STREAMING -> CUTTING -> READY via SSE
  And mid-video cut clips increment clip_count live and play inline while remaining chunks are still streaming
  And clicking any generated highlight short plays the cut MP4 inline and offers direct download
```
