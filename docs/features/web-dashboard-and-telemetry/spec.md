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
- [x] Live Jobs Queue updating automatically over `GET /api/v1/jobs/stream` (SSE).
- [x] Job Detail view displaying video metadata, timeline markers, ranked highlights (`rank`, `start_sec`, `end_sec`, `confidence`), inline `<video>` player (`Range` requests), and one-click `.mp4` download.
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
    Web->>API: POST /api/v1/jobs/batch (multipart)
    API-->>Web: 202 Accepted (job_ids)
    Web->>API: Subscribe GET /api/v1/jobs/stream (SSE)
    API-->>Web: Push chunk & status transitions
    User->>Web: Open job detail & click highlight clip
    Web->>API: GET /api/v1/clips/{clip_id}/stream (Range bytes)
    API->>MinIO: Stream byte range
    MinIO-->>Web: Playable short MP4
    Web->>API: GET /api/v1/telemetry/summary
    API->>PG: Aggregate pipeline_metrics & Kafka lag
    PG-->>Web: Render Recharts telemetry panels
```

---

## 3. Invariants & Edge Cases

- **No Raw Video Buffering in API Memory:** FastAPI streams incoming upload parts to MinIO and proxies range-byte clip playback without loading entire multi-GB files into Python heap.
- **SSE Reconnect Safety:** Client handles transient SSE disconnects using `EventSource` automatic reconnect plus fallback polling on `GET /api/v1/jobs`.
- **Page Line Budget:** Keep individual React page files under 300 lines by separating hooks (`useJobStream`, `useTelemetry`) and modular UI cards.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Upload multiple videos and watch live progress to clip playback
  Given the user opens the open single-workspace dashboard
  When the user uploads 2 .mp4 videos in parallel
  Then both jobs appear immediately in the live queue and advance from UPLOADED -> CHUNKING -> STREAMING -> CUTTING -> READY via SSE
  And clicking any generated highlight short plays the cut MP4 inline and offers direct download
```
