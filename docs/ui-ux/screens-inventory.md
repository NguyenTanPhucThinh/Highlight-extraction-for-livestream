# Web Workspace Screen Inventory

> **Scope:** Open single-workspace SPA (`serving/web/`), no authentication routes

---

## 1. Routes & Views

| Route | View Name | Primary Purpose | Core Components |
| :--- | :--- | :--- | :--- |
| `/` | **Workspace Overview & Multi-Upload** | Drag-and-drop N recorded `.mp4` videos in parallel and watch live pipeline progress | `BatchUploadDropzone`, `JobQueueTable`, `PipelineSummaryStrip` |
| `/jobs/:jobId` | **Highlight Timeline & Shorts Viewer** | Inspect extracted highlight segments, play cut short `.mp4` clips inline, download clips, and inspect transcript context | `HighlightTimelineBar`, `ShortClipPlayer`, `HighlightListCard`, `TranscriptDrawer` |
| `/telemetry` | **SE363 System Telemetry** | Monitor Big Data runtime performance across parallel videos for live course evaluation | `LatencyPercentileChart`, `ThroughputBarChart`, `KafkaLagGauge`, `ServiceHealthGrid` |

---

## 2. Key Interaction Rules

1. **Parallel Upload Queue:** Selecting multiple files issues per-file `POST /api/v1/uploads/init` requests, streams each `.mp4` directly to MinIO via presigned `PUT` with independent progress bars/retries, and confirms via `POST /api/v1/uploads/{job_id}/complete` (`202 Accepted`) to attach live SSE tracking.
2. **Progressive Mid-Video Clip Playback:** While a job is still `STREAMING`, `job.clips_updated` SSE events increment `clip_count` live and `/jobs/:jobId` lets operators preview and download already-cut clips immediately while dynamic ranks update as new highlights arrive.
3. **Zero-Edit Playback Clarity:** Clip cards display exact `start_sec -> end_sec`, `duration_sec`, `confidence`, and `cut_mode` (`stream_copy` vs `accurate_reencode`) along with one-click download.
4. **Telemetry Polling / Stream Window:** The telemetry page queries `GET /api/v1/telemetry/summary` on a 5-second interval and displays explicit `p50` / `p95` stage timings plus Kafka consumer lag.
