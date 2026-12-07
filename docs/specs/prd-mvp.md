# Product Requirements Document (PRD): Parallel Livestream Highlight Shorts Extraction System

> **Layer:** Master Specifications
> **Status:** Approved Architecture Baseline
> **Scope:** Big Data streaming and video-cutting application (`serving/`), decoupled from external offline model training (`training/`)

---

## 1. Problem Statement & Goals

Long Vietnamese e-commerce livestreams typically last 30 minutes to 4 hours.
Merchants and content operators want to automatically extract short highlight clips from recorded livestreams without manual scrubbing or video editing.
At scale, operators upload multiple long recordings concurrently, requiring high-throughput streaming ingestion, parallel speech-to-text transcription, contextual highlight classification, and fast clip cutting.

### Primary Objectives
1. Accept parallel uploads of multiple recorded Vietnamese e-commerce livestream videos (`video.mp4`).
2. Persist raw videos and extracted audio chunks in S3-compatible object storage (MinIO).
3. Stream chunk events through Apache Kafka into Apache Spark Structured Streaming for scalable parallel processing.
4. Transcribe Vietnamese speech with accurate word/segment timestamps via a pluggable third-party commercial STT service.
5. Classify highlight intervals via a dedicated Served AI HTTP service wrapping the externally trained highlight model.
6. Cut highlight intervals into standalone `.mp4` short clips without visual or audio post-editing.
7. Provide an open single-workspace React/Vite dashboard displaying upload queues, live job progress, highlight timelines, clip playback/download, and real-time SE363 system telemetry.

---

## 2. Explicit Non-Goals (Out of Scope)

To protect delivery focus and maintain clean architectural boundaries, the following items are strictly out of scope:
- **Live RTMP / real-time stream capture inside `serving/`:** Only recorded video files are accepted by the serving pipeline (`crawler/` remains separate for dataset acquisition).
- **Online model training or Airflow retraining pipelines:** Model training happens offline in `training/`; `serving/` only loads exported artifacts via `model-inference-contract.md`.
- **Video post-production editing:** No captions, subtitles, stickers, cropping (9:16 reframing), transitions, speed-ups, background music overlays, or color grading.
- **User authentication and RBAC:** The dashboard operates as an open single-workspace application without login walls or multi-tenant isolation.
- **Highlight semantics definition inside `serving/`:** Exact highlight criteria and class definitions live in `training/`; `serving/` consumes normalized interval predictions (`start_sec`, `end_sec`, `confidence`, optional `label`).

---

## 3. Core User & System Flows

```mermaid
flowchart LR
    U["Operator"] -->|"1. Upload N videos in parallel"| W["React/Vite Web UI"]
    W -->|"2. Multipart upload"| API["FastAPI Backend"]
    API -->|"3. Put video.mp4"| MN["MinIO (uploads/)"]
    API -->|"4. Emit video.uploaded"| KF["Kafka"]
    KF -->|"5. Split overlapping audio chunks"| SP["Ingest Splitter"]
    SP -->|"6. Put chunk_*.flac + emit audio.chunks"| KF
    KF -->|"7. Consume micro-batches"| SK["Spark Structured Streaming"]
    SK -->|"8. Transcribe (vi timestamps)"| STT["Commercial STT API"]
    SK -->|"9. Classify sliding windows"| MDL["Served AI Model Service"]
    SK -->|"10. Save timelines & metrics"| PG["PostgreSQL"]
    SK -->|"11. Emit highlights.ready"| KF
    KF -->|"12. FFmpeg cut (-c copy)"| CT["Clip Cutter Worker"]
    CT -->|"13. Put clip_*.mp4"| MN
    CT -->|"14. Update READY + emit clips.ready"| API
    API -->|"15. SSE progress & clip stream"| W
```

---

## 4. Functional Requirements

| ID | Capability | Acceptance Criteria |
| :--- | :--- | :--- |
| **FR-1** | **Parallel Multi-Video Upload** | Users can select and upload multiple `.mp4` files concurrently via the dashboard or REST API, receiving distinct `job_id`s immediately. |
| **FR-2** | **Claim-Check Object Storage** | Raw videos, chunks, transcripts, Parquet metrics, and cut clips reside in MinIO under deterministic keys (`storage-layout-contract.md`). |
| **FR-3** | **Chunked Kafka + Spark Streaming** | Each uploaded video is split into overlapping 30-60s 16 kHz mono audio chunks streamed into Spark Structured Streaming with checkpointing and DLQ support. |
| **FR-4** | **Pluggable Vietnamese Commercial STT** | `STTProvider` supports Deepgram (`vi`), Google Cloud STT (`vi-VN`), Azure Speech (`vi-VN`), and deterministic `MockSTTProvider` with retry/backoff. |
| **FR-5** | **Served AI Highlight Classification** | Spark sends sliding transcript windows to `model-service` (`POST /v1/predict`), merges overlapping window probabilities, and outputs consolidated highlight intervals. |
| **FR-6** | **Zero-Edit Short-Clip Cutting** | FFmpeg extracts clips strictly using `-c copy` (falling back to accurate-seek re-encode without filters only if keyframe delta exceeds `2.0s`). |
| **FR-7** | **Timeline, Clip Playback & Telemetry UI** | Web dashboard shows live job progress via SSE, interactive highlight timestamps, inline MP4 player/download, and real-time SE363 system metrics. |

---

## 5. Non-Functional Requirements

| Category | Target |
| :--- | :--- |
| **Local Hardware Budget** | Core Docker stack operates cleanly on a 4-core CPU, 15 GiB RAM laptop without local GPU. |
| **VPS Portability** | All broker partitions, Spark worker resources, STT concurrency, and `model-service` replicas scale horizontally via `.env` and Compose overrides. |
| **Fault Tolerance** | Transient STT or inference failures retry with exponential backoff; persistent chunk errors route to `livestream.pipeline.dlq` without halting other videos. |
| **Idempotency** | Replayed Kafka offsets or Spark micro-batch retries never produce duplicate database rows or corrupted clip listings. |
