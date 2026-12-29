# ADR-002: Recorded Multi-Video Parallel Upload with Segmented Audio Chunk Streaming

> **Status:** Superseded by [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md)
> **Date:** 2026-12-06
> **Note:** Replaced by auto-monitored TikTok Live capture and Live Replay with rolling 10-second MPEG-TS segments and synchronized 1-second units.

---

## 1. Context

The serving system accepts recorded livestream videos rather than live RTMP feeds and must support uploading multiple long videos in parallel.
Sending whole raw `.mp4` files inside Kafka messages hits broker payload limits (~1 MB), while queuing one Kafka message per 2-hour video prevents fine-grained parallel processing across Spark workers.

## 2. Decision

- Support concurrent multi-file upload via FastAPI + React/Vite UI into MinIO (`uploads/{job_id}/video.mp4`).
- Emit a lightweight `livestream.video.uploaded` claim-check event per uploaded file.
- Run an `Ingest Splitter` worker that extracts 16 kHz mono FLAC chunks (30-60s duration with 5s overlap) into MinIO (`chunks/{job_id}/`) and publishes one `livestream.audio.chunks` claim-check message per chunk.
- Enforce deterministic midpoint overlap deduplication in Spark before sliding-window classification.

## 3. Alternatives Considered

- **Live TikTok/RTMP ingestion inside `serving/`:** Out of scope because the system targets recorded videos only (`crawler/` remains separate for dataset acquisition).
- **Single Kafka message per full video:** Leaves Spark executors idle on long sequential transcriptions and fails to demonstrate partitioned Big Data parallelism.

## 4. Consequences

- **Positive:** Ten concurrent 2-hour videos fan out into thousands of parallel audio chunks across Kafka partitions and Spark tasks while keeping Kafka messages under 4 KB.
- **Trade-offs:** Requires careful offset math (`chunk_start_sec + local_sec`) and overlap seam deduplication (`handoff_sec`).
