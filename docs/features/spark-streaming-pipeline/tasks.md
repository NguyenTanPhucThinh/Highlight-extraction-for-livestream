# Execution Checklist: Spark Structured Streaming Pipeline

> **Specification:** [spec.md](./spec.md)
> **Status:** Completed

---

## Phase 1: Pure Stream Logic & Deduplication
- [x] Implement global offset alignment and overlap midpoint deduplication in `serving/spark/transcript_merger.py`.
- [x] Implement sliding-window aggregation, safe-to-finalize frontier (`F - end_sec > CLIP_MERGE_GAP_SEC`), deterministic UUIDv5 `highlight_id`, and interval consolidation (`CLIP_MERGE_GAP_SEC`, `CLIP_MIN_DURATION_SEC`) in `serving/spark/interval_decoder.py`.
- [x] Write deterministic unit tests for cross-chunk seam deduplication and interval merging.

## Phase 2: Spark Streaming Job & Sinks
- [x] Implement `serving/spark/streaming_job.py` reading `livestream.audio.chunks` from Kafka.
- [x] Implement `Iterator Pandas UDF` calling `STTProvider` (never importing vendor SDKs directly).
- [x] Implement `applyInPandasWithState` stateful per-`job_id` segment buffer, frontier tracking, and prefix eviction calling `model-service` (with optional `embedded_ai` benchmark switch).
- [x] Implement `foreachBatch` sinks: MinIO (`transcripts/`, `analytics/metrics/`), PostgreSQL idempotent upserts (`highlights` keyed by UUIDv5 `id`, `jobs.highlights_finalized` on `is_final_batch`), incremental Kafka `livestream.highlights.ready` (`batch_seq`, `is_final_batch`), and `livestream.pipeline.dlq`.
- [x] Register `StreamingQueryListener` to log `spark_microbatch` durations and Kafka input counts into `pipeline_metrics`.

## Phase 3: Tests & Verification
- [x] Verify PySpark local mode with `MockSTTProvider` and mock `model-service` in Docker.
- [x] Verify checkpoint recovery and zero duplicate rows under simulated batch replay.
- [x] Mount the same checkpoint volume on the Docker worker and streaming driver for durable state-store recovery.
- [x] Run `python3 scripts/check_guardrails.py` and `pytest`.
