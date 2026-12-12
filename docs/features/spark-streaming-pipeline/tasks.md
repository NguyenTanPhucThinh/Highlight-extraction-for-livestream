# Execution Checklist: Spark Structured Streaming Pipeline

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: Pure Stream Logic & Deduplication
- [ ] Implement global offset alignment and overlap midpoint deduplication in `serving/spark/transcript_merger.py`.
- [ ] Implement sliding-window aggregation, safe-to-finalize frontier (`F - end_sec > CLIP_MERGE_GAP_SEC`), deterministic UUIDv5 `highlight_id`, and interval consolidation (`CLIP_MERGE_GAP_SEC`, `CLIP_MIN_DURATION_SEC`) in `serving/spark/interval_decoder.py`.
- [ ] Write deterministic unit tests for cross-chunk seam deduplication and interval merging.

## Phase 2: Spark Streaming Job & Sinks
- [ ] Implement `serving/spark/streaming_job.py` reading `livestream.audio.chunks` from Kafka.
- [ ] Implement `Iterator Pandas UDF` calling `STTProvider` (never importing vendor SDKs directly).
- [ ] Implement `applyInPandasWithState` stateful per-`job_id` segment buffer, frontier tracking, and prefix eviction calling `model-service` (with optional `embedded_ai` benchmark switch).
- [ ] Implement `foreachBatch` sinks: MinIO (`transcripts/`, `analytics/metrics/`), PostgreSQL idempotent upserts (`highlights` keyed by UUIDv5 `id`, `jobs.highlights_finalized` on `is_final_batch`), incremental Kafka `livestream.highlights.ready` (`batch_seq`, `is_final_batch`), and `livestream.pipeline.dlq`.
- [ ] Register `StreamingQueryListener` to log `spark_microbatch` durations and Kafka input rate into `pipeline_metrics`.

## Phase 3: Tests & Verification
- [ ] Run PySpark local-mode integration test with `MockSTTProvider` and mock `model-service`.
- [ ] Verify checkpoint recovery and zero duplicate rows under simulated batch replay.
- [ ] Run `python3 scripts/check_guardrails.py` and `pytest`.
