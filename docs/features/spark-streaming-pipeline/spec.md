# Feature Specification: Spark Structured Streaming Pipeline

> **Status:** Approved
> **Target Module:** `serving/spark/`
> **Related Docs:** [`big-data-pipeline.md`](../../foundations/big-data-pipeline.md), [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`se363-compliance-and-evaluation.md`](../../specs/se363-compliance-and-evaluation.md)

---

## 1. Goal & Scope

### Primary Goal
Consume `livestream.audio.chunks` continuously from Kafka using Apache Spark Structured Streaming, orchestrate batched third-party STT calls, deduplicate overlapping transcript regions, assemble sliding context windows across chunks, score segments via Served AI `model-service`, consolidate highlight intervals, and persist results + SE363 telemetry idempotently.

### In-Scope
- [x] Kafka Structured Streaming source with checkpointing (`SPARK_CHECKPOINT_DIR`) and `maxOffsetsPerTrigger` backpressure.
- [x] `Iterator Pandas UDF` downloading chunk FLACs from MinIO and calling `STTProvider` with concurrency bounds + retry/backoff.
- [x] Deterministic timestamp shift (`chunk_start_sec + local_sec`) and midpoint handoff deduplication across overlapping chunks.
- [x] Stateful grouping by `job_id` (`applyInPandasWithState`) assembling ordered transcript windows (`W=64`, `stride=32`) and calling `POST /v1/predict`.
- [x] Safe-to-finalize frontier tracking, interval merging, Parquet analytics sink (`analytics/metrics/`), PostgreSQL upsert (`transcript_segments`, `highlights`, `pipeline_metrics`), and incremental `livestream.highlights.ready` (`batch_seq`, `is_final_batch`) + `livestream.pipeline.dlq` emission.
- [x] Optional benchmark flag (`DEPLOYMENT_MODE=embedded_ai` vs `served_ai`) for SE363 ablation tests.

### Out-of-Scope
- Model training or weight updates inside Spark.
- FFmpeg video clip cutting (handled downstream by `serving/cutter/`).

---

## 2. Data & Control Flow

```mermaid
sequenceDiagram
    autonumber
    participant Kafka as Kafka (audio.chunks)
    participant Spark as Spark Structured Streaming
    participant MinIO as MinIO (chunks/ & analytics/)
    participant STT as Commercial STTProvider
    participant Model as Served AI (model-service)
    participant PG as PostgreSQL

    Kafka->>Spark: Read micro-batch offsets
    Spark->>MinIO: Download chunk FLACs inside Iterator Pandas UDF
    Spark->>STT: Parallel bounded transcribe(vi)
    STT-->>Spark: Chunk-local timestamped segments
    Spark->>Spark: Global offset shift + midpoint overlap dedup
    Spark->>Spark: applyInPandasWithState (job_id window buffer)
    Spark->>Model: POST /v1/predict (sliding windows)
    Model-->>Spark: Segment highlight scores
    Spark->>Spark: Average overlapping windows + advance finalized frontier F
    Spark->>Spark: Emit intervals where F - end_sec > CLIP_MERGE_GAP_SEC & evict prefix
    Spark->>PG: Upsert segments, highlights & pipeline_metrics
    Spark->>MinIO: Write canonical transcript and chunk Parquet on the final batch
    Spark->>Kafka: Produce incremental livestream.highlights.ready (or DLQ on error)
    Spark->>MinIO: Record per-microbatch analytics Parquet from query progress
```

---

## 3. Invariants & Edge Cases

- **Out-of-Order Chunks:** Stateful group state tracks received `chunk_index` set per `job_id` and buffers segments until contiguous prefix coverage closes sliding windows before advancing `finalized_until_sec` (`F`).
- **Seam Ownership:** The ingest and Spark `CHUNK_OVERLAP_SEC` values must agree on the maximum seam width.
  Spark can index an unambiguous ordered prefix before the successor arrives, but resolves the remaining seam from the successor's declared start and overlap.
  A failed successor does not trim the preceding transcript.
  Spark quarantines a chunk that exceeds the declared or trusted overlap bound and reports a claim-check-only `stateful_decode` DLQ event with code `CHUNK_OVERLAP_EXCEEDS_CONFIG`.
- **State Retention:** `SPARK_COMPLETED_STATE_TTL_SEC` keeps a duplicate-suppression tombstone for one hour by default, and `SPARK_STALLED_STATE_TTL_SEC` expires incomplete groups after 24 hours without a new distinct chunk by default.
  Duplicate chunks do not extend these deadlines.
  After expiration, recovery requires replaying all chunks for the job; Kafka outputs remain at-least-once and persistence uses deterministic keys.
  Use a fresh checkpoint when migrating from the previous state format and replay retained source data as needed.
- **Safe-to-Finalize Frontier & State Eviction:** While streaming, publish `F` as the minimum of the last finalized segment's `end_sec` and the lower bound on future segment starts.
  That bound is the minimum of the earliest `start_sec` of any buffered, unscored, or held segment and `chunk_end_sec - CHUNK_OVERLAP_SEC` for every non-final chunk awaiting its successor, clamped to zero for the video timeline.
  A geometry-failed chunk contributes no transcript or trusted overlap bound.
  Emit a qualifying candidate mid-video only when the published `F - end_sec > CLIP_MERGE_GAP_SEC`.
  Keep trailing candidates in state and evict finalized transcript prefixes.
  Once all chunks `0..total_chunks-1` are accounted for and the tail is scored, publish `F = max(max_chunk_end_sec, last_segment_end_sec)` and flush the remaining qualifying candidates.
- **Final Sentinel & Zero-Highlight Video:** Once all `0..total_chunks-1` chunks are finalized, Spark sets `jobs.highlights_finalized = TRUE`, `jobs.expected_clips`, transitions `jobs.status = 'CUTTING'` (where `STREAMING`), and always emits `livestream.highlights.ready` with `is_final_batch = true` (with `highlights: []` on zero-highlight videos or empty tails) rather than setting `jobs.status = 'READY'` directly.
- **Poison Chunk Isolation:** Repeated STT failures after `STT_MAX_RETRIES` emit `livestream.pipeline.dlq` and mark the chunk `FAILED` without crashing the streaming query.
- **Embedded vs. Served Parity:** Both inference paths invoke the shared `HighlightPredictor` contract so accuracy remains identical during SE363 latency/RAM benchmarks.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Process multiple parallel videos with overlapping chunks and mid-video highlight emission
  Given 3 active jobs streaming 30s chunks with 5s overlap into livestream.audio.chunks
  When Spark Structured Streaming executes micro-batches
  Then overlapping transcript segments are deduplicated without duplicate words at seams
  And cross-chunk sliding windows score every segment via model-service
  And intervals clearing the CLIP_MERGE_GAP_SEC frontier are persisted and emitted to livestream.highlights.ready mid-video before is_last_chunk arrives
  And a final is_final_batch = true event is emitted once all chunks finish

Scenario: Recover gracefully from Spark restart
  Given a running streaming job killed mid-batch
  When Spark restarts using SPARK_CHECKPOINT_DIR
  Then uncommitted Kafka offsets replay and idempotent Postgres upserts leave zero duplicate rows
```
