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
- [x] Interval merging, Parquet analytics sink (`analytics/metrics/`), PostgreSQL upsert (`transcript_segments`, `highlights`, `pipeline_metrics`), and `livestream.highlights.ready` + `livestream.pipeline.dlq` emission.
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
    Spark->>Spark: Average overlapping windows + merge intervals
    Spark->>MinIO: Write transcript.jsonl & analytics Parquet
    Spark->>PG: Upsert segments, highlights & pipeline_metrics
    Spark->>Kafka: Produce livestream.highlights.ready (or DLQ on permanent error)
```

---

## 3. Invariants & Edge Cases

- **Out-of-Order Chunks:** Stateful group state tracks received `chunk_index` set per `job_id` and waits until contiguous prefix coverage or watermark/completion threshold before flushing overlapping windows cleanly.
- **Zero-Highlight Video:** If no segment passes `MODEL_CONFIDENCE_THRESHOLD`, mark `jobs.status = 'READY'` with `0` highlights instead of hanging or failing.
- **Poison Chunk Isolation:** Repeated STT failures after `STT_MAX_RETRIES` emit `livestream.pipeline.dlq` and mark the chunk `FAILED` without crashing the streaming query.
- **Embedded vs. Served Parity:** Both inference paths invoke the shared `HighlightPredictor` contract so accuracy remains identical during SE363 latency/RAM benchmarks.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Process multiple parallel videos with overlapping chunks
  Given 3 active jobs streaming 30s chunks with 5s overlap into livestream.audio.chunks
  When Spark Structured Streaming executes micro-batches
  Then overlapping transcript segments are deduplicated without duplicate words at seams
  And cross-chunk sliding windows score every segment via model-service
  And consolidated highlight intervals are persisted to PostgreSQL and published to livestream.highlights.ready

Scenario: Recover gracefully from Spark restart
  Given a running streaming job killed mid-batch
  When Spark restarts using SPARK_CHECKPOINT_DIR
  Then uncommitted Kafka offsets replay and idempotent Postgres upserts leave zero duplicate rows
```
