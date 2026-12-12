# Big Data Streaming Pipeline Mechanics

> **Layer:** Layer 1 - Foundations
> **Audience:** Pipeline engineers implementing `serving/ingest/`, `serving/spark/`, and `serving/cutter/`

---

## 1. Why Streaming Chunk Architecture Fits Recorded Multi-Video Parallelism

Even though all input files are recorded livestream videos rather than live RTMP feeds, processing multiple 1-to-4-hour videos concurrently presents real **Volume**, **Velocity** (burst multi-file uploads), and **Concurrency** challenges.
A naive sequential worker per video leaves CPU/API capacity idle on single-file bottlenecks and fails to scale across nodes.

By splitting every uploaded video into overlapping 30-to-60-second audio chunks and streaming those chunk events through Kafka into Spark Structured Streaming:
1. **Parallel Chunk Distribution:** Ten concurrent 2-hour videos expand into 2,400 independent 30-second chunks distributed across Kafka partitions rather than blocking behind 10 coarse file locks.
2. **Backpressure & Fault Isolation:** Spark checkpoints Kafka offsets per micro-batch, isolates slow external STT calls with bounded concurrency, and routes poison chunks to a Dead-Letter Queue (`livestream.pipeline.dlq`).
3. **Stateful Temporal Reasoning:** Spark Structured Streaming maintains cross-chunk context windows so highlight classification never loses sentence context at 30-second boundaries.
4. **Authentic SE363 Architecture:** Kafka and Spark Structured Streaming perform real distributed scheduling, windowing, deduplication, and sink aggregation rather than acting as thin wrappers around an offline script.

---

## 2. Claim-Check Messaging Pattern

Kafka messages are restricted to lightweight JSON metadata (under 4 KB per message).
Raw `.mp4` videos and `.flac`/`.wav` audio chunks reside exclusively in MinIO (`highlight-lake` bucket).

```text
Browser --(presigned PUT video.mp4)--> MinIO
Upload API --(HEAD verify + claim-check URI)--> Kafka (video.uploaded)
Ingest Worker ──(read video, put chunk_i.flac)──> MinIO ──(chunk URI + offsets)──> Kafka (audio.chunks)
Spark Streaming ──(read chunk_i.flac)──> STT + Model Service ──> Postgres + MinIO + Kafka (highlights.ready)
Cutter Worker ──(read video.mp4, put clip_k.mp4)──> MinIO ──> Postgres + Kafka (clips.ready)
```

---

## 3. Spark Structured Streaming Execution Flow

### Stage A: Kafka Source & Micro-Batch Ingestion
- **Source:** Subscribe to `livestream.audio.chunks` (`startingOffsets = latest` in steady state, checkpointed to `SPARK_CHECKPOINT_DIR`).
- **Keying:** Partition key is `job_id` or `(job_id, chunk_index % partition_bucket)` depending on ordering vs. throughput mode.
- **Trigger:** Configurable micro-batch trigger (`processingTime = "5 seconds"` default) with `maxOffsetsPerTrigger` throttling so external STT rate limits and laptop CPU are never overwhelmed.

### Stage B: Batched Served AI Invocation (`mapPartitions` / `Iterator Pandas UDF`)
1. Within each Spark partition, an `Iterator Pandas UDF` downloads the batch of audio chunks from MinIO using pooled HTTP/S3 connections.
2. Each chunk is sent asynchronously (bounded semaphore) to the configured `STTProvider` (in-process `STTProvider.transcribe()` adapter calling commercial vendor HTTP APIs or local `MockSTTProvider`).
3. Returned word/segment timestamps are shifted from chunk-local seconds (`[0, chunk_duration]`) to global video seconds (`chunk_start_sec + local_sec`).
4. Overlap deduplication trims duplicate words/segments falling in the leading overlap tail of `chunk_index > 0` using deterministic midpoint/time-boundary rules defined in [`docs/specs/video-chunking-and-cutting.md`](../specs/video-chunking-and-cutting.md).

### Stage C: Stateful Cross-Chunk Context Windowing & Safe-to-Finalize Frontier
- Highlight narratives in Vietnamese sales livestreams commonly span 20 to 90 seconds across adjacent 30-second audio chunks.
- Spark groups deduplicated transcript segments by `job_id` using `applyInPandasWithState` (or `mapGroupsWithState`) ordered by `global_start_sec` with an event-time watermark.
- Whenever contiguous coverage advances enough to close sliding context windows (`W = 64` segments, `stride = 32` segments) - or when all chunks `0..total_chunks-1` including `is_last_chunk = true` arrive - Spark sends batched windows to `model-service` (`POST /v1/predict`) and averages overlapping window probabilities `p_mean(s)`.
- Let `F` (`finalized_until_sec`) denote the end timestamp of the last segment whose covering windows have all been scored (or `duration_sec` once all chunks complete).
- Merged highlight intervals `[start_sec, end_sec]` (`duration >= CLIP_MIN_DURATION_SEC`) are emitted immediately mid-video once `F - end_sec > CLIP_MERGE_GAP_SEC`, guaranteeing no future chunk can merge into them.
- Trailing open intervals within `CLIP_MERGE_GAP_SEC` of `F` remain in Spark state until `F` advances or the final chunk completes; finalized segments strictly prior to the active window overlap tail and trailing open interval are evicted from state to bound memory.

### Stage D: Multi-Sink Output (`foreachBatch`)
Using idempotent writes inside `foreachBatch`:
1. **MinIO Transcript & Analytics Sink:** Persist chunk transcripts (`transcripts/{job_id}.jsonl` / Parquet) and streaming performance metrics (`analytics/metrics/date=YYYY-MM-DD/*.parquet`).
2. **PostgreSQL Sink:** Upsert `transcript_segments`, `highlights` (keyed by deterministic UUIDv5 `id` from `(job_id, start_ms, end_ms)`), and `pipeline_metrics` rows to guarantee exactly-once state under Spark retries; when committing `is_final_batch = true`, update `jobs.highlights_finalized = TRUE`, `jobs.expected_clips`, and transition `jobs.status = 'CUTTING'`.
3. **Kafka Event Sink:** Emit incremental `livestream.highlights.ready` batches (with monotonic `batch_seq` and `is_final_batch`, including an empty-highlights final sentinel on zero-highlight videos or empty tails) so FFmpeg cutter workers immediately cut mid-video clips while `jobs.status` remains `'STREAMING'`.

---

## 4. Handling Out-of-Order Chunks & Partial Failures

- **Out-of-Order Chunk Arrival:** Because `livestream.audio.chunks` can span multiple partitions when maximizing throughput across concurrent videos, chunks for the same `job_id` may finish STT out of sequence.
- **Deterministic State Assembly:** Stateful grouping buffers transcribed segments keyed by `chunk_index` until contiguous coverage up to the active window frontier (or job completion timeout) is reached.
- **Chunk Retry & DLQ:** Transient STT timeouts (`429` / `503`) retry with exponential backoff + jitter inside the UDF; chunks exceeding `STT_MAX_RETRIES` emit an error event to `livestream.pipeline.dlq` and mark the chunk `FAILED` in PostgreSQL without crashing the entire Spark Streaming query.

---

## 5. Scalability Analysis (SE363 Defense Reference)

| Bottleneck Under Scale-Up | Mitigation in This Architecture |
| :--- | :--- |
| **High upload concurrency (100+ parallel videos)** | MinIO distributed object store + horizontally scaled Ingest Splitter consumer group |
| **STT API latency / throughput wall** | Partitioned `livestream.audio.chunks` + Spark `maxOffsetsPerTrigger` + parallel `mapPartitions` HTTP pools |
| **Self-trained model inference contention** | Stateless `model-service` replicas behind load balancer (CPU or GPU nodes) decoupled from Spark executor JVM/RAM |
| **Clip cutting CPU saturation** | Stream-copy (`-c copy`) performs I/O-bound remuxing (~0.2s/clip) across horizontally scaled Cutter workers |
