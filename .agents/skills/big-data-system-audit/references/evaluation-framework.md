# Big Data Streaming Evaluation Framework (5Vs + 8 Pillars)

Reference rubric for `big-data-system-audit`.
Load this file during Step 3 to ensure consistent quantitative checks and root-cause-first recommendations.

---

## 1. 5Vs Mapping for Streaming / Multimodal Pipelines

| Dimension | Questions to Answer Using Exact Doc Numbers |
| :--- | :--- |
| **Volume** | How many bytes AND how many **discrete files** per stream per hour? Multiply by target stream count (e.g., 200 and 1,000 streams). Check Parquet footer overhead vs. payload size. |
| **Velocity** | What is the steady cadence (segments/s, frames/s, clips/s) and peak burst factor (mega-sales, golden hours)? Does `processing_time < trigger_interval` hold? |
| **Variety** | Which formats cross service boundaries (binary media, dense float vectors, noisy STT text, semi-structured Webcast JSON)? Are clocks and schemas aligned? |
| **Veracity** | What corrupts data in the wild (clock drift, STT hallucinations, dropped WebSockets/modalities, low-res frames, LLM/VLM hallucinations)? How is quality measured? |
| **Value** | What deliverable reaches the user, with what latency SLA, and what compute/API cost per unit of output? |

---

## 2. Eight Streaming Engineering Pillars

Score each pipeline from `1` to `5` across both target scales (`5`: production-ready, `4`: solid, `3`: conditional/needs fixes before scale, `2`: weak/clear failure mode, `1`: broken):

| # | Pillar | Key Checks |
| :-: | :--- | :--- |
| 1 | **Horizontal Scalability & Partitioning** | Are stateless fan-out keys separated from stateful ordering keys? Are there hidden `session_id` choke points in downstream workers (cutter, API)? |
| 2 | **State Management & Memory Bounds** | Are streaming stats `O(1)` or `O(N)`? Is eviction mathematically bounded? What happens to serialized state sent over HTTP/RPC? |
| 3 | **Fault Tolerance, Replay & Semantics** | Are mutable counters atomic with broker offsets? Are outputs idempotent (e.g., UUIDv5)? Can a failed item trap a session/job in a non-terminal state? |
| 4 | **Backpressure, Latency SLA & Isolation** | Are slow/expensive branches (VLM, software video re-encode) isolated from fast core delivery? Are external API rate limits enforced without retry storms? |
| 5 | **Data Skew & Hot-Key Handling** | Does one long or hyper-active stream starve sibling streams sharing a partition? |
| 6 | **Storage Layout, I/O & Cost Efficiency** | How many S3/MinIO `GET`/`PUT` calls per unit of work? Are files batched/compacted? Is the same artifact read and written redundantly across hops? |
| 7 | **Data Quality, Veracity & AI-Data Parity** | Do online streaming windows match offline training/eval definitions exactly? Is pre-window context preserved? Does media compression hurt downstream accuracy? |
| 8 | **Observability, Contracts & Reproducibility** | Do producer and consumer schemas match field-for-field? Are per-stage `p50`/`p95` metrics, lag, and DLQ counts instrumented? Can the stack scale down locally? |

---

## 3. High-Yield Failure Mode Checklist (Quick Math)

Run every check below against the actual contracts (never assume fields exist):

1. **Topic-Hop Field Drop (`P0`):** Build a table of fields produced at Topic A vs. consumed from Topic B after a key change. Flag any field required downstream that is missing from Topic B.
2. **Join-Barrier Head-of-Line Deadlock (`P0`):** If Stage S waits for contiguous `[branch_A, branch_B]` per index before advancing a cursor, trace what happens when `branch_A` goes to DLQ. Require either a bounded deadline timer or an explicit degraded tombstone.
3. **Small-File Read/Write Amplification (`P0`/`P1`):**
   - `files_per_hour = (3600 / write_interval_sec) * files_per_interval * stream_count`
   - `gets_per_lookup = ceil(window_frames / frames_per_file) * num_file_types`
   - Flag when `gets_per_lookup > 10` or `files_per_hour > 100,000`.
4. **Unbounded RPC/HTTP Payload (`P0`):** Estimate worst-case JSON size for a 4-hour broadcast (e.g., full vocab DF dictionaries, history arrays). Require pruning to active local keys or binary framing.
5. **Online/Offline Boundary Drift (`P1`):** Check whether high-speed micro-batches advance running statistics past the exact window index `end` expected by the offline algorithm.
6. **Pre-Window Context Loss (`P0`):** For event-driven enrichment over `[start_sec, end_sec)`, check whether domain anchor events (e.g., pinned product, topic header) occur **before** `start_sec`.
7. **Slow-Path Contagion (`P1`):** Identify rare heavy fallbacks (e.g., software `libx264` re-encode when GOP exceeds snap threshold) sharing the same worker pool as fast paths (`-c copy`).
8. **Terminal State Deadlock (`P1`):** Trace `expected_count` vs. actual DB count when items are dropped by business rules (e.g., `DROPPED_SHORT`) or permanently fail into DLQ.
9. **External API Burst Math (`P1`):** Compute peak clips/minute * RPM limit during golden hours. Check backoff, `Retry-After`, consumer pause/resume, or gateway governance.
10. **Dual-Write & DB Write Rate (`P1`):** Calculate `rows_per_sec = frames_per_sec * streams` for high-frequency tables written synchronously inside Spark micro-batches.

---

## 4. Root-Cause-First Decision Gate (Before Recommending New Infrastructure)

Ask these 3 questions in order before proposing any new component (Redis, ClickHouse, extra queue, etc.):

1. **Is it a layout or contract bug?** Fix compaction/batching, payload pruning, or propagated metadata first. Caching on top of 720,000 tiny files/hr masks the bug instead of solving it.
2. **Does the existing stack already solve it natively?**
   - Mutable streaming counters -> Spark RocksDB checkpointed state.
   - Hot read slice reuse -> In-process bounded LRU cache or forwarding already-buffered slices.
   - Small per-session anchor state -> Producer memory + PostgreSQL `JSONB` + Kafka metadata.
   - Multi-replica SSE broadcast -> Unique Kafka `group.id` per API replica + PostgreSQL `LISTEN/NOTIFY`.
   - External API backpressure (moderate scale) -> Per-replica token bucket + `Retry-After` + Kafka `consumer.pause()`.
3. **If existing options fail quantitatively:** Only then recommend a new component (e.g., API Gateway at 1,000+ autoscaled pods, or table compaction format like Iceberg/Delta), citing the exact threshold where it becomes necessary.
