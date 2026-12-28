# SE363 System Benchmark & Evaluation Runbook

> **Layer:** Layer 5 - Runbooks
> **Purpose:** Reproducible procedure to collect 10-stage SE363 performance metrics, verify `O(1)` expansion scaling, and compare Embedded vs. Served AI using Live Replay

---

## 1. Benchmark Matrix

Execute standardized concurrent **Live Replay** workloads using 30-minute recorded `.mp4` + `events.jsonl` fixtures (`STT_PROVIDER=mock`, `ENCODER_MODE=mock`, `VLM_PROVIDER=mock`, `speed=max` or `4.0` for pipeline saturation tests, plus one real commercial STT + SigLIP `IMAGES_PER_FRAME=1` + API VLM sample run):

| Run ID | Concurrent Replays (`N`) | Deployment Mode | Target Measurements |
| :--- | :---: | :--- | :--- |
| `B1` | `1` session (30 min) | `served_ai` (default) | Baseline 10-stage `p50`/`p95`, seed/clip counts, peak RAM |
| `B2` | `3` sessions (90 min total) | `served_ai` | Throughput (`live_min_per_wall_min`), peak Kafka lag, Spark batch duration |
| `B3` | `5` sessions (150 min total) | `served_ai` | Saturation throughput, backpressure stability, DLQ rate |
| `B4` | `3` sessions (90 min total) | `embedded_ai` (Pandas UDF) | Peak RAM, UDF init overhead, latency vs. `B2` |
| `B5` | `1` session (180 min replay) | `served_ai` | **`O(1)` Check:** Compare `/v1/expand` latency & Spark RocksDB state size at min 15 vs. min 180 |

---

## 2. Collecting System Telemetry

1. Launch replay workloads via `POST /api/v1/sessions/replay` with identical `speed`.
2. Capture container resource stats during each run:
   ```bash
   docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"
   ```
3. Record Kafka consumer lag across stateless (`media.segments`, `clips.cut`) and stateful (`frames.ready`) consumer groups.
4. Export 10-stage `p50`/`p95` and throughput tables from `GET /api/v1/telemetry/summary` or `analytics/metrics/` Parquet files.

---

## 3. Expected Architectural Takeaways

- **Constant `O(1)` Expansion:** `/v1/expand` latency (~5-20 ms) and Spark hot state (~0.5-1.5 MB/session) remain flat between minute 15 and minute 180.
- **Zero VLM Backpressure:** Even when injecting artificial 5-second VLM delay, `end_to_end_cut` and Spark batch duration remain unaffected.
- **Served AI vs. Embedded AI:** `served_ai` isolates SigLIP and model memory into a single shared process (CPU or GPU) without multiplying weights across Spark executor workers.
- **Checkpoint-Consistent State (ADR-011):** Spark RocksDB checkpointed state matches Kafka offsets atomically on replay without split-brain double-counting.
