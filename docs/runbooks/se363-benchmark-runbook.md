# SE363 System Benchmark & Evaluation Runbook

> **Layer:** Layer 5 - Runbooks
> **Purpose:** Reproducible procedure to collect SE363 performance metrics (latency, throughput, Kafka lag) and Embedded vs. Served AI comparisons

---

## 1. Benchmark Matrix

Execute standardized parallel upload workloads using 30-minute recorded `.mp4` test fixtures (with `STT_PROVIDER=mock` for deterministic pipeline saturation tests, plus a commercial STT sample run for real-world latency breakdown):

| Run ID | Parallel Videos (`N`) | Deployment Mode | Target Measurements |
| :--- | :---: | :--- | :--- |
| `B1` | `1` video (30 min) | `served_ai` (default) | Baseline latency (`p50`/`p95` per stage), clip count, peak RAM |
| `B2` | `3` videos (90 min total) | `served_ai` | Throughput (`audio-min/wall-min`), peak Kafka lag, Spark batch duration |
| `B3` | `5` videos (150 min total) | `served_ai` | Saturation throughput, backpressure stability, DLQ error rate |
| `B4` | `3` videos (90 min total) | `embedded_ai` (Pandas UDF) | Compare RAM footprint, UDF init overhead, and window latency vs. `B2` |

---

## 2. Collecting System Telemetry

1. Clear or tag a clean `benchmark_run` window before uploading the batch via the presigned upload flow (`POST /api/v1/uploads/init` -> direct `PUT` to MinIO -> `POST /api/v1/uploads/{job_id}/complete` via the benchmark upload helper).
2. Capture container resource stats during the run:
   ```bash
   docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"
   ```
3. Record Kafka consumer group lag snapshots (`kafka-consumer-groups.sh --describe --group spark-highlight-consumer`) and Spark Streaming progress logs.
4. Query PostgreSQL `pipeline_metrics` and `GET /api/v1/telemetry/summary` (or read `analytics/metrics/` Parquet files) to export `p50`, `p95`, throughput, and stage breakdown tables for the SE363 report.

---

## 3. Expected Architectural Takeaways (Served AI vs. Embedded AI)

- **Memory Isolation:** `served_ai` keeps one shared model copy in `model-service`, preventing executor RAM spikes when scaling Spark Python partitions on CPU nodes.
- **Fault Isolation:** Slow or crashing model inference fails isolated HTTP requests without killing Spark executor JVMs.
- **Per-Window Overhead:** `embedded_ai` avoids local HTTP serialization (~5-20ms per window) once warmed up, at the cost of higher per-worker memory initialization overhead.
