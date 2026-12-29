# SE363 Course Compliance & Evaluation Specification

> **Layer:** Master Specifications
> **Reference Course:** SE363 - Application Development on Big Data Platforms (2026)
> **Purpose:** Map the 4-tier / 3-pipeline Big Data architecture, `O(1)` streaming math, 10-stage telemetry, and benchmarks to SE363 grading criteria

---

## 1. Alignment with SE363 Guidance & Rubric

| SE363 Requirement | How This System Satisfies It |
| :--- | :--- |
| **Genuine Big Data streaming architecture** | Combines stateless fan-out partitioning (`session_id:seg_bucket`, `clip_id`) with stateful ordered Spark Structured Streaming (`session_id` + RocksDB State Store), MinIO Parquet Feature Store, and async decoupled VLM enrichment. |
| **Algorithmic scalability (`O(N^2)` -> `O(1)`)** | Replaces full-history `image[:end].mean(0)` and dense TF-IDF (~115 MB/call on 4-hr lives) with exact sufficient statistics (`img_sum`, `df_count`) inside Spark RocksDB state + local ~70-frame slice reads (< 200 KB), identical to `HUONG_DAN.md`. |
| **Disciplined stateful boundary (ADR-011)** | Documents explicit trade-off in [ADR-011](../decisions/011-spark-state-and-minio-feature-store-over-redis.md): keeps mutable counters inside Spark RocksDB (preventing Kafka-offset replay split-brain), immutable features in MinIO Parquet, and collector leasing in PostgreSQL `SKIP LOCKED` with minimal moving parts. |
| **Multi-stage AI depth** | Single-pass SigLIP (`1 img/5s`) + Vietnamese STT (with hallucination filter) feeds Pipeline 1 (`model2` causal 5s detector + `group_runs`), Pipeline 2 (6-feature `O(1)` expansion, IoU `0.81`), and Pipeline 3 (async VLM with SigLIP keyframe sampling). |
| **Served AI vs. Embedded AI comparison** | Production uses Served AI (`model-service`); shared predictor contracts support Embedded AI Pandas UDF benchmarks under 1, 3, and 5 concurrent Live Replay streams. |
| **Containerized Reproducibility** | Docker Compose stack fits 15 GiB RAM / 4-core CPU laptop with mock/API providers and deterministic Live Replay. |

---

## 2. Evaluation Metrics Matrix

### 2.1. AI Quality Metrics (Offline Test Split)
- **Pipeline 1 (`model2` 5s Detector):** Evaluated **by run** (`group_runs`), reporting highlight recall (runs touching ground-truth highlight) and false-alarm runs per hour, plus comparison against chat-only and content-only baselines.
- **Pipeline 2 (Expansion `HUONG_DAN.md`):** Leave-one-streamer-out IoU, intrusion seconds (wrong product), missing seconds, vs. best fixed window and time-shifted control (current experimental reference: **IoU = 0.81** on 37 products / 4 channels).
- **Pipeline 3 (Post-Clip VLM):** Product name accuracy/fuzzy match, price accuracy, and best-frame relevance vs. raw uniform frame sampling.

### 2.2. Big Data System Metrics (10 Stages in `pipeline_metrics`)

| Stage | Definition | Collection Point |
| :--- | :--- | :--- |
| `collect_segment` | Probe, overlapped FLAC, 5s frame tar, MinIO PUT, Kafka emit | `serving/collector/` |
| `stt_api` | STT + hallucination filter latency per overlapped segment | Tier 0B worker |
| `feature_encode` | Single-pass SigLIP + audio encoding + Parquet PUT | `model-service` (`/v1/encode`) |
| `model2_predict` | Pipeline 1 causal 5s inference latency | Spark + `model-service` |
| `expand_clip` | Pipeline 2 `O(1)` 6-feature expansion latency (~5-70 ms CPU) | Spark + `model-service` |
| `spark_microbatch` | Spark `addBatch` duration vs. trigger interval | Spark `StreamingQueryListener` |
| `clip_cut` | Multi-segment FFmpeg `concat` extraction time (`-c copy`) | `serving/cutter/` |
| `vlm_enrich` | Keyframe sampling + VLM API/model latency + `tarfile` JPG PUT | `serving/vlm_worker/` |
| `end_to_end_cut` | Elapsed time from `seed_frame` availability to playable `clip.mp4` | `serving/cutter/` |
| `end_to_end_vlm` | Elapsed time from `seed_frame` availability to VLM-enriched card | `serving/vlm_worker/` |

---

## 3. Embedded AI vs. Served AI & `O(1)` Memory Benchmarks

1. **Runs `B1`/`B2`/`B3` (`served_ai`, `1`/`3`/`5` concurrent 30-min Live Replays):** Measure throughput (`live-min/wall-min`), Kafka lag, RAM (`docker stats`), and 10-stage `p50`/`p95`.
2. **Run `B4` (`embedded_ai`, `3` concurrent 30-min Live Replays):** Compare peak executor RAM, startup overhead, and fault isolation vs. `B2`.
3. **Long-Session `O(1)` Check:** Verify `/v1/expand` latency and Spark RocksDB state size stay flat between minute 15 and minute 180 of a replay stream.
