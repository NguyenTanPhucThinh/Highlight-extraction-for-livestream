# SE363 Course Compliance & Evaluation Specification

> **Layer:** Master Specifications
> **Reference Course:** SE363 - Application Development on Big Data Platforms (2026)
> **Purpose:** Map every system design decision, metric, and benchmark directly to SE363 grading criteria

---

## 1. Alignment with SE363 Guidance & Rubric

| SE363 Requirement | How This System Satisfies It |
| :--- | :--- |
| **Genuine streaming/near-real-time pipeline (not offline bolted with Kafka/Spark)** | Recorded multi-video uploads are exploded into fine-grained overlapping audio chunks (`livestream.audio.chunks`) partitioned across Kafka; Spark Structured Streaming performs real micro-batch scheduling, event-time watermarks, cross-chunk stateful window assembly, and multi-sink persistence. |
| **Topic #9 Fit (`Important Segment Detection in Long Livestreams`)** | Targets long Vietnamese e-commerce livestreams (30 min - 4 hours) to detect highlight segments and export cut short clips. |
| **AI Workload Depth (beyond trivial single classification)** | Combines external Vietnamese commercial STT with temporal context modeling over sliding transcript windows (`W=64`, `stride=32`), probability aggregation across overlapping windows, and interval consolidation/ranking rather than isolated single-sentence binary classification. |
| **AI Deployment Patterns (`Embedded AI` vs `Served AI` vs `Decoupled`)** | Primary deployment uses **Served AI** (`Spark -> HTTP /v1/predict -> model-service`) for RAM isolation on a 15 GiB laptop and independent scaling; the shared predictor contract also supports an **Embedded AI** Spark Pandas UDF comparison mode for SE363 ablation experiments. |
| **Containerized Reproducibility** | Entire runtime runs via Docker Compose (Kafka KRaft, Spark Master/Worker, MinIO, PostgreSQL, FastAPI, React/Vite UI, Model Service, FFmpeg workers). |
| **Both AI Quality and Big Data System Evaluation** | Evaluates segment localization (`R@k`, `mIoU`, `F1@IoU=0.5`) alongside system metrics (end-to-end latency, chunk throughput, Kafka lag, stage breakdown, and scale-up behavior). |

---

## 2. Evaluation Metrics Matrix

### 2.1. AI Model Quality Metrics (Evaluated Against Offline Test Split)
- **Temporal Localization:** `Recall@k` (`k = 1, 3, 5`) at `IoU = 0.3 / 0.5 / 0.7`, `mIoU`, and segment-level `F1@IoU=0.5`.
- **Pipeline Ablation:** Compare end-to-end highlight quality using commercial STT transcripts versus ground-truth manual transcripts to quantify STT WER impact.
- **Baselines:** Keyword/rule-based baseline vs. single-segment classifier (no context window) vs. sequence context model.

### 2.2. Big Data System Performance Metrics (Captured Live in `pipeline_metrics`)
Every job and chunk emits structured timing measurements to PostgreSQL and MinIO Parquet (`analytics/`):

| Metric | Definition | Collection Point |
| :--- | :--- | :--- |
| **Chunk Ingest Latency (`ms`)** | Time from upload completion to all chunks published on `livestream.audio.chunks` | `serving/ingest/` |
| **Kafka Consumer Lag (`offsets`)** | Unprocessed chunk offsets waiting in `livestream.audio.chunks` per partition | Telemetry collector / Kafka Admin API |
| **Spark Micro-Batch Duration (`ms`)** | Batch execution time (`addBatch` duration) vs. trigger interval (`5s`) | Spark Streaming `StreamingQueryListener` |
| **STT Service Latency (`ms/chunk`)** | Round-trip commercial STT API call time per 30s audio chunk | `serving/spark/` UDF instrumentation |
| **Model Inference Latency (`ms/window`)** | Round-trip `POST /v1/predict` latency per sliding window batch | `serving/spark/` + `serving/model_service/` |
| **Clip Cutting Latency (`ms/clip`)** | FFmpeg extraction time (`stream_copy` vs `reencode_fallback`) | `serving/cutter/` |
| **End-to-End Throughput (`audio-min / wall-min`)** | Total livestream minutes processed per wall-clock minute under `N = 1, 3, 5` parallel video uploads | Aggregated in PostgreSQL `pipeline_metrics` |

---

## 3. Embedded AI vs. Served AI Benchmark Plan (SE363 Experiment)

To provide empirical architectural evidence during the SE363 defense:
1. **Scenario A (Served AI - Production Default):** Spark Structured Streaming dispatches batched sliding-window embeddings/texts over HTTP to `model-service` (single shared model instance in memory).
2. **Scenario B (Embedded AI - Benchmark Mode):** Spark loads the predictor inside `Iterator Pandas UDF` (`mapInPandas`) within Spark executor memory (`N` workers/partitions).
3. **Compare under `1`, `3`, and `5` parallel 30-minute videos:**
   - Peak container RAM consumption (`docker stats`)
   - Spark task initialization overhead vs. steady-state inference latency (`p50`, `p95`)
   - Throughput (`windows/sec`) and failure isolation behavior when model inference slows or faults.

---

## 4. Scalability Narrative (Laptop Demo to Production Scale)

- **Demo Scale:** 1-5 concurrent recorded videos (30-60 min each) on a 4-core, 15 GiB RAM laptop using `Kafka KRaft (6 partitions)` + `1 Spark Worker` + `1 Model Service`.
- **Production Scale (1,000+ concurrent streams / multi-TB archive):**
  - Increase Kafka broker count and `livestream.audio.chunks` partitions (e.g., 64+ partitions) keyed by `job_id` or `chunk_bucket`.
  - Scale stateless `Ingest Splitter` and `FFmpeg Cutter` deployments horizontally across Kubernetes/Docker Swarm consumer groups.
  - Scale Spark executors horizontally; offload `model-service` to GPU autoscaling replicas (e.g., Triton/vLLM/FastAPI GPU pool) without modifying Spark SQL/Streaming logic.
  - Partition MinIO/S3 prefixes and Parquet `analytics/` by date while horizontally scaling PostgreSQL read replicas or offloading historical segments to warehouse tables.
