# Vision: Auto-Monitored Live Big Data Highlight Extraction (`serving/`)

This repository separates offline dataset collection (`crawler/`), annotation (`labeling/`), and model training (`training/`) from the runtime platform (`serving/`).
This root vision governs the `serving/` runtime platform and its boundary contracts with those external tracks, targeting the SE363 Big Data course showcase first and VPS scale-out second.
Operational rules live in [`AGENTS.md`](AGENTS.md), and the architecture baseline lives in [`docs/foundations/architecture.md`](docs/foundations/architecture.md).

## 1. Users and Core Outcomes

The runtime platform serves two complementary audiences:

- **Vietnamese E-Commerce Livestream Operators:** Maintain a watchlist of TikTok channels that are automatically monitored and recorded whenever they go live, and receive standalone, unedited highlight clips (20-300 seconds, same-product boundaries) that become playable as soon as cutting finishes and are enriched asynchronously by a VLM with product name, price, promo text, and best representative frame.
- **SE363 Evaluators and Big Data Engineers:** Inspect a genuine containerized Kafka + Spark Structured Streaming (RocksDB State Store) + MinIO Feature Store + Served AI + Async VLM pipeline with reproducible Live Replay streams, live 10-stage telemetry, and Embedded AI vs. Served AI benchmarks.

## 2. Scope and Explicit Non-Goals

`serving/` owns automated TikTok channel monitoring and Live Replay (`serving/collector/`), rolling 10-second claim-check storage, single-pass stateless multimodal feature extraction (`STTProvider` with hallucination filter + SigLIP `1 img/5s` via `/v1/encode`), Pipeline 1 (`model2` 5s causal detector + `group_runs` last-frame seed), Pipeline 2 (`O(1)` 6-feature expansion via `/v1/expand` + `finish()` + zero-edit `concat` cutting), Pipeline 3 (async post-clip VLM product enrichment via `serving/vlm_worker/`), and an open single-workspace dashboard with 10-stage telemetry.
`crawler/`, `labeling/`, and `training/` stay strictly outside the runtime `serving/` boundary, and `serving/` never imports their internals or owns highlight label definitions.

Current ADRs ([ADR-009](docs/decisions/009-auto-monitored-tiktok-live-and-replay-ingestion.md), [ADR-010](docs/decisions/010-multi-scale-nucleus-expansion-and-product-extraction.md), [ADR-011](docs/decisions/011-spark-state-and-minio-feature-store-over-redis.md)) supersede earlier upload-based designs (ADR-002, ADR-004, ADR-007, ADR-008):

- **No Manual File-Upload Control Plane:** Video input enters through automated TikTok Live monitoring or Live Replay only.
- **Checkpoint-Consistent Mutable State (ADR-011):** Mutable streaming counters (`img_sum`, `df_count`, `open_run`) stay inside Spark checkpointed RocksDB state to prevent split-brain double-counting on Kafka replay; channel leasing uses PostgreSQL `SKIP LOCKED`.
- **No User Authentication or RBAC:** The dashboard stays an open single-workspace application without login walls or multi-tenant isolation.
- **No Modal or External Cloud Runtime Lock-In:** The runtime stack runs self-contained via Docker Compose on a local laptop and scales out via environment-driven Compose overrides.
- **No Online Training or Airflow Orchestration:** Model training and retraining remain offline in `training/`.
- **No Post-Production Video or Audio Editing:** Outputs remain pure highlight cuts with zero subtitles, overlays, reframing, speed changes, or audio filters; product images are extracted directly from the bundled `_frames.tar` archive.

## 3. Ranked Priority Trade-offs

When two valid goals conflict, decisions follow this order:

1. **Streaming, Boundary & State Correctness:** Never bypass Kafka claim-check streaming, stateless-vs-stateful partitioning, Spark checkpointed RocksDB state, decoupled Served AI contracts, or zero-edit clip cutting.
2. **15 GiB Laptop Reproducibility and Fault Tolerance:** Every default configuration must boot and run end-to-end on a 4-core CPU, 15 GiB RAM laptop without a local GPU, using deterministic mock/fallback modes, `IMAGES_PER_FRAME=1`, Live Replay, retries, and dead-letter isolation.
3. **Zero Backpressure on Core Clip Delivery:** Playable raw clips emit immediately on `livestream.clips.cut`; slow or failing VLM calls (`livestream.clips.ready`) never block Spark or Cutter.
4. **Simplicity and YAGNI:** Prefer single-pass MinIO Feature Store, `O(1)` running statistics, and PostgreSQL leasing over redundant primary state stores or speculative abstractions.

## 4. Operating Principles and Acceptance Policy

- **Claim-Check Media Everywhere:** Kafka carries lightweight metadata and anonymous counts only; `.ts` segments, `.flac` audio, `_frames.tar` bundles, SigLIP Parquet vectors, and cut clips stay in MinIO.
- **Contract-First and Mock-Safe Evolution:** Cross-service changes start in [`docs/contracts/README.md`](docs/contracts/README.md) before code, and external STT, encoder, `model2`, expansion, VLM, and TikTok Live dependencies keep deterministic offline modes.
- **Guardrail-Enforced `serving/` Invariants:** Core `serving/` boundaries are verified automatically via `scripts/check_guardrails.py`.
