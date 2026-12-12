# Vision: Parallel Livestream Highlight Extraction (`serving/`)

This repository separates offline dataset collection (`crawler/`), annotation (`labeling/`), and model training (`training/`) from the runtime platform (`serving/`).
This root vision governs the `serving/` runtime platform and its boundary contracts with those external tracks, targeting the SE363 Big Data course showcase first and VPS scale-out second.
Operational rules live in [`AGENTS.md`](AGENTS.md), and the architecture baseline lives in [`docs/foundations/architecture.md`](docs/foundations/architecture.md).

## 1. Users and Core Outcomes

The runtime platform serves two complementary audiences:

- **Vietnamese E-Commerce Livestream Operators:** Upload multiple recorded livestream videos in parallel and receive standalone, unedited highlight clips incrementally as processing progresses, without manual scrubbing or editing.
- **SE363 Evaluators and Big Data Engineers:** Inspect a genuine containerized Kafka + Spark Structured Streaming + Served AI pipeline with live system telemetry and reproducible Embedded AI vs. Served AI benchmarks.

## 2. Scope and Explicit Non-Goals

`serving/` owns parallel recorded video upload, claim-check object storage, chunked audio streaming over Kafka, stateful cross-chunk windowing in Spark Structured Streaming, pluggable commercial Vietnamese STT, decoupled highlight inference via [`docs/contracts/model-inference-contract.md`](docs/contracts/model-inference-contract.md), zero-edit clip cutting, and an open dashboard with live telemetry.
`crawler/`, `labeling/`, and `training/` stay strictly outside the runtime `serving/` boundary, and `serving/` never imports their internals or owns highlight label definitions.

To prevent scope creep, the ADRs in [`docs/decisions/README.md`](docs/decisions/README.md) supersede earlier draft notes in [`README.md`](README.md), [`serving/README.md`](serving/README.md), and [`docs/DECISIONS.md`](docs/DECISIONS.md):

- **No User Authentication or RBAC:** The dashboard stays an open single-workspace application without login walls or multi-tenant isolation.
- **No Modal or External Cloud Runtime Lock-In:** The runtime stack runs self-contained via Docker Compose on a local laptop and scales out via environment-driven Compose overrides.
- **No Live RTMP Ingest:** The serving pipeline processes recorded video uploads only.
- **No Online Training or Airflow Orchestration:** Model training and retraining remain offline in `training/`.
- **No Post-Production Video or Audio Editing:** Outputs remain pure highlight cuts with zero subtitles, overlays, reframing, speed changes, or audio filters.

## 3. Ranked Priority Trade-offs

When two valid goals conflict, decisions follow this order:

1. **Streaming and Boundary Integrity:** Never bypass Kafka claim-check streaming, Spark Structured Streaming micro-batches, decoupled Served AI contracts, or zero-edit clip cutting to take a shortcut.
2. **15 GiB Laptop Reproducibility and Fault Tolerance:** Every default configuration must boot and run end-to-end on a 4-core CPU, 15 GiB RAM laptop without a local GPU, preferring deterministic mock fallbacks, retries, and dead-letter isolation over peak burst concurrency.
3. **Incremental Operator Delivery:** Finalize and cut safe mid-video highlights incrementally so operators can preview and download early clips before a long video finishes.
4. **Simplicity and YAGNI:** Prefer fewer moving parts, explicit contracts, and environment-driven scaling over speculative abstractions or unrequested features.

## 4. Operating Principles and Acceptance Policy

- **Claim-Check Media Everywhere:** Kafka carries lightweight metadata and object references only; media blobs and analytics files stay in object storage.
- **Contract-First and Mock-Safe Evolution:** Cross-service changes start in [`docs/contracts/README.md`](docs/contracts/README.md) before code, and external STT or model dependencies keep deterministic mock modes for offline CI and laptop runs.
- **Guardrail-Enforced `serving/` Invariants:** Core `serving/` boundaries (claim-check Kafka payloads, zero-edit cutting, decoupled imports, and scanned runtime/CI secrets) are verified automatically via `scripts/check_guardrails.py`.

A change aligns when it strengthens genuine Kafka + Spark streaming, improves 15 GiB laptop stability or fault recovery, preserves `serving/` decoupling via explicit contracts, speeds up safe incremental clip delivery, or enables clean env-driven VPS scale-out and SE363 benchmarking.
A change should be resisted when it introduces login/RBAC walls, Modal/Airflow/live-RTMP dependencies, FFmpeg edit filters, raw media bytes in Kafka, direct imports from `training/`/`crawler/`/`labeling/`, Embedded AI as the always-on default, or uncontracted cross-service coupling.
