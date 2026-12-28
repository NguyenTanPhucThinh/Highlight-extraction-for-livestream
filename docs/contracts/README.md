# Layer 2 - Data & Interface Contracts (SSoT)

All inter-service schemas, topics, storage layouts, database tables, and HTTP payloads live here as the Single Source of Truth for the v2.0 4-tier / 3-pipeline Big Data architecture (ADR-009, ADR-010, ADR-011).
When any interface changes, update the matching contract file before editing implementation code.

- [`kafka-events-contract.md`](kafka-events-contract.md): 7 Kafka topics (`schema_version: "2.0"`), stateless vs. stateful partition keys, anonymous 5s chat counters, and DLQ schema.
- [`storage-layout-contract.md`](storage-layout-contract.md): MinIO bucket prefixes for `sessions/`, immutable `features/<session_id>/` (SigLIP Parquet + STT JSONL), `clips/`, `analytics/`, and `models/active/{encoder,model2,expansion}/`.
- [`database-schema-contract.md`](database-schema-contract.md): PostgreSQL DDL for 8 tables (`channels` with lease columns, `sessions`, `media_segments`, `timeline_frames_5s`, `highlight_seeds`, `highlights`, `clips` with VLM status/product/price, `pipeline_metrics` with 10 stages).
- [`stt-provider-contract.md`](stt-provider-contract.md): Pluggable `STTProvider`, shared STT Hallucination Filter, and pluggable async `VLMProvider` contract.
- [`model-inference-contract.md`](model-inference-contract.md): `/health`, `/v1/encode`, `/v1/model2/predict`, and `/v1/expand` (`O(1)` 6-feature expansion with `expansion_head.json`).
- [`api-contract.md`](api-contract.md): FastAPI REST + 2-phase SSE routes (`session.clip_cut` -> `session.clip_enriched`), channels, replay, clips, product images, and 10-stage telemetry.
