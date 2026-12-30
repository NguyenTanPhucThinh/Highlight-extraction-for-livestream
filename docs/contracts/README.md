# Layer 2 - Data & Interface Contracts (SSoT)

All inter-service schemas, topics, storage layouts, database tables, and HTTP payloads live here as the Single Source of Truth for the v2.0 4-tier / 3-pipeline Big Data architecture (ADR-009, ADR-010, ADR-011, ADR-012).
When any interface changes, update the matching contract file before editing implementation code.

- [`kafka-events-contract.md`](kafka-events-contract.md): 7 Kafka topics (`schema_version: "2.0"`), stateless vs. stateful partition keys, anonymous 5s chat counters, and DLQ schema.
- [`storage-layout-contract.md`](storage-layout-contract.md): MinIO bucket prefixes for `sessions/`, immutable `features/<session_id>/` (SigLIP Parquet + STT JSONL), `clips/`, `uploads/`, `exports/`, `analytics/`, and `models/active/{encoder,model2,expansion}/`.
- [`database-schema-contract.md`](database-schema-contract.md): Idempotent PostgreSQL DDL for 12 tables (`channels` with priority/group/lease columns, `system_settings`, `sessions`, `media_segments`, `timeline_frames_5s`, `highlight_seeds`, `highlights`, `clips` with VLM explanation and review status, `pipeline_metrics` with 10 stages, `pipeline_trace_events`, `upload_sessions`, `export_jobs`).
- [`stt-provider-contract.md`](stt-provider-contract.md): Pluggable `STTProvider`, shared STT Hallucination Filter, and single-call async `VLMProvider` contract with `HighlightExplanation` and grounded `HighlightEvidenceItem` items.
- [`model-inference-contract.md`](model-inference-contract.md): `/health`, `/v1/encode`, `/v1/model2/predict`, and `/v1/expand` (`O(1)` 6-feature expansion with `expansion_head.json`).
- [`api-contract.md`](api-contract.md): FastAPI REST + 2-phase SSE routes, channel bulk & runtime concurrency settings, chunked uploads, async zip exports, 3-level shorts library, clip review/retry, and `/api/v1/operator/*` observability endpoints.
