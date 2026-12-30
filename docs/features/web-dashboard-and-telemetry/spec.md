# Feature Specification: Product Workspace Dashboard, VLM Explanations, Exports & Operator Observability

> **Status:** Approved Target Spec (ADR-012 Phased Upgrade - Phase 1 SSoT Complete, Phases 2-6 Pending)
> **Target Modules:** `serving/api/` + `serving/collector/` + `serving/vlm_worker/` + `serving/spark/` + `serving/web/` (React 19 + Vite SPA)
> **Related Contracts:** [`api-contract.md`](../../contracts/api-contract.md), [`database-schema-contract.md`](../../contracts/database-schema-contract.md), [`stt-provider-contract.md`](../../contracts/stt-provider-contract.md), [`storage-layout-contract.md`](../../contracts/storage-layout-contract.md), [`screens-inventory.md`](../../ui-ux/screens-inventory.md), [`design-tokens.md`](../../ui-ux/design-tokens.md)

---

## 1. Goal & Scope

Deliver an open single-workspace dashboard split cleanly between everyday livestream highlight workflows (`LIVESTREAM EXTRACTION`) and deep infrastructure observability (`SYSTEM OPERATIONS`), without adding authentication walls or exceeding the 15 GiB RAM laptop footprint.
Regular users manage prioritized TikTok watchlists, monitor live capture, upload videos via resumable browser chunks, inspect grounded single-call VLM highlight explanations, review/approve shorts in a 3-level library, and export multi-clip `.zip` packages.
Operators inspect a live pipeline DAG, per-entity trace waterfalls (`pipeline_trace_events`), multi-topic Kafka consumer lag with Spark checkpoint attribution, service/model health, 10-stage SE363 telemetry, and targeted retry controls.

### In-Scope
- [ ] **PostgreSQL 16 Schema & Shared Contracts (Phase 1):** Idempotent 12-table schema (`system_settings`, `pipeline_trace_events`, `upload_sessions`, `export_jobs`, channel priority/group/skip_reason, clip explanation/review fields), SQLite compat helpers, upload/export config settings, and `HighlightExplanation` VLM contracts.
- [ ] **User & Library APIs + Async Exports & Chunked Uploads (Phase 2):** Bulk channel upsert, collector concurrency runtime settings, resumable chunked uploads to MinIO (`uploads/<upload_id>/`), async zip export jobs (`exports/<job_id>.zip` excluding `REJECTED` by default), 3-level library routes, session progress, clip review, and VLM retry.
- [ ] **Single-Call VLM Explanations & Collector Priority/Concurrency (Phase 3):** Collector priority leasing and `skip_reason` reporting, plus single-call `HighlightExplanation` generation in `serving/vlm_worker/`.
- [ ] **Operator Observability & Per-Entity Tracing (Phase 4):** `pipeline_trace_events` instrumentation across pipeline workers, multi-topic Kafka lag probe, Spark checkpoint lag attribution, `/api/v1/operator/*` endpoints, targeted retry handler, and `/api/v1/operator/stream` SSE.
- [ ] **User Workspace UI (`LIVESTREAM EXTRACTION`) (Phase 5):** Two-section sidebar, `/` Live Overview, `/channels` bulk & priority watchlist, `/sessions` & `/sessions/:sessionId` stage progress + 5s timeline + separated Product & Why This Highlight cards + review workflow, `/library` 3-level folder explorer + cross-library search, `/exports` queue, and secondary chunked Video Upload drawer.
- [ ] **Operator Mode UI (`SYSTEM OPERATIONS`) & E2E Verification (Phase 6):** `/operator`, `/operator/dataflow`, `/operator/trace` + `/operator/sessions/:sessionId/trace`, `/operator/kafka`, `/operator/services`, `/operator/telemetry` (`/telemetry` alias), `/operator/logs`, bidirectional deep links, and full Vitest + Playwright verification.

### Out-of-Scope
- Authentication, user accounts, or RBAC permission gates (preserving open single-workspace ADR-006 / ADR-012).
- Video editing controls (cropping, overlays, audio mixing, or timeline re-cutting outside zero-edit stream-copy extraction).
- External heavy APM/monitoring stacks (Jaeger, Tempo, Prometheus) inside the default Docker Compose profile.

---

## 2. Invariants & Acceptance Criteria

- **2-Phase Progressive Playback:** Clips become playable as soon as `session.clip_cut` arrives (`vlm_status='PENDING'`); VLM product metadata and `HighlightExplanation` populate in place on `session.clip_enriched` without reloading video playback.
- **Single-Call VLM Isolation:** Product extraction and highlight explanations run in one `VLMProvider.extract_product()` call inside `serving/vlm_worker/`; missing/null `explanation` falls back gracefully in the UI.
- **Claim-Check Upload & Export Boundaries:** Raw video chunks (`uploads/<upload_id>/`) and zip archives (`exports/<job_id>.zip`) live strictly in MinIO with streamed range/chunk transfers and automatic TTL expiry (`72h` uploads, `24h` exports).
- **Default Export Exclusion:** Multi-clip zip exports default `include_rejected = false` and always include `manifest.json` and `manifest.csv`.
- **No Raw Video Buffering in API:** Range-byte video streaming and zip archive downloads stream directly from MinIO without buffering whole files in API memory.
- **SSE Reconnect & Operator Pause Safety:** Workspace SSE (`/api/v1/sessions/stream`) triggers `session.resync` on reconnect when delta recovery is unavailable, and Operator SSE (`/api/v1/operator/stream`) supports explicit pause/resume.
- **Page Line Budget:** Individual React page components stay under 300 lines.
