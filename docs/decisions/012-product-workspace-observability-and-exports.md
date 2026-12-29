# ADR-012: Product Workspace Navigation, Single-Call VLM Explanations, Chunked Uploads, Async Zip Exports, and Pipeline Observability

> **Status:** Accepted
> **Date:** 2026-12-30
> **Updates:** [ADR-006](006-open-single-workspace-web-ui.md), [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md), [ADR-010](010-multi-scale-nucleus-expansion-and-product-extraction.md), [ADR-011](011-spark-state-and-minio-feature-store-over-redis.md)
> **Related:** [API Contract](../contracts/api-contract.md), [Database Schema Contract](../contracts/database-schema-contract.md), [STT & VLM Provider Contract](../contracts/stt-provider-contract.md), [Storage Layout Contract](../contracts/storage-layout-contract.md)

---

## 1. Context and Problem Statement

The v2.0 serving stack proved end-to-end live capture, deterministic replay, 5-second multimodal highlight detection, zero-edit clip cutting, async VLM product extraction, and 10-stage aggregate telemetry.
However, real-world client evaluation exposed six product and operational gaps:
1. The dashboard blends end-user livestream workflows with infrastructure telemetry, making normal extraction tasks noisy and operator diagnostics hard to isolate.
2. Product enrichment reports product name, price, and promo text, but does not explain why a highlight is special, what timestamped evidence supports it, or why the clip starts and ends where it does.
3. Replay ingestion requires server-local paths inside `REPLAY_DATA_DIR`, which does not work for browser users on deployed environments, while occupying top-level prominence above live capture.
4. Users cannot browse highlights in a Channel -> Session -> Short folder hierarchy, review or reject clips, or download multiple shorts as a structured `.zip` archive with manifests.
5. Channel monitoring lacks priority tiers, channel groups, runtime concurrency limits, and explicit reasons when a live channel is skipped.
6. Telemetry shows aggregate stage percentiles and `N/A` Kafka lag instead of per-entity trace waterfalls, per-topic Kafka diagnostics across all seven v2 topics, and Spark checkpoint lag attribution.

---

## 2. Decision Drivers

- Keep live TikTok livestream extraction as the primary default workspace experience without adding an authentication or RBAC wall (preserving [ADR-006](006-open-single-workspace-web-ui.md)).
- Stay within the 15 GiB RAM / 4-core CPU laptop budget and avoid extra LLM network round-trips or browser-side video zipping OOMs.
- Preserve all hard architectural boundaries: claim-check Kafka payloads, zero-edit FFmpeg cutting, async VLM isolation, and pluggable STT/VLM providers.
- Maintain backward compatibility for existing PostgreSQL 16 volumes, SQLite unit tests, and Operator/dev replay fixtures.

---

## 3. Considered Options and Decision

### 3.1. Two-Section Sidebar and Open-Workspace Operator Mode
- **Chosen:** Split navigation into two clear sidebar groups (`LIVESTREAM EXTRACTION` as default and `SYSTEM OPERATIONS` behind an open-workspace Operator Mode toggle, with bidirectional deep links between sessions/clips and their operator traces).
- **Rejected:** Full RBAC/login wall separating users and operators.
  *Rejected because:* [ADR-006](006-open-single-workspace-web-ui.md) explicitly defines an open single-workspace tool for SE363 demonstrations and solo/small-team operation; adding login/RBAC introduces unnecessary complexity (YAGNI).

### 3.2. Single-Call VLM Product Enrichment + Structured Highlight Explanation
- **Chosen:** Extend `VLMExtractRequest` and `VLMExtractResponse` so a single async VLM call in `serving/vlm_worker/` produces both product fields and structured `explanation` (`HighlightExplanation` persisted in `clips.explanation_json`), grounded in SigLIP keyframes, clip transcript segments, shopping snapshots, 5-second interaction stats, and seed/expansion boundary metadata.
- **Rejected:** A separate downstream LLM worker stage consuming `livestream.clips.ready` to generate explanations.
  *Rejected because:* A second LLM hop doubles external API latency, token spend, rate-limit pressure, and failure modes while re-sending the same keyframes and transcript already loaded by `serving/vlm_worker/`.

### 3.3. Resumable Chunked Browser Uploads to MinIO
- **Chosen:** Introduce resumable chunked uploads (`POST /api/v1/uploads/init`, `PUT .../parts/{part_number}`, `POST .../complete`) tracked in `upload_sessions` and stored under `uploads/<upload_id>/` in MinIO (72h default TTL), exposed via a secondary collapsible drawer/modal while keeping server-path `POST /api/v1/sessions/replay` available for Operator/dev fixtures and CI benchmarks.
- **Rejected:** Single-request multipart form upload buffered through FastAPI memory, or removing server-path replay entirely.
  *Rejected because:* Single-shot uploads up to 2 GiB fail on unstable networks and exhaust API RAM; removing server-path replay would break deterministic CI benchmarks and demo fixtures.

### 3.4. Async Server-Side Zip Export Jobs
- **Chosen:** Execute multi-clip exports asynchronously via `export_jobs` into `exports/<job_id>.zip` in MinIO with a 24h TTL (`EXPORT_ZIP_TTL_HOURS`), containing deterministic paths (`<channel>/<session>/highlight-<rank>_<start>-<end>.mp4`), `manifest.json`, `manifest.csv`, optional product thumbnails, and default exclusion of `REJECTED` clips (`include_rejected = false`).
- **Rejected:** Client-side in-browser zipping using JSZip or synchronous streaming zip responses over long HTTP connections.
  *Rejected because:* Browser-side zipping crashes tabs on multi-hundred-MB MP4 batches, and synchronous streaming fails on proxy timeouts without resumable progress tracking.

### 3.5. Channel Priority Tiers, Grouping, and Runtime Concurrency Control
- **Chosen:** Add `priority` (`high`, `normal`, `low`), `group_name`, and `skip_reason` to `channels`, plus a `system_settings` key-value JSONB table holding runtime `collector.max_concurrent_recordings` (falling back to `COLLECTOR_MAX_CONCURRENT_CHANNELS` when unset).
- **Rejected:** Restarting collector containers with edited `.env` files to change concurrency limits or silently dropping excess live channels.
  *Rejected because:* Operators need live concurrency tuning without interrupting active recordings, and users need explicit `skip_reason` visibility when a channel is deferred due to capacity.

### 3.6. Per-Entity Trace Events, Multi-Topic Kafka Probe, and Spark Lag Attribution
- **Chosen:** Persist stage-level execution spans in `pipeline_trace_events` (keyed by `session_id`, `entity_type`, `entity_id`, with `wait_ms`, `processing_ms`, `retry_count`, `status`, and `metadata_json`), probe consumer group lag across all seven v2 Kafka topics, and expose Spark checkpoint lag attribution through Operator APIs and `/api/v1/operator/stream` SSE.
- **Rejected:** Deploying an external OpenTelemetry + Jaeger/Tempo + Prometheus stack inside the default Compose profile.
  *Rejected because:* Heavy external APM stacks exceed the 15 GiB RAM laptop budget and duplicate PostgreSQL 16 storage already running in the stack (consistent with [ADR-011](011-spark-state-and-minio-feature-store-over-redis.md)).

---

## 4. Consequences

- **Good:**
  - Regular users get a clean livestream-first workspace with folder-organized shorts, grounded AI explanations, review status workflow, drag-and-drop uploads, and reliable zip exports.
  - Operators gain waterfall traceability from live capture through VLM enrichment, multi-topic Kafka lag visibility, and targeted retry controls without leaving the web client.
  - All schema upgrades remain idempotent (`CREATE TABLE IF NOT EXISTS` and `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`), preserving existing PostgreSQL volumes.
- **Bad:**
  - PostgreSQL gains four operational tables (`system_settings`, `pipeline_trace_events`, `upload_sessions`, `export_jobs`), requiring periodic retention cleanup for expired uploads, expired exports, and old trace events.
  - VLM prompts become slightly larger to produce structured `explanation_json`, requiring strict Pydantic validation and graceful `explanation = None` fallback when a provider omits explanation fields.

---

## 5. Architectural Invariants (Verifiable Constraints)

1. **No Auth/RBAC Wall:** Operator Mode is an open-workspace UI mode toggle; API endpoints under `/api/v1/operator/*` remain accessible without login while keeping technical controls out of default user views.
2. **Single-Call VLM Boundary:** Highlight explanations MUST be produced inside `serving/vlm_worker/` on the existing `livestream.clips.cut` -> `livestream.clips.ready` async path; `VLMExtractResponse.explanation` MUST remain optional (`None` default) for backward compatibility.
3. **Claim-Check & Zero-Edit Preserved:** Chunked uploads and zip exports MUST store binary payloads strictly in MinIO (`uploads/<upload_id>/`, `exports/<job_id>.zip`), never in Kafka or PostgreSQL, and clip cutting MUST remain zero-edit (`-c copy` with accurate-seek fallback only).
4. **Idempotent Schema & Dual-Dialect Test Parity:** `serving/db/schema.sql` MUST stay AST-identical to the canonical DDL in `docs/contracts/database-schema-contract.md`, remain safely re-runnable on existing PostgreSQL 16 databases, and translate cleanly through `serving/common/db.py` helpers for SQLite unit tests.
5. **Default Exclusion of Rejected Clips:** Async zip export jobs MUST default `include_rejected` to `FALSE` and include `manifest.json` and `manifest.csv` in every generated archive.
