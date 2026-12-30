# Execution Checklist: Product Workspace Dashboard, VLM Explanations, Exports & Operator Observability

> **Specification:** [spec.md](./spec.md)
> **Status:** Complete (Baseline v2.0 Refactor, ADR-012 Phases 1-6, and LiveCut UX Polish Phases 1-2 Complete)

---

## Completed Baseline (v2.0 Refactor Phase 6)

- [x] Replace legacy upload routes with `/api/v1/channels` CRUD (`GET`, `POST`, `PATCH`, `DELETE`) and `/api/v1/sessions` (`GET`, detail with `seeds`, `POST /replay`, `POST /{id}/stop`, `DELETE`).
- [x] Update SSE relay at `GET /api/v1/sessions/stream` (`channel.status`, `session.progress`, `session.seed_detected`, `session.clip_cut`, `session.clip_enriched`, `session.completed`, `session.failed`, `session.resync`).
- [x] Add `GET /api/v1/clips/{clip_id}/product-image`, update `GET /api/v1/telemetry/summary` (10 stages), and update `GET /api/v1/health` (`encoder`, `model2`, `expansion`).
- [x] Refactor `serving/web/` (`channels/` + `ReplayLauncherCard` on `/`, 5s timeline + seeds + 2-phase VLM product/price/promo cards on `/sessions/:sessionId`, 10-stage charts on `/telemetry`).
- [x] Update FastAPI TestClient tests, Vitest tests, Playwright E2E smoke tests, and pass `typecheck`, `lint`, `test`, `pytest`, and `check_guardrails.py`.

---

## Phase 1 - SSoT Contracts, PostgreSQL Schema & ADR Foundation

- [x] Materialize [`ADR-012`](../../decisions/012-product-workspace-observability-and-exports.md) (`Status: Accepted`) and update `docs/decisions/README.md`, `docs/README.md`, and `docs/contracts/README.md`.
- [x] Update SSoT contracts: [`database-schema-contract.md`](../../contracts/database-schema-contract.md) (12 tables + idempotent `ALTER TABLE` upgrades), [`api-contract.md`](../../contracts/api-contract.md), [`stt-provider-contract.md`](../../contracts/stt-provider-contract.md) (`HighlightExplanation`), and [`storage-layout-contract.md`](../../contracts/storage-layout-contract.md) (`uploads/` and `exports/`).
- [x] Update UI/UX and feature specs: [`screens-inventory.md`](../../ui-ux/screens-inventory.md), [`design-tokens.md`](../../ui-ux/design-tokens.md), [`spec.md`](./spec.md), and [`tasks.md`](./tasks.md).
- [x] Upgrade `serving/db/schema.sql` (AST parity with canonical DDL), `.env.example`, `serving/common/config.py`, `serving/common/stt.py`, `serving/common/db.py`, and Phase 1 contract unit tests.

---

## Phase 2 - API Endpoints: Watchlist Bulk, Settings, Uploads, Exports, Library & Review

- [x] Implement `POST /api/v1/channels/bulk`, priority/group/skip fields on `/api/v1/channels`, and `GET`/`PATCH /api/v1/settings/collector`.
- [x] Implement resumable chunked uploads (`POST /api/v1/uploads/init`, `PUT .../parts/{part_number}`, `GET .../uploads/{upload_id}`, `POST .../complete`, `DELETE .../uploads/{upload_id}`) backed by MinIO `uploads/<upload_id>/` and 72h TTL cleanup.
- [x] Implement async zip exports (`POST /api/v1/exports`, `GET /api/v1/exports`, `GET .../exports/{job_id}`, `GET .../download`, `DELETE .../exports/{job_id}`) building `manifest.json`, `manifest.csv`, and MP4 folders in `exports/<job_id>.zip` (excluding `REJECTED` by default).
- [x] Implement 3-level library & search (`GET /api/v1/library/channels`, `/channels/{channel_id}/sessions`, `/library/clips`), `GET /api/v1/sessions/{session_id}/progress`, `PATCH /api/v1/clips/{clip_id}/review`, `POST /api/v1/clips/{clip_id}/retry-vlm`, and updated workspace SSE events.

---

## Phase 3 - Single-Call VLM Explanations & Collector Priority/Concurrency

- [x] Extend `serving/vlm_worker/` to pass `clip_start_sec`, `clip_end_sec`, `interaction_stats`, `boundary_context`, and `transcript_segments` into `VLMProvider.extract_product()`, validate `HighlightExplanation`, and persist `clips.explanation_json` across `mock`, `gemini`, and `openai_compatible` providers.
- [x] Update `serving/collector/` to honor `channels.priority`, enforce `system_settings["collector.max_concurrent_recordings"]` (fallback `COLLECTOR_MAX_CONCURRENT_CHANNELS`), and maintain `channels.skip_reason`.

---

## Phase 4 - Operator Observability, Trace Waterfalls & Targeted Retries

- [x] Instrument collector, STT/encoder workers, Spark pipelines, cutter, and VLM worker to emit `pipeline_trace_events` (`wait_ms`, `processing_ms`, `retry_count`, `status`, `metadata_json`).
- [x] Implement `/api/v1/operator/*` endpoints (`dataflow`, `sessions/{session_id}/trace`, `kafka` 7-topic lag + Spark checkpoint attribution, `services`, `logs`, `retry`, and `/api/v1/operator/stream` SSE).

---

## Phase 5 - Frontend User Workspace (`LIVESTREAM EXTRACTION`)

- [x] Build two-section sidebar layout with open-workspace Operator Mode toggle and bidirectional deep links.
- [x] Implement User screens: `/` Live Overview, `/channels` bulk + priority + concurrency controls, `/sessions` & `/sessions/:sessionId` stage progress + separated Product Enrichment & Why This Highlight explanation cards + review actions, `/library` 3-level folder explorer + cross-library search, `/exports` queue, and secondary chunked Video Upload drawer.

---

## Phase 6 - Frontend Operator Mode (`SYSTEM OPERATIONS`) & End-to-End Verification

- [x] Implement Operator screens: `/operator`, `/operator/dataflow`, `/operator/trace` + `/operator/sessions/:sessionId/trace`, `/operator/kafka`, `/operator/services`, `/operator/telemetry` (`/telemetry` alias), and `/operator/logs` with pause/resume SSE and targeted retry modals.
- [x] Run full verification suite (`typecheck`, `lint`, `vitest`, Playwright E2E across User + Operator flows, `pytest`, and `check_guardrails.py`).

---

## LiveCut UX Polish Phases 1 & 2

- [x] Add LiveCut brand mark, collapsible desktop sidebar, and remove redundant standalone `/exports` sidebar tab (`ux-polish-1`, `/exports` & `/downloads` redirect to `/library`).
- [x] Support `channel_id: "unassigned"` ZIP exports in `serving/api/schemas.py` and `serving/api/export_manager.py` (`s.channel_id IS NULL`).
- [x] Implement global Google Drive-style `DownloadTrayProvider` & `DownloadTray` with SSE + 1500ms polling fallback, once-only auto-download on `READY`, direct MP4 records, retry, collapse, and dismiss.
- [x] Upgrade `/library` to a Google Drive-style table-first explorer (`List | Grid` persisted in `localStorage`) with 1-click folder/clip downloads, options modal, and mobile stacked layout.

---

## Trace Phase 2 - 2-Level Trace UI, Load-More Pagination, Global Skeletons & Bottom Sidebar Toggle

- [x] Move the desktop sidebar collapse/expand toggle to the bottom of `<aside>` while keeping the top brand bar fixed at `h-16` so navigation links do not shift vertically.
- [x] Add reusable layout-matched skeleton primitives in `serving/web/src/shared/ui/skeleton.tsx` and replace all plain `"Loading..."` placeholders across User and Operator views.
- [x] Implement the 2-level Session & Highlight Trace UI (`SessionFunnelBar`, `HighlightLineagePanel`, `StageAccordionPanel`, Hybrid `TraceSpanInspector`, honest `trace-no-data-card`, deep links to `?view=highlight&clip_id=...`, and external `searchParams` sync).
- [x] Add incremental `Load more` pagination across Session Trace (`30` spans / `10` lineage segments), Logs & Alerts (`30` events), Shorts Library (`20` sessions / `24` shorts), and Livestream Sessions (`20` sessions via `21`-row lookahead).
