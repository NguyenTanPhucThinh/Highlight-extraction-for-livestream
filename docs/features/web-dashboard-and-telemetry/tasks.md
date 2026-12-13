# Execution Checklist: Web Dashboard, Clip Player & SE363 Telemetry

> **Specification:** [spec.md](./spec.md)
> **Status:** Implemented

---

## Phase 1: FastAPI Read, Stream & Telemetry Routes (`serving/api/`)
- [x] Implement `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`, `DELETE /api/v1/jobs/{job_id}` with typed Pydantic schemas.
- [x] Implement `GET /api/v1/jobs/stream` SSE relay pushing `job.progress`, `job.clips_updated`, `job.completed`, and `job.failed` driven by `livestream.clips.ready` + periodic DB delta poll.
- [x] Recover SSE subscriptions using PostgreSQL commit timestamps when the connect snapshot is unavailable, with explicit `job.resync` REST refresh when exact visibility is unavailable.
- [x] Implement HTTP `206 Partial Content` range-capable clip streaming (`GET /api/v1/clips/{clip_id}/stream`) and download route.
- [x] Implement `GET /api/v1/telemetry/summary` aggregating `pipeline_metrics` percentiles and Kafka consumer lag.
- [x] Expose dependency readiness at `GET /api/v1/health` separately from process liveness at `GET /health`.

## Phase 2: React/Vite Frontend (`serving/web/`)
- [x] Initialize React 19 + Vite + TypeScript + Tailwind CSS + shadcn/ui + Recharts workspace under `serving/web/`.
- [x] Implement typed API client (`src/shared/api/client.ts`) and SSE hook (`src/features/jobs/useJobStream.ts`).
- [x] Build Parallel Upload Panel, Live Jobs Queue, Highlight Timeline + Clip Player view, and SE363 Telemetry view per `ui-ux/screens-inventory.md`.

## Phase 3: Tests & Verification
- [x] Add FastAPI TestClient tests for the endpoints and `ProblemDetails` error responses.
- [x] Add Vitest component tests and a Playwright E2E smoke test with mocked API and SSE.
- [x] Run `npm --prefix serving/web run typecheck`, `lint`, `test`, `pytest`, and `python3 scripts/check_guardrails.py`.
