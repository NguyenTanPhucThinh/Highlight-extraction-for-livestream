# Execution Checklist: Web Dashboard, Clip Player & SE363 Telemetry

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: FastAPI Read, Stream & Telemetry Routes (`serving/api/`)
- [ ] Implement `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`, `DELETE /api/v1/jobs/{job_id}` with typed Pydantic schemas.
- [ ] Implement `GET /api/v1/jobs/stream` SSE relay pushing `job.progress`, `job.clips_updated`, `job.completed`, and `job.failed` driven by `livestream.clips.ready` + periodic DB delta poll.
- [ ] Implement HTTP `206 Partial Content` range-capable clip streaming (`GET /api/v1/clips/{clip_id}/stream`) and download route.
- [ ] Implement `GET /api/v1/telemetry/summary` aggregating `pipeline_metrics` percentiles and Kafka consumer lag.

## Phase 2: React/Vite Frontend (`serving/web/`)
- [ ] Initialize React 19 + Vite + TypeScript + Tailwind CSS + shadcn/ui + Recharts workspace under `serving/web/`.
- [ ] Implement typed API client (`src/shared/api/client.ts`) and SSE hook (`src/features/jobs/useJobStream.ts`).
- [ ] Build Parallel Upload Panel, Live Jobs Queue, Highlight Timeline + Clip Player view, and SE363 Telemetry view per `ui-ux/screens-inventory.md`.

## Phase 3: Tests & Verification
- [ ] Add FastAPI TestClient / `httpx` tests for all endpoints and `ProblemDetails` error responses.
- [ ] Add Vitest component tests and Playwright E2E smoke test with mocked or local API.
- [ ] Run `npm --prefix serving/web run typecheck`, `lint`, `test`, `pytest`, and `python3 scripts/check_guardrails.py`.
