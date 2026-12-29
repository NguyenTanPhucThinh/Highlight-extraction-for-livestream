# Execution Checklist: Web Dashboard, 2-Phase VLM Cards & 10-Stage SE363 Telemetry

> **Specification:** [spec.md](./spec.md)
> **Status:** Complete (Phase 6 of Refactor)

---

- [x] Replace upload routes with `/api/v1/channels` CRUD (`GET`, `POST`, `PATCH`, `DELETE`) and `/api/v1/sessions` (`GET`, detail with `seeds`, `POST /replay`, `POST /{id}/stop`, `DELETE`).
- [x] Update SSE relay at `GET /api/v1/sessions/stream` (`channel.status`, `session.progress`, `session.seed_detected`, `session.clip_cut`, `session.clip_enriched`, `session.completed`, `session.failed`, `session.resync`).
- [x] Add `GET /api/v1/clips/{clip_id}/product-image`, update `GET /api/v1/telemetry/summary` (10 stages), and update `GET /api/v1/health` (`encoder`, `model2`, `expansion`).
- [x] Refactor `serving/web/` (`channels/` + `ReplayLauncherCard` on `/`, 5s timeline + seeds + 2-phase VLM product/price/promo cards on `/sessions/:sessionId`, 10-stage charts on `/telemetry`).
- [x] Update FastAPI TestClient tests, Vitest tests, Playwright E2E smoke tests, and pass `typecheck`, `lint`, `test`, `pytest`, and `check_guardrails.py`.
