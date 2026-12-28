# Feature Specification: Web Dashboard, 2-Phase VLM Cards & 10-Stage SE363 Telemetry

> **Status:** Approved Target Spec (Pending Code Refactor - Phase 6)
> **Target Modules:** `serving/api/` + `serving/web/` (React 19 + Vite SPA)
> **Related Contracts:** [`api-contract.md`](../../contracts/api-contract.md), [`screens-inventory.md`](../../ui-ux/screens-inventory.md), [`design-tokens.md`](../../ui-ux/design-tokens.md)

---

## 1. Goal & Scope

Deliver an open single-workspace dashboard to manage watched TikTok channels, launch deterministic Live Replay streams, monitor live progress by `processed_minutes`, inspect 5s frame timelines with seed and expanded-clip (`20-300s`) overlays, play clips immediately upon `session.clip_cut` while VLM product/price/promo cards populate asynchronously on `session.clip_enriched`, and visualize 10-stage SE363 system telemetry.

### In-Scope
- [ ] FastAPI REST + 2-phase SSE routes matching [`api-contract.md`](../../contracts/api-contract.md).
- [ ] `/` **Channel Watchlist & Active Sessions**: channel CRUD, live status badges (`OFFLINE`, `LIVE`, `RECORDING`, `ERROR`), Live Replay launcher, and live sessions table showing `processed_minutes`.
- [ ] `/sessions/:sessionId` **5s Timeline & Shorts Viewer**: 5s interaction/score curve, `seed_frame` markers, expanded `20-300s` clips (`learned` vs. `fixed` badge), inline MP4 range player, one-click download, and 2-phase VLM card (`Pending` -> `product_name`, `price_text`, `promo_text`, `product-image`).
- [ ] `/telemetry` **SE363 10-Stage Telemetry**: Recharts `p50`/`p95` latencies for all 10 stages, throughput (`live_min_per_wall_min`), Kafka lag, and health grid (`encoder`, `model2`, `expansion`, PostgreSQL, MinIO, Kafka).

### Out-of-Scope
- Authentication, RBAC, manual video upload dropzones, or video editing controls.

---

## 2. Invariants & Acceptance Criteria

- **2-Phase Progressive Playback:** Clips become playable as soon as `session.clip_cut` arrives (`vlm_status='PENDING'`); VLM metadata populates in place on `session.clip_enriched` without reloading video playback.
- **No Raw Video Buffering in API:** Range-byte streaming proxies directly from MinIO.
- **SSE Reconnect Safety:** Automatic reconnect with `session.resync` triggering full REST refresh when delta recovery is unavailable.
- **Page Line Budget:** Individual React page components stay under 300 lines.
