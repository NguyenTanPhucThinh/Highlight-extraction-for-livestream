# Web Workspace Screen Inventory

> **Scope:** Open single-workspace SPA (`serving/web/`), no authentication routes

---

## 1. Routes & Views

| Route | View Name | Primary Purpose | Core Components |
| :--- | :--- | :--- | :--- |
| `/` | **Channel Watchlist & Active Sessions** | Manage watched TikTok channels, trigger Live Replay fixtures, and monitor live/replay sessions by `processed_minutes` over SSE | `ChannelWatchlistPanel`, `AddChannelForm`, `ReplayLauncherCard`, `SessionQueueTable`, `PipelineSummaryStrip` |
| `/sessions/:sessionId` | **5s Timeline & Shorts Viewer** | Inspect 5s `model2_score`/chat curves, `seed_frame` markers, `-120s..+180s` probe overlay, `20-300s` clips (`learned` vs. `fixed` mode), inline MP4 playback, and 2-phase VLM product/price/promo cards | `FiveSecondTimelineBar`, `ShortClipPlayer`, `ClipVlmProductCard`, `SeedListPanel` |
| `/telemetry` | **SE363 10-Stage System Telemetry** | Monitor Big Data runtime performance across live and replay sessions for course evaluation | `LatencyPercentileChart`, `ThroughputBarChart`, `KafkaLagGauge`, `ServiceHealthGrid` (`encoder`, `model2`, `expansion`) |

---

## 2. Key Interaction Rules

1. **Watchlist Hot-Reload:** Channel edits persist to PostgreSQL; collectors leasing via `SKIP LOCKED` pick up changes within 5 seconds and push `channel.status` over SSE.
2. **One-Click Live Replay:** Launch deterministic replays (`source_path`, `speed`: `1x`, `4x`, `max`) via `POST /api/v1/sessions/replay`.
3. **2-Phase Progressive Clip Delivery:**
   - On `session.clip_cut`, the clip appears immediately with playable MP4 stream, download button, `expansion_mode` (`learned` / `fixed`), and a subtle `Enriching with VLM...` badge (`vlm_status=PENDING`).
   - On `session.clip_enriched`, `product_name`, `price_text`, `promo_text`, and `product-image` populate in place without interrupting video playback.
4. **10-Stage Telemetry Polling:** Polls `GET /api/v1/telemetry/summary` every 5 seconds for `p50`/`p95` across all 10 stages, Kafka lag, and `live_min_per_wall_min`.
