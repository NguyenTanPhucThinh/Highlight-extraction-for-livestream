# Web Workspace Screen Inventory

> **Scope:** Open single-workspace SPA (`serving/web/`), no authentication or RBAC routes (ADR-006, ADR-012)

---

## 1. Navigation Architecture (Two-Section Sidebar)

The application uses a persistent left navigation sidebar split into two clearly separated groups with an open-workspace **Operator Mode** toggle (no login wall):

1. **`LIVESTREAM EXTRACTION` (Default Active Section):** Focused on business livestream workflows in plain language.
   - Live Overview (`/`)
   - Watched Channels (`/channels`)
   - Livestream Sessions (`/sessions` and `/sessions/:sessionId`)
   - Shorts Library (`/library`)
   - Global floating **Download Tray** (`DownloadTray`, bottom-right overlay tracking ZIP builds and direct MP4 downloads; `/exports` and `/downloads` redirect to `/library`)
   - Secondary action button in header/sessions toolbar: **Upload Video** (opens a collapsible drag-and-drop chunked upload drawer/modal; hidden by default so live extraction stays primary).
2. **`SYSTEM OPERATIONS` (Open-Workspace Operator Mode):** Revealed/highlighted when Operator Mode is toggled on or navigated directly via URL, exposing full technical diagnostics and recovery tools.
   - Operator Overview (`/operator`)
   - Data Flow DAG (`/operator/dataflow`)
   - Session Trace Waterfall (`/operator/trace` and `/operator/sessions/:sessionId/trace`)
   - Brokers & Queues (`/operator/kafka`)
   - Services & Models (`/operator/services`)
   - System Telemetry (`/operator/telemetry`, with `/telemetry` alias preserved)
   - Logs & Alerts (`/operator/logs`)

Bidirectional deep links connect both worlds:
- From any session or clip in User views, an **Inspect in Operator Trace** link opens `/operator/sessions/:sessionId/trace?view=highlight&clip_id=<clip_id>` when Operator Mode is active (with legacy `?entity_type=clip&entity_id=<clip_id>` support preserved).
- From any Operator trace, log alert, or DAG node, clicking a `session_id` opens `/sessions/:sessionId` to inspect the underlying media and extracted shorts.

---

## 2. User Workspace Screens (`LIVESTREAM EXTRACTION`)

| Route | View Name | Primary Purpose | Core Components |
| :--- | :--- | :--- | :--- |
| `/` | **Live Overview** | High-level live monitoring summary: live/recording channels, active extraction progress (`processed_minutes`), recently cut shorts, and quick jump to channels or library | `LiveStatusHeroStrip`, `ActiveChannelCards`, `ActiveSessionProgressList`, `RecentHighlightsStrip` |
| `/channels` | **Watched Channels** | Manage monitored TikTok accounts with single or bulk add (`POST /api/v1/channels/bulk`), `high`/`normal`/`low` priority tiers, channel `group_name`, runtime `max_concurrent_recordings` setting, and visible `skip_reason` badges | `ChannelWatchlistTable`, `AddChannelForm`, `BulkChannelModal`, `CollectorConcurrencyControl` |
| `/sessions` | **Livestream Sessions** | Filterable list of live and uploaded/replay sessions showing plain status, duration, clip counts, stage progress bars, and secondary **Upload Video** trigger | `SessionListTable`, `SessionFilterBar`, `ChunkedUploadDrawer` |
| `/sessions/:sessionId` | **Session Detail, 5s Timeline & Shorts** | Track stage-by-stage progress (`GET /api/v1/sessions/{id}/progress`), scrub the 5s engagement/score timeline with `seed_frame` and clip overlays, play shorts inline, inspect separated **Product Enrichment** vs **Why This Highlight** explanation cards, approve/reject clips, and retry failed VLM enrichment | `SessionStageProgressBar`, `FiveSecondTimelineBar`, `ShortClipPlayer`, `ClipVlmProductCard`, `HighlightExplanationCard`, `ClipReviewControls` |
| `/library` | **Google Drive-Style Shorts Library** | Default `List` table view with `List \| Grid` toggle (`localStorage`), 3-level drill-down (**Channel Folders + Unassigned Uploads** -> **Session Folders** -> **Shorts Files**), cross-library filters, 1-click ZIP/MP4 downloads, options modal, and selection bar | `LibraryBreadcrumb`, `ChannelFolderGrid`, `SessionFolderList`, `CrossLibraryFilterBar`, `LibraryClipGrid`, `LibraryActionBar`, `ExportConfigModal` |
| Global Overlay | **Floating Download Tray** | Persistent bottom-right Google Drive-style tray tracking async ZIP builds (`PENDING` -> `BUILDING` -> `READY`) via SSE + 1500ms polling, single auto-download on ready, direct MP4 records, retry, collapse, and dismiss | `DownloadTrayProvider`, `DownloadTray` |
| Drawer / Modal | **Video Upload Drawer** | Secondary collapsible drag-and-drop uploader for `.mp4` video + optional `.jsonl`/`.json` sidecars using resumable chunked MinIO uploads; never exposes server filesystem paths to regular users | `ChunkedUploadDropzone`, `UploadPartProgressList`, `ChannelAttributionSelect` |

---

## 3. Operator Workspace Screens (`SYSTEM OPERATIONS`)

| Route | View Name | Primary Purpose | Core Components |
| :--- | :--- | :--- | :--- |
| `/operator` | **Operator Overview** | Single-glance infrastructure health: active workers, Kafka consumer lag summary, DLQ alert count, recent failures, and direct `REPLAY_DATA_DIR` fixture replay launcher for dev/SE363 demos | `OperatorKpiGrid`, `ActiveAlertBanner`, `DevReplayLauncherCard`, `LiveOperatorStreamToggle` |
| `/operator/dataflow` | **Data Flow DAG** | Interactive pipeline DAG (`collector -> stt -> encoder -> spark_p1 -> spark_p2 -> cutter -> vlm_worker`) showing per-node in/out counts, queue depth, error/retry counts, `p50`/`p95` latencies, and loaded model versions | `PipelineDagCanvas`, `DagStageDetailDrawer`, `SessionScopeSelector` |
| `/operator/trace` & `/operator/sessions/:sessionId/trace` | **Session Trace Waterfall** | Inspect the 2-level trace experience (`SessionFunnelBar` 7-stage funnel, `Highlights` causal 7-step lineage waterfall with expandable grouped segment steps, `By Stage` lazy accordions, `All Spans` paginated waterfall, Hybrid Business + Technical Inspector, and honest missing-trace state when `has_trace_data` is false) | `SessionFunnelBar`, `HighlightLineagePanel`, `StageAccordionPanel`, `TraceFilterBar`, `TraceWaterfallTimeline`, `TraceSpanInspector` |
| `/operator/kafka` | **Brokers & Queues** | Multi-topic diagnostics across all 7 v2 Kafka topics (`livestream.media.segments` through `livestream.pipeline.dlq`), partition offsets, consumer group lag, Spark checkpoint lag attribution, and DLQ inspection | `KafkaTopicLagTable`, `SparkCheckpointAttributionCard`, `DlqCountSummary` |
| `/operator/services` | **Services & Models** | Per-service readiness, version, loaded model metadata (`encoder`, `model2`, `expansion`, `vlm_worker`), worker counts, uptime/restarts, and last error | `ServiceInventoryGrid`, `LoadedModelVersionsTable` |
| `/operator/telemetry` (`/telemetry`) | **System Telemetry** | SE363 10-stage `p50`/`p95` latency charts, `live_min_per_wall_min` throughput comparison (`served_ai` vs `embedded_ai`), and window controls | `LatencyPercentileChart`, `ThroughputBarChart`, `KafkaLagGauge`, `DeploymentModeBreakdown` |
| `/operator/logs` | **Logs & Alerts** | Structured pipeline event stream and error/DLQ feed with filters (`level`, `service`, `session_id`, `q`), live SSE pause/resume, and targeted `POST /api/v1/operator/retry` actions | `OperatorLogFilterBar`, `StructuredLogTable`, `TargetedRetryModal` |

---

## 4. Interaction, Terminology & Presentation Rules

1. **Plain Business Terminology in User Views vs Technical Precision in Operator Views:**
   - User screens avoid raw internal identifiers (`RocksDB`, `consumer lag`, `Kafka offset`, `segment_bucket`, `REPLAY_DATA_DIR`, `UUID`) and instead present clear status labels (`Recording Live`, `Analyzing Audio`, `Cutting Shorts`, `Extracting Product Details`, `Ready to Download`).
   - Operator screens always display explicit **units** (`ms`, `bytes`, `records/s`, `min/min`), **scope** (global vs `session_id` vs topic/consumer group), and **time window** (`window_minutes`, UTC timestamps).
2. **Separated Clip Detail Panels on `/sessions/:sessionId`:**
   - **Product Enrichment Card:** Shows `product_name`, `price_text`, `promo_text`, `product_confidence`, `product-image`, and `Retry AI Details` action when `vlm_status = 'FAILED'`.
   - **Why This Highlight Card:** Renders `explanation.highlight_type` badge, `summary`, `special_reason`, `call_to_action`, clickable timestamped `evidence[]` chips that seek the clip player, `boundary_reason_start`/`boundary_reason_end`, and honest `uncertainties[]` warnings (or a graceful fallback card when `explanation` is `null`).
3. **Resumable Chunked Uploads Without Server Paths:**
   - Regular users upload local videos via drag-and-drop (`POST /api/v1/uploads/init` -> `PUT .../parts/{n}` -> `POST .../complete`) with automatic retry per chunk and resume across refreshes.
   - Server-local `POST /api/v1/sessions/replay` (`REPLAY_DATA_DIR`) remains available exclusively inside Operator tools (`DevReplayLauncherCard`) and API/CI test harnesses.
4. **Live SSE Control & Progressive Delivery:**
   - Workspace SSE (`/api/v1/sessions/stream`) drives real-time `channel.status`, `session.progress`, `session.seed_detected`, `session.clip_cut`, `session.clip_enriched`, `upload.progress`, `export.progress`, `export.ready`, and `clip.reviewed` updates.
   - Operator SSE (`/api/v1/operator/stream`) supports explicit client **Pause / Resume** controls so high-frequency trace or log rows never shift under an operator's cursor during investigation.
