# Product Requirements Document (PRD): Auto-Monitored Live 3-Pipeline Highlight System

> **Layer:** Master Specifications
> **Status:** Approved Target Architecture (ADR-009, ADR-010, ADR-011)
> **Scope:** Big Data live streaming, 5s highlight detection, `O(1)` same-product expansion, zero-edit cutting, and async VLM product enrichment (`serving/`), decoupled from external offline `training/`

---

## 1. Problem Statement & Goals

Long Vietnamese e-commerce livestreams last 1 to 4 hours across many simultaneous channels.
Operators want an automated, horizontally scalable system that monitors designated TikTok channels, extracts pure, unedited **same-product highlight clips (20-300 seconds)** automatically while streams are still live, and enriches finished clips asynchronously with product name, price, promo text, and a clean representative product thumbnail.

### Primary Objectives
1. Automatically monitor a TikTok channel watchlist (with PostgreSQL `SKIP LOCKED` multi-replica leasing) plus deterministic **Live Replay** for CI, benchmarks, and reliable demos.
2. Extract multimodal features (STT + hallucination filter, SigLIP `1 img/5s` + audio) **once per 5-second frame** across stateless fan-out workers into an append-only MinIO Feature Store.
3. Run **Pipeline 1 (`model2`)** to identify positive 5-second frames and group them (`group_runs`) into highlight seeds (**last frame** of each run).
4. Run **Pipeline 2 (`/v1/expand`)** with `O(1)` running statistics to expand each seed across `-120s..+180s` into a non-overlapping same-product clip (`20-300s`), then cut zero-edit `.mp4` shorts immediately (`livestream.clips.cut`).
5. Run **Pipeline 3 (`serving/vlm_worker/`)** asynchronously on finished clips (never blocking Spark or Cutter) to extract structured `{product_name, price_text, promo_text, best_frame_index}` using 4-6 SigLIP-selected keyframes.
6. Provide an open single-workspace React/Vite dashboard with channel watchlist, Live Replay, 5s timelines, 2-phase clip + VLM cards, and 10-stage SE363 telemetry.

---

## 2. Explicit Non-Goals (Out of Scope)

- **Manual browser file-upload control plane:** Replaced by automated TikTok channel monitoring and Live Replay (`serving/collector/`).
- **Product/price extraction inside Pipeline 1 or 2:** Deferred strictly to async Pipeline 3 VLM after clip boundaries are finalized (50-100x fewer calls).
- **Video post-production editing:** Zero subtitles, overlays, cropping, speed changes, or audio filters.
- **User authentication / RBAC / Airflow / online training:** Out of scope for the open SE363 runtime workspace.

---

## 3. Core 4-Tier / 3-Pipeline Flow

```mermaid
flowchart LR
    T0A["Tier 0A: Collector / Replay (10s .ts, 5s frames, anon chat counts)"] --> T0B["Tier 0B: Stateless STT + SigLIP (/v1/encode) -> MinIO Feature Store"]
    T0B --> P1["Pipeline 1: Stateful model2 + group_runs (last-frame seed)"]
    P1 --> P2["Pipeline 2: +195s Wait + O(1) /v1/expand (20-300s) + finish()"]
    P2 --> CUT["Zero-Edit FFmpeg Cutter (clips.cut)"]
    CUT --> P3["Pipeline 3: Async VLM Worker (4-6 keyframes -> clips.ready)"]
```

---

## 4. Functional Requirements

| ID | Capability | Acceptance Criteria |
| :--- | :--- | :--- |
| **FR-1** | **Channel Watchlist & Multi-Replica Leasing** | Operators add, toggle, update poll interval, or remove TikTok channels via REST/UI; collectors hot-reload within 5s using PostgreSQL `SKIP LOCKED` leasing. |
| **FR-2** | **Deterministic Live Replay** | `POST /api/v1/sessions/replay` replays recorded `video.mp4` + optional `events.jsonl` at `1x`/`4x`/`max` speed through the identical streaming path. |
| **FR-3** | **Accurate Sync & Privacy-Clean Counts** | Event timestamps align via `timestamp_iso - recording.started_at`; reconnects open new sessions; Kafka carries anonymous 5s chat counters only. |
| **FR-4** | **Single-Pass Feature Store** | STT (unified with `training/` + hallucination filter) writes `segments_<k>.jsonl`; `/v1/encode` writes SigLIP `float16[768]` Parquet once per 5s frame. |
| **FR-5** | **Pipeline 1 (`model2` + `group_runs`)** | Spark stateful RocksDB scores 5s frames with causal z-score and missing-modality flags, groups runs (`gap=2`, `min=3`, `max=12`), picks **last frame** as `seed_frame`. |
| **FR-6** | **Pipeline 2 (`O(1)` Expansion + Cut)** | After `+195s` lookahead, calls `/v1/expand` with `O(1)` running stats (`expansion_head.json`, `-120s..+180s`, fallback `[-60s, +120s]`), applies `finish(20..300s)`, cuts zero-edit MP4 via FFmpeg `concat -c copy`, emits `livestream.clips.cut`. |
| **FR-7** | **Pipeline 3 (Async VLM Enrichment)** | Independent worker samples 4-6 diverse keyframes via existing SigLIP vectors, extracts JPEGs with Python `tarfile`, invokes `VLMProvider`, updates `product_name`/`price_text`/`promo_text`/`product_image_uri`, emits `livestream.clips.ready`. |
| **FR-8** | **Open Dashboard & 10-Stage Telemetry** | UI shows watchlist, Live Replay, 5s frame/seed/clip timelines, immediate video playback (`clip_cut`) with progressive VLM card enrichment (`clip_enriched`), and 10-stage `p50`/`p95` metrics. |

---

## 5. Non-Functional Requirements

| Category | Target |
| :--- | :--- |
| **Local Hardware Budget** | Full Docker stack runs on a 4-core CPU, 15 GiB RAM laptop without GPU (~8.0-8.5 GiB active, `IMAGES_PER_FRAME=1`). |
| **Live Latency** | Clips cut ~3 min 15 sec (`+195s` lookahead) after peak moment; VLM product info arrives ~2-10s asynchronously after cut. |
| **Scalability** | Stateless tiers fan out by `session_id:seg_bucket` / `clip_id`; Pipeline 2 expansion runs in constant `O(1)` RAM & I/O regardless of broadcast length. |
| **Fault Tolerance** | `DEVICE_BLOCKED` partial fallback, fixed `[-60s, +120s]` expansion fallback, async VLM isolation, RocksDB checkpoint recovery, and DLQ routing. |
