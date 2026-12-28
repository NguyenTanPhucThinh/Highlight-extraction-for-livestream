# Future Scale-Out Proposals (Deferred Beyond Local / SE363 Baseline)

> **Layer:** Master Specifications
> **Status:** Proposed (Deferred - NOT Active SSoT for Phases 1-6 Refactor)
> **Purpose:** Preserve high-impact production improvements (200-1,000+ concurrent channels) separately from the lightweight local 15 GiB and SE363 baseline contracts

---

## 1. Scope & Governance Rule

This document records larger architectural changes identified during the Big Data system audit that are **intentionally deferred** from the current refactor roadmap ([`delivery-plan.md`](delivery-plan.md)).
Engineers implementing Phases 1-6 should treat the Layer 2 contracts in [`../contracts/`](../contracts/README.md) as the active Single Source of Truth and should NOT prematurely implement the proposals below.

All proposals follow a **root-cause-first** discipline: solve bottlenecks directly inside the existing core stack (`Kafka + Spark Structured Streaming (RocksDB) + MinIO + PostgreSQL`) and stateless edge layers before considering new stateful infrastructure.

---

## 2. Deferred Proposals

### 2.1. Windowed Parquet/JSONL Compaction & In-Process Bounded LRU (`P0-3`, `P1-1`, `P1-8`)
- **Problem at scale:** Writing one 2-row `frames_<from>_<to>.parquet` and one `segments_<k>.jsonl` every 10 seconds produces ~720,000 small feature files/hour at 1,000 channels, causing ~70 MinIO `GET` calls per `/v1/expand` (~700k GETs/hr) and ~65 `GET` calls per clip in `serving/vlm_worker/` (~650k GETs/hr).
- **Proposed fix:**
  1. Compact closed `frames_*.parquet` and `segments_*.jsonl` files into 1-2 minute windows (12-24 frames/file) at VPS scale, or 5-minute windows / table format (Iceberg or Delta) at 1,000+ channels.
  2. Add a bounded in-process LRU cache inside `model-service` and `vlm_worker` (e.g., 256 MB holds ~1,500 sessions' hot slices with zero network hop), or forward the local ~70-frame slice directly from Spark's hot ring buffer.
- **Activation trigger:** Sustained concurrent channels > 50 or MinIO/S3 `GET` latency p95 exceeding 50 ms on `/v1/expand`.

### 2.2. Async PostgreSQL Telemetry/Timeline Sink & Daily Partitioning (`P1-3`)
- **Problem at scale:** Writing `timeline_frames_5s` (200 upserts/s = ~17.3M rows/day at 1,000 channels) and `pipeline_metrics` synchronously inside Spark micro-batches couples database latency to `spark_microbatch` and introduces non-atomic dual-write drift on retries.
- **Proposed fix:**
  1. Replace row-by-row upserts with bulk `COPY` / `execute_values` micro-batch sinks.
  2. Decouple `timeline_frames_5s` and `pipeline_metrics` writes into an asynchronous Kafka sink consumer and add daily PostgreSQL range partitions with automated retention pruning.
- **Activation trigger:** `spark_microbatch` DB write time exceeds 25% of trigger interval or `timeline_frames_5s` exceeds 50M rows.

### 2.3. Isolated Re-Encode Worker Pool & `clip_id`-Keyed Cutter Scaling (`P1-5` Heavy)
- **Problem at scale:** Raising `CLIP_MAX_KEYFRAME_SNAP_SEC` to `3.5s` avoids most unnecessary fallbacks, but rare `libx264` re-encode fallbacks (30-90s CPU per 1080p clip) still share the same worker pool as fast `-c copy` cuts (~0.3s), and `session_id` partitioning limits parallel cutting within a single hot broadcast.
- **Proposed fix:**
  1. Route fallback re-encode jobs onto a dedicated Kafka topic and CPU-isolated worker pool so slow re-encodes never block fast stream-copy workers.
  2. Re-key cutting by `clip_id` and track session completion atomically via PostgreSQL counters instead of relying on `session_id` ordering.
- **Activation trigger:** Any re-encode fallback stalls sibling clip delivery in `clip_cut` p95 latency metrics.

### 2.4. Centralized Stateless VLM/STT API Gateway (`P1-7` Heavy)
- **Problem at scale:** Per-replica token buckets (`GLOBAL_RPM / N_REPLICAS`) plus Kafka `consumer.pause()` work cleanly for 1-4 replicas, but break down when dozens of autoscaled pods share one enterprise API key during golden-hour spikes (20h-22h).
- **Proposed fix:** Deploy a stateless LLM/VLM gateway (e.g., LiteLLM or Envoy rate-limit) in front of commercial STT/VLM providers for global RPM/TPM enforcement, multi-provider failover, and centralized cost telemetry.
- **Activation trigger:** Autoscaling `vlm_worker` beyond 4-6 replicas sharing a single vendor API key or sustained `429` error rates > 2%.

### 2.5. Higher-Resolution Keyframes (`720 px`) & Laplacian Sharpness Pre-Filter (`P1-9`)
- **Problem:** Capturing `_frames.tar` at `~480 px` width can blur small price tags and promo overlays on 9:16 TikTok streams, and pure SigLIP cosine-distance diversity sampling does not reject motion-blurred frames for `best_frame_index`.
- **Proposed fix:**
  1. Store `_frames.tar` JPEGs at `720 px` width (keeping SigLIP encoder input resized to `224x224` inside `/v1/encode`).
  2. Apply a lightweight Laplacian variance sharpness filter (and brightness check) before running greedy SigLIP diversity selection inside `serving/vlm_worker/`.
- **Activation trigger:** Evaluated VLM `price_text` / `promo_text` OCR accuracy or thumbnail sharpness drops below quality target on real TikTok datasets.

### 2.6. Short Reconnect Grace Window (`P2-1`)
- **Problem:** Opening a new `session_id` on every brief mobile network hiccup resets `img_sum`, `df_count`, and causal z-score baselines, truncates `+195s` lookahead windows for just-emitted seeds, and fragments one broadcast into multiple sessions in the UI.
- **Proposed fix:** Support a configurable 15-30s reconnect grace window that preserves the active `session_id` by filling missed 5s slots with explicit missing-modality masks (`has_image=false`, `has_chat=false`), opening a new `session_id` only after longer outages.
- **Activation trigger:** Production live capture shows frequent brief disconnects (< 30s) harming clip continuity.

### 2.7. Configurable Lookahead Horizon & Dual-SLA Visibility (`P2-2`)
- **Problem:** The fixed `+195s` lookahead optimizes boundary IoU (`0.81`) at the cost of `end_to_end_cut ~205-235s`, which is too slow for real-time flash-sale alerts under 30s.
- **Proposed fix:** Expose `AHEAD_FRAMES` per channel profile and explicitly surface dual SLAs in the API/UI: fast `seed_detected` notifications (~20-30s) vs. finalized `clip_cut` shorts (~210s).
- **Activation trigger:** Product requirement introduces near-instant flash-sale alerting alongside full-product clip cutting.

### 2.8. VLM Strict Schema Enforcement, Snapshot Cross-Check & DLQ Replay CLI (`P2-3`)
- **Problem:** Free-form VLM JSON outputs risk hallucinations on prices/names, and permanently failed `vlm_enrich` events in `livestream.pipeline.dlq` lack an automated replay workflow.
- **Proposed fix:**
  1. Enforce provider-level structured JSON schemas with Pydantic v2 validation and repair retries.
  2. Cross-check `product_name` and `price_text` against `active_shopping_snapshot_at_start`, tagging `source_evidence` (`vlm`, `shopping_event`, or `merged`).
  3. Add an operator CLI/endpoint for controlled replay of `stage="vlm_enrich"` DLQ items.
- **Activation trigger:** Production VLM error/hallucination rate or manual recovery workload justifies automated governance.

---

## 3. Activation Threshold Matrix

| Proposal | Local 15 GiB / SE363 | VPS (50-200 Channels) | Production (1,000+ Channels) |
| :--- | :---: | :---: | :---: |
| Windowed Parquet compaction + LRU | Deferred | Recommended (1-2 min) | Required (5 min / Iceberg) |
| Async DB sink + daily partitions | Deferred | Optional | Required |
| Isolated `reencode` pool + `clip_id` cut | Deferred | Recommended | Required |
| Centralized VLM/STT API Gateway | Deferred | Optional | Required |
| `720 px` keyframes + Laplacian filter | Deferred | Optional (quality check) | Recommended |
| 15-30s reconnect grace window | Deferred | Optional | Recommended |
| Configurable `AHEAD_FRAMES` + dual SLA | Deferred | Optional | Optional (product-driven) |
| VLM schema cross-check + DLQ replay | Deferred | Recommended | Required |
