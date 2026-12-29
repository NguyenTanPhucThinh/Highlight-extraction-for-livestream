# Delivery Plan & Refactor Roadmap (v2.0 3-Pipeline Architecture)

> **Layer:** Master Specifications
> **Branch:** `refactor/live-multimodal-pipeline`
> **Purpose:** Phased implementation sequence for refactoring `serving/` onto the finalized ADR-009, ADR-010, and ADR-011 architecture

---

## Phase 0: Documentation, ADRs & SSoT Contract Lock (Current Branch)
- [x] Create dedicated Git branch `refactor/live-multimodal-pipeline`.
- [x] Supersede ADR-002, ADR-004, ADR-007, and ADR-008; publish ADR-009 (Live + Replay, `SKIP LOCKED`, `IMAGES_PER_FRAME=1`, anon chat counts), ADR-010 (4-Tier / 3-Pipeline, `O(1)` Expansion `HUONG_DAN.md`, Async VLM), and ADR-011 (Spark RocksDB + MinIO Feature Store + PostgreSQL `SKIP LOCKED`).
- [x] Update `VISION.md`, `AGENTS.md`, `README.md`, `serving/README.md`, `docs/README.md`, Layer 1 Foundations, Layer 2 Contracts, Master Specs, Layer 3 Feature Specs/Checklists, UI/UX Specs, and Layer 5 Runbooks.
- [x] Verify `scripts/test_check_guardrails.py` and `scripts/check_guardrails.py` pass with 0 violations and zero stale draft tokens.

## Phase 1: Guardrails, Environment, Shared Contracts & Database Schema
- [x] Update `scripts/check_guardrails.py` and `scripts/test_check_guardrails.py` for v2 topics (`livestream.media.segments`, `livestream.frames.ready`, `livestream.highlights.seeds`, `livestream.clips.cut`) and banned frame/vector fields (`frame_bytes`, `base64_frame`, `image_vector_bytes`).
- [x] Update `.env.example` (collector, replay, `IMAGES_PER_FRAME=1`, STT filter, `HIGHLIGHT_SEED_THRESHOLD`, `HIGHLIGHT_RUN_*`, `SEGMENT_JOIN_TIMEOUT_SEC=30`, `CLIP_MAX_KEYFRAME_SNAP_SEC=3.5`, `VLM_PROVIDER`).
- [x] Refactor `serving/common/` (`config.py`, `events.py`, `storage.py`, `inference.py`, `stt.py`, `db.py`, `kafka.py`) matching Layer 2 v2.0 contracts.
- [x] Replace `serving/db/schema.sql` with the 8-table canonical DDL (`channels` with lease columns, `sessions`, `media_segments`, `timeline_frames_5s`, `highlight_seeds`, `highlights`, `clips` with `cut_status`/`cut_error` + VLM fields, `pipeline_metrics` with 10 stages).
- [x] Pass `tests/test_common_contracts.py` and `scripts/check_guardrails.py`.

## Phase 2: Auto-Monitored Live Collector & Live Replay (`serving/collector/`)
- [x] Implement `ChannelWatcher` with PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` leasing, <= 5s hot-reload, and `TikTokLive` v7+ resilience (`add_listener`, `safe_teardown_client`, rate-limit backoff, `DEVICE_BLOCKED` partial fallback).
- [x] Implement `RollingSegmentRecorder` (`-c copy -f segment -segment_time 10`, `ffprobe` bounds, `timestamp_iso - recording.started_at` clock sync, reconnect -> new session, 12s overlapped `.flac`, 5s frame tar with `IMAGES_PER_FRAME=1`).
- [x] Aggregate anonymous 5s chat counts (no user PII) plus in-memory `active_shopping_snapshot` and emit `livestream.media.segments` (key `session_id:seg_bucket`).
- [x] Implement `LiveReplayRunner` (`1x`/`4x`/`max` speed).
- [x] Remove obsolete `serving/ingest/` and pass collector unit + FFmpeg integration tests.

## Phase 3: STT Hallucination Filter, `/v1/encode`, `/v1/model2/predict` & `/v1/expand`
- [x] Implement shared STT Hallucination Filter inside `serving/stt/` and keep `STTProvider` aligned with `training/`.
- [x] Implement `serving/model_service/` endpoints: `GET /health`, `POST /v1/encode` (SigLIP `float16[768]` Parquet writer + mock), `POST /v1/model2/predict` (batched causal 5s detector with missing-modality flags + mock), and `POST /v1/expand` (shared `HUONG_DAN.md` math using `O(1)` running stats, `total_frames`, pruned local-vocab `running_df_counts`, `expansion_head.json` validation, and `[-60s, +120s]` fallback).
- [x] Pass `tests/test_stt_and_model_service.py` including `HUONG_DAN.md` simulated test cases and `O(1)` vs. full-history numerical equivalence test.

## Phase 4: Spark Stateless Fan-Out & Stateful Pipeline 1 + 2 (`serving/spark/`)
- [x] Consume `livestream.media.segments` (`session_id:seg_bucket`) for stateless STT + `/v1/encode` -> `livestream.frames.ready` (`session_id`, carrying `segment_metadata` on both modalities and `"DEGRADED"` tombstones on DLQ).
- [x] Implement RocksDB-backed `applyInPandasWithState` keyed by `session_id` storing online z-score stats, `img_sum[768]`, `img_count`, `df_count`, `open_run`, `pending_seeds`, `last_emitted_end_sec`, and bounded ring buffer (`earliest_active - 35`).
- [x] Wire `model2` + stateful `group_runs(gap=2, shortest=3, longest=12)` picking last frame -> `livestream.highlights.seeds`.
- [x] Wire `+195s` lookahead gate (exact `frame == seed + 37` snapshot, `SEGMENT_JOIN_TIMEOUT_SEC=30` safety net) -> `/v1/expand` (with `total_frames` + pruned local-vocab `running_df_counts`) -> chronological `finish(20..300s)` (excluding `DROPPED_SHORT`/`SKIPPED_COVERED` from `total_highlights_emitted`) -> `livestream.highlights.ready` (with covering `.ts` `segment_uris`, `active_shopping_snapshot_at_start`, and final sentinel).
- [x] Pass `tests/test_spark_stream_logic.py` (including out-of-order segments, checkpoint replay, and `group_runs` streaming vs. batch equivalence).

## Phase 5: Zero-Edit Cutter & Async Pipeline 3 VLM Worker (`serving/cutter/`, `serving/vlm_worker/`)
- [x] Refactor `serving/cutter/` for multi-segment FFmpeg `concat` `-c copy` (filter-free re-encode fallback when drift > `CLIP_MAX_KEYFRAME_SNAP_SEC=3.5`) -> `clips` (`cut_status='READY'`, `vlm_status='PENDING'`; idempotent `cut_status='FAILED'` upsert on permanent failure) -> `livestream.clips.cut` (key `clip_id`, carrying `active_shopping_snapshot_at_start`).
- [x] Implement `serving/vlm_worker/` consuming `livestream.clips.cut`: SigLIP-guided 4-6 keyframe sampling, Python `tarfile` JPEG extraction, pluggable `VLMProvider` (`mock`/`gemini`/`openai_compatible`) with per-replica token bucket + `Retry-After` backoff + Kafka `consumer.pause()`/`resume()`, transcript + `active_shopping_snapshot_at_start` + in-clip `OecLiveShoppingEvent` snapshots -> `product.jpg` + `clips` update (`vlm_status='READY'|'FAILED'`) -> `livestream.clips.ready`.
- [x] Pass `tests/test_clip_cutter.py`, VLM worker tests, and zero-edit guardrails.

> **Deferred Large-Scale Proposals:** Production-scale ideas beyond the local 15 GiB / SE363 baseline (windowed Parquet compaction, async DB sink, isolated re-encode pool, API gateway, `720 px` Laplacian sampling, reconnect grace window, dual SLA, VLM schema cross-check/DLQ replay) are preserved separately in [`future-scale-out-proposals.md`](future-scale-out-proposals.md).

## Phase 6: FastAPI, React/Vite Dashboard, Docker Compose & SE363 Benchmarks
- [x] Refactor `serving/api/` (channels, sessions, replay, stop/delete, 2-phase SSE `clip_cut`/`clip_enriched`, clip range stream/download, product-image, 10-stage telemetry).
- [x] Refactor `serving/web/` (Watchlist + Live Replay on `/`, 5s timeline + seeds + 2-phase clip/VLM product-price cards on `/sessions/:sessionId`, 10-stage telemetry on `/telemetry`).
- [x] Update `serving/docker-compose.yml` (replace `ingest` with `collector` + `vlm-worker`, ~8.0-8.5 GiB laptop cap), `scripts/e2e_docker_smoke.py`, and run full verification (`pytest`, `npm run typecheck/lint/test`, `check_guardrails.py`, Docker smoke).
- [ ] Execute SE363 benchmarks (`B1`-`B4` + long-session `O(1)` memory check) per `docs/runbooks/se363-benchmark-runbook.md`.
