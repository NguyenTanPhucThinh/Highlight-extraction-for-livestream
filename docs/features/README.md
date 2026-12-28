# Layer 3 - Feature Specifications & Execution Checklists

Each runtime module under `serving/` maps to a dedicated feature directory containing `spec.md` and `tasks.md` aligned with the finalized v2.0 4-tier / 3-pipeline architecture (ADR-009, ADR-010, ADR-011).

- [`_template/`](_template): Standard specification and task checklist templates.
- [`live-collection-and-sync/`](live-collection-and-sync/spec.md): TikTok channel watcher (PostgreSQL `SKIP LOCKED`), Live Replay, rolling 10s segments, `timestamp_iso - recording.started_at` sync, 5s frame tars (`IMAGES_PER_FRAME=1`), and anonymous 5s chat counts.
- [`stt-and-model-serving/`](stt-and-model-serving/spec.md): `STTProvider` + shared hallucination filter, `/v1/encode` (SigLIP `float16[768]`), `/v1/model2/predict`, `/v1/expand` (`O(1)` 6-feature `expansion_head.json`), and `VLMProvider`.
- [`spark-streaming-pipeline/`](spark-streaming-pipeline/spec.md): Tier 0B stateless fan-out (`session_id:seg_bucket`) + stateful RocksDB Pipeline 1 (`model2`, `group_runs` last-frame seed) & Pipeline 2 (`O(1)` running stats, `+195s` lookahead, `finish()`).
- [`clip-cutting-and-storage/`](clip-cutting-and-storage/spec.md): Zero-edit FFmpeg `concat` cutter (`livestream.clips.cut`) + async `serving/vlm_worker/` (SigLIP keyframe sampling, `tarfile` JPEG extraction, `livestream.clips.ready`).
- [`web-dashboard-and-telemetry/`](web-dashboard-and-telemetry/spec.md): Channel watchlist, Live Replay, 5s timeline, 2-phase clip + VLM product/price cards, and 10-stage SE363 telemetry.
