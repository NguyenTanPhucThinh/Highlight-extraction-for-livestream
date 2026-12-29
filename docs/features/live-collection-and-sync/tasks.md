# Execution Checklist: Live Collection, Replay & 5s Synchronization

> **Specification:** [spec.md](./spec.md)
> **Status:** Implemented (Phase 2 of Refactor)

---

- [x] Implement `ChannelWatcher` with PostgreSQL `FOR UPDATE SKIP LOCKED` leasing, <= 5s hot-reload, and `COLLECTOR_MAX_CONCURRENT_CHANNELS`.
- [x] Port `TikTokLive` v7+ resilience (`add_listener`, `safe_teardown_client`, candidate fallback, rate-limit backoff, `DEVICE_BLOCKED` partial fallback) without importing `crawler/`.
- [x] Enforce reconnect -> new `session_id` rule and `timestamp_iso - recording.started_at` clock alignment.
- [x] Implement `RollingSegmentRecorder` (10s `.ts` + `ffprobe` bounds + 12s overlapped `.flac` + 5s frame tar with `IMAGES_PER_FRAME=1`).
- [x] Aggregate anonymous 5s chat counts (no PII) plus in-memory `active_shopping_snapshot` and emit `livestream.media.segments` keyed by `session_id:seg_bucket`.
- [x] Implement `LiveReplayRunner` (`1x`/`4x`/`max`) and remove obsolete `serving/ingest/`.
- [x] Add unit + FFmpeg integration tests (synthetic video, `DEVICE_BLOCKED` fallback, zero-PII Kafka check) and pass `check_guardrails.py` + `pytest`.
