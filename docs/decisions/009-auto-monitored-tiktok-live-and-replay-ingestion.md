# ADR-009: Auto-Monitored TikTok Live Capture and Live Replay Ingestion

> **Status:** Accepted
> **Date:** 2026-12-28 (Updated 2026-12-29)
> **Supersedes:** [ADR-002](002-recorded-multi-video-parallel-ingest.md), [ADR-008](008-presigned-s3-direct-upload-control-plane.md), and the upload-triggered framing of [ADR-007](007-incremental-mid-video-highlight-emission-and-cutting.md)

---

## 1. Context

The product direction shifted from manually uploaded recorded MP4 files to automated monitoring of designated TikTok e-commerce channels.
Operators want the system to detect when a watched channel goes live, capture video, audio, chat, and shopping events continuously, and emit highlight clips in near-real-time without waiting for the broadcast to end or manually uploading multi-gigabyte recordings.

Empirical findings from the team's TikTok live data also identified three critical ingestion constraints:
- Raw `elapsed_sec` values can drift by 2.6-2.9 seconds relative to recorded video time, so event synchronization must use `timestamp_iso - recording.started_at`.
- Running SigLIP image encoding on CPU takes roughly 0.6 seconds per image, so defaulting to 1 representative image per 5-second frame (`IMAGES_PER_FRAME=1`) keeps per-channel CPU feasible on a 15 GiB laptop while staying aligned with Pipeline 2 (`images_per_frame = 1`).
- Kafka chat payloads must carry anonymous per-5-second-frame counters only (no usernames or viewer IDs).

At the same time, TikTok Live imposes operational risks such as `DEVICE_BLOCKED` WebSocket rejections, `SignatureRateLimitError` throttling, age-restricted rooms, and the possibility that no watched channel is live during CI runs, SE363 benchmarks, or live course defenses.

## 2. Decision

1. **Replace `serving/ingest/` with `serving/collector/`:**
   - Run a `ChannelWatcher` worker pool that polls enabled channels from PostgreSQL `channels` and hot-reloads watchlist changes within 5 seconds.
   - Coordinate multiple collector replicas using PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` with `lease_owner` and `lease_expires_at` columns (keeping coordination inside PostgreSQL per [ADR-011](011-spark-state-and-minio-feature-store-over-redis.md)).
   - Adopt proven `TikTokLive` v7+ reliability patterns: direct `add_listener()` registration, `safe_teardown_client()` (`disconnect(close_client=False)` plus `web.close()`), stream candidate ordering (`live_core_sdk_data` -> `flv` -> `hls`), exponential backoff for `SignatureRateLimitError` and `AgeRestrictedError`, and continuing video/audio capture as `PARTIAL` when WebSocket disconnects with `DEVICE_BLOCKED`.
   - Open a **new session** whenever a disconnected livestream reconnects so 5-second frame indices (`[5k, 5k+5)`) remain contiguous and gapless within each session.
   - Keep `serving/collector/` decoupled from the offline `crawler/` folder in this repository (zero cross-boundary imports).

2. **Add First-Class Live Replay Mode:**
   - Provide `POST /api/v1/sessions/replay` and a CLI runner that replays a previously recorded `video.mp4` and optional `events.jsonl` at configurable speed (`1x`, `4x`, or `max`).
   - Emit the exact same rolling segment layout and Kafka `livestream.media.segments` events as live capture so downstream Spark, feature extraction, model serving, cutting, VLM, API, and UI code paths remain identical.

3. **Rolling 10-Second MPEG-TS Segments with Bundled 5-Second Frame Assets:**
   - Record incoming streams using FFmpeg `-c copy -f segment -segment_time 10` into `seg_XXXXX.ts` files instead of buffering one monolithic MP4 until stream end.
   - Lock session clock `recording.started_at` at video stream start and align events via `timestamp_iso - recording.started_at`.
   - Inspect every closed `.ts` segment with `ffprobe` to record exact `actual_start_sec` and `actual_end_sec`, preventing cumulative timestamp drift across 2-to-4-hour broadcasts.
   - For each closed segment, upload one compact bundle to MinIO:
     - `segments/seg_XXXXX.ts` (original video and audio copy)
     - `audio/seg_XXXXX.flac` (16 kHz mono FLAC with `AUDIO_OVERLAP_SEC=2.0` left overlap for Vietnamese STT context)
     - `frames/seg_XXXXX_frames.tar` (JPEG frames aligned to fixed 5-second frames `frame_XXXXXX.jpg`, default `IMAGES_PER_FRAME=1`, ~480 px width)
     - `events/seg_XXXXX.jsonl` (deduplicated by `msg_id`, aligned to `recording.started_at`, retained in MinIO for post-clip VLM shopping context such as `OecLiveShoppingEvent`)
   - Publish Claim-Check `livestream.media.segments` keyed by `session_id:seg_bucket` for maximum horizontal fan-out in downstream stateless feature extraction, carrying **anonymous per-5s-frame chat/interaction counts only** (zero viewer usernames or user IDs in Kafka).

4. **Canonical 5-Second Fixed Frame (`FRAME_SEC = 5`):**
   - Discretize every session into consecutive, non-overlapping 5-second frames `frame_index = k` covering `[5k, 5k+5)`.
   - Both Pipeline 1 (`model2`), Pipeline 2 (`/v1/expand`), and Pipeline 3 (`serving/vlm_worker/` keyframe selection) share the exact same 5-second frame index and single-pass SigLIP embeddings stored in MinIO Parquet.

## 3. Alternatives Considered

- **Retain manual presigned video upload (ADR-008) alongside live capture:** Rejected to keep the refactor clean, avoid dual schemas (`jobs` vs. `sessions`), and align directly with automated channel monitoring.
- **1-second base units with sliding 5-second windows (stride 1s):** Rejected after real SigLIP CPU benchmarks (~0.6 s/image) showed 5x redundant encoding would saturate a 4-core laptop even on 1-2 channels; fixed 5-second frames match `model2` and `HUONG_DAN.md` directly.
- **Send raw comments or viewer usernames through Kafka:** Rejected for privacy hygiene and payload minimalism; Kafka carries anonymous 5-second frame counts only.
- **Reconnect into the same session:** Rejected because stream interruptions create variable gaps that corrupt contiguous 5-second frame numbering and sliding history windows.

## 4. Consequences

- **Positive:** Automated channel-to-clip operation, near-real-time cutting while live, exact clock synchronization (`timestamp_iso - recording.started_at`), privacy-clean Kafka chat counts, multi-replica collector scaling via PostgreSQL `SKIP LOCKED`, and deterministic offline testing via Live Replay.
- **Trade-offs:** Requires optional EulerStream `SIGN_API_KEY` or TikTok session cookies in `.env` for reliable high-frequency monitoring, and produces a new `session_id` on mid-broadcast disconnects.
