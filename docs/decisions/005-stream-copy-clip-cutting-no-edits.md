# ADR-005: Zero-Edit FFmpeg Stream-Copy Clip Cutting with Accurate-Seek Fallback

> **Status:** Accepted
> **Date:** 2026-12-06

---

## 1. Context

The system requirement explicitly states "only cutting without any further edit".
Re-encoding every highlight clip with `libx264` on a 4-core i3 CPU bottlenecks throughput when cutting dozens of shorts across parallel videos.
However, pure `-c copy` cutting snaps start times to the nearest preceding keyframe (GOP boundary), which can occasionally shift a boundary by more than 2 seconds on HLS-recorded TikTok `.mp4` streams.

## 2. Decision

- Default `CLIP_CUT_MODE=stream_copy`: run `ffmpeg -ss <start> -to <end> -i video.mp4 -c copy -avoid_negative_ts make_zero -movflags +faststart`.
- Optionally enable `stream_copy_with_fallback` so `ffprobe` verifies keyframe snap drift against `CLIP_MAX_KEYFRAME_SNAP_SEC` (default `2.0s`) and falls back to plain codec re-encode (`-c:v libx264 -preset veryfast -crf 20 -c:a aac`) without any filters when drift exceeds tolerance.
- Enforce a guardrail banning all FFmpeg visual/audio edit filters (`-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `scale`, `overlay`).

## 3. Alternatives Considered

- **Always re-encoding every clip:** Consumes excessive CPU under multi-video concurrency on a laptop.
- **Unchecked `-c copy` only:** Risks cutting 3-5 seconds early if a stream has sparse keyframes.

## 4. Consequences

- **Positive:** Near-instant clip generation (~0.2s per short) in common cases while guaranteeing bounded boundary accuracy and zero post-edits.
- **Trade-offs:** Fallback mode adds one lightweight `ffprobe` inspection and occasional CPU re-encode when GOP intervals are unusually large.
