# Execution Checklist: Zero-Edit FFmpeg Clip Cutting & Storage

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: FFmpeg Cutting Wrapper
- [ ] Implement pure FFmpeg command builder in `serving/cutter/ffmpeg_cut.py` supporting `stream_copy` and `accurate_reencode` fallback without any filter flags.
- [ ] Implement `ffprobe` actual-duration / keyframe-drift check against `CLIP_MAX_KEYFRAME_SNAP_SEC`.

## Phase 2: Kafka Consumer & Persistence
- [ ] Implement `serving/cutter/worker.py` consuming incremental `livestream.highlights.ready` batches (including empty `is_final_batch = true` sentinels).
- [ ] Support MinIO presigned URL HTTP `Range` input in `ffmpeg_cut.py` with per-job temp cache fallback and cleanup on `is_final_batch = true` + TTL sweeper.
- [ ] Upload extracted shorts to MinIO `clips/<job_id>/<highlight_id>.mp4` and clean temporary clip scratch files.
- [ ] Upsert `clips` rows, record `clip_cut` and `end_to_end` metrics in `pipeline_metrics`, transition `jobs.status = 'READY'` only after `is_final_batch = true` and `COUNT(clips) == total_highlights_emitted`, and publish incremental `livestream.clips.ready`.

## Phase 3: Tests & Verification
- [ ] Generate a synthetic multi-second test `.mp4` with FFmpeg in pytest and verify cut clip count, playability, and duration tolerance.
- [ ] Verify guardrail script confirms zero banned FFmpeg filter flags in `serving/cutter/`.
- [ ] Run `python3 scripts/check_guardrails.py` and `pytest`.
