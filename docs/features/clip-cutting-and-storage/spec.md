# Feature Specification: Zero-Edit FFmpeg Clip Cutting & Storage

> **Status:** Approved
> **Target Module:** `serving/cutter/`
> **Related Contracts:** [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`database-schema-contract.md`](../../contracts/database-schema-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md)

---

## 1. Goal & Scope

### Primary Goal
Consume incremental `livestream.highlights.ready` batches mid-video, extract each finalized highlight interval from the original recorded `video.mp4` into an independent `.mp4` short clip with zero visual or audio edits, upload clips to MinIO, persist `clips` records in PostgreSQL, transition `jobs.status = 'READY'` only after the final batch completes, and emit incremental `livestream.clips.ready` updates.

### In-Scope
- [x] Kafka consumer subscribed to `livestream.highlights.ready` keyed by `job_id` (preserving per-job `batch_seq` order).
- [x] Zero-edit FFmpeg extraction (`-c copy -avoid_negative_ts make_zero -movflags +faststart`) via MinIO presigned HTTP `Range` URL (with per-job cached file fallback) and filter-free re-encode fallback (`CLIP_MAX_KEYFRAME_SNAP_SEC`).
- [x] Upload cut shorts to MinIO `clips/<job_id>/<highlight_id>.mp4`.
- [x] Upsert `clips` rows, update `jobs.status = 'READY'` only when `is_final_batch = true` and `COUNT(clips) == total_highlights_emitted`, log `clip_cut` and `end_to_end` metrics to `pipeline_metrics`, and produce incremental `livestream.clips.ready` events.

### Out-of-Scope
- Subtitles, overlays, cropping, aspect-ratio conversion, transitions, or audio normalization.

---

## 2. Data & Control Flow

```mermaid
sequenceDiagram
    autonumber
    participant Kafka as Kafka (highlights.ready)
    participant Cutter as FFmpeg Clip Cutter Worker
    participant MinIO as MinIO (uploads/ & clips/)
    participant PG as PostgreSQL

    Kafka->>Cutter: Consume livestream.highlights.ready (batch_seq, is_final_batch)
    opt highlights non-empty
        Cutter->>MinIO: Obtain presigned Range URL (or cached video.mp4)
        loop For each highlight in highlights
            Cutter->>Cutter: ffmpeg -ss start -to end -c copy clip.mp4
            opt Keyframe drift > CLIP_MAX_KEYFRAME_SNAP_SEC
                Cutter->>Cutter: ffmpeg -ss start -to end -c:v libx264 -c:a aac clip.mp4
            end
            Cutter->>MinIO: Upload clips/<job_id>/<highlight_id>.mp4
            Cutter->>PG: Upsert clips row & record clip_cut metric
        end
    end
    alt is_final_batch == true
        Cutter->>PG: Verify COUNT(clips) == total_highlights_emitted
        Cutter->>PG: UPDATE jobs SET status='READY', completed_at=NOW() WHERE status <> 'FAILED'
        Cutter->>Cutter: Remove per-job temp video cache if present
        Cutter->>Kafka: Produce livestream.clips.ready (is_final_batch=true, status=READY)
    else is_final_batch == false
        Cutter->>Kafka: Produce livestream.clips.ready (is_final_batch=false, status=STREAMING)
    end
```

---

## 3. Invariants & Edge Cases

- **Zero-Edit Guardrail:** Guardrail script rejects any FFmpeg filter arguments (`-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `scale`, `overlay`) inside `serving/cutter/`.
- **Single-Owner `READY` Transition:** Mid-video batches (`is_final_batch = false`) keep `jobs.status = 'STREAMING'` and never set `completed_at`.
  Only `is_final_batch = true` transitions `jobs.status = 'READY'` after verifying `COUNT(clips WHERE job_id = $1) == total_highlights_emitted`.
- **Empty Final Sentinel:** When `is_final_batch = true` arrives with `highlights = []` (zero-highlight video or empty tail), skip video access/FFmpeg and directly finalize `jobs.status = 'READY'`, log `end_to_end`, and emit `livestream.clips.ready`.
- **Timestamp Clamp:** Clamp `start_sec >= 0.0` and `end_sec <= video_duration_sec`; skip degenerate intervals `< 0.5s` after clamping.
- **Idempotent Clip Writes:** Reprocessing the same deterministic UUIDv5 `highlight_id` overwrites the MinIO clip key and upserts the unique PostgreSQL `clips.highlight_id` row cleanly.
- **Range Input & Temp Cache Cleanup:** Prefer presigned MinIO URL HTTP `Range` reads across mid-video batches; when fallback local caching (`/tmp/cutter/<job_id>/video.mp4`) is used, reuse across batches, clean up on `is_final_batch = true` in a `finally` block, and run a container TTL/LRU sweeper for crash recovery.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Cut mid-video highlight batch while job stays STREAMING
  Given an active job in STREAMING status with its video.mp4 in MinIO
  When FFmpeg Clip Cutter processes a livestream.highlights.ready batch with is_final_batch = false and 2 intervals
  Then 2 playable MP4 clips appear in MinIO clips/<job_id>/ without visual filters or re-encoding
  And jobs.status remains STREAMING while livestream.clips.ready emits is_final_batch = false and clip_count = 2

Scenario: Finalize job to READY after final highlight batch
  Given 2 clips already cut for a job and a final batch with is_final_batch = true and 2 more intervals
  When FFmpeg Clip Cutter processes the final batch
  Then all 4 clips exist in MinIO clips/<job_id>/ and PostgreSQL clips
  And jobs.status updates to READY and livestream.clips.ready emits is_final_batch = true and status = READY
```
