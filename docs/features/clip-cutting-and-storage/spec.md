# Feature Specification: Zero-Edit FFmpeg Clip Cutting & Storage

> **Status:** Approved
> **Target Module:** `serving/cutter/`
> **Related Contracts:** [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`database-schema-contract.md`](../../contracts/database-schema-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md)

---

## 1. Goal & Scope

### Primary Goal
Consume `livestream.highlights.ready` events, extract each ranked highlight interval from the original recorded `video.mp4` into an independent `.mp4` short clip with zero visual or audio edits, upload clips to MinIO, persist `clips` records in PostgreSQL, and emit `livestream.clips.ready`.

### In-Scope
- [x] Kafka consumer subscribed to `livestream.highlights.ready`.
- [x] Zero-edit FFmpeg extraction (`-c copy -avoid_negative_ts make_zero -movflags +faststart`) with optional keyframe snap verification and filter-free re-encode fallback (`CLIP_MAX_KEYFRAME_SNAP_SEC`).
- [x] Upload cut shorts to MinIO `clips/<job_id>/<highlight_id>.mp4`.
- [x] Upsert `clips` rows, update `jobs.status = 'READY'`, log `clip_cut` latency to `pipeline_metrics`, and produce `livestream.clips.ready`.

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

    Kafka->>Cutter: Consume livestream.highlights.ready
    Cutter->>MinIO: Download or stream uploads/<job_id>/video.mp4
    loop For each highlight in highlights
        Cutter->>Cutter: ffmpeg -ss start -to end -c copy clip.mp4
        opt Keyframe drift > CLIP_MAX_KEYFRAME_SNAP_SEC
            Cutter->>Cutter: ffmpeg -ss start -to end -c:v libx264 -c:a aac clip.mp4
        end
        Cutter->>MinIO: Upload clips/<job_id>/<highlight_id>.mp4
        Cutter->>PG: Upsert clips row & record clip_cut metric
    end
    Cutter->>PG: UPDATE jobs SET status='READY', completed_at=NOW()
    Cutter->>Kafka: Produce livestream.clips.ready
```

---

## 3. Invariants & Edge Cases

- **Zero-Edit Guardrail:** Guardrail script rejects any FFmpeg filter arguments (`-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `scale`, `overlay`) inside `serving/cutter/`.
- **Timestamp Clamp:** Clamp `start_sec >= 0.0` and `end_sec <= video_duration_sec`; skip degenerate intervals `< 0.5s` after clamping.
- **Idempotent Clip Writes:** Reprocessing the same `highlight_id` overwrites the MinIO clip key and upserts the unique PostgreSQL `clips.highlight_id` row cleanly.
- **Temp Cleanup:** Delete temporary local video/clip scratch files in a `finally` block so container disk does not fill under high batch volume.

---

## 4. Acceptance Criteria (Gherkin)

```gherkin
Scenario: Cut 4 highlight shorts using stream copy
  Given a READY highlight batch with 4 intervals for a 1-hour video in MinIO
  When FFmpeg Clip Cutter processes livestream.highlights.ready
  Then 4 playable MP4 clips appear in MinIO clips/<job_id>/ without visual filters or re-encoding
  And jobs.status updates to READY and livestream.clips.ready is emitted
```
