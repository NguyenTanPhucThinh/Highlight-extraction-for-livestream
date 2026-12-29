# Feature Specification: Live Collection, Replay & 5s Synchronization (Tier 0A)

> **Status:** Approved Target Spec (Pending Code Refactor - Phase 2)
> **Target Module:** `serving/collector/`
> **Related Contracts:** [`storage-layout-contract.md`](../../contracts/storage-layout-contract.md), [`kafka-events-contract.md`](../../contracts/kafka-events-contract.md), [`database-schema-contract.md`](../../contracts/database-schema-contract.md), [`video-chunking-and-cutting.md`](../../specs/video-chunking-and-cutting.md)

---

## 1. Goal & Scope

Replace manual uploads with an automated `serving/collector/` service monitoring watched TikTok channels (scalable across replicas via PostgreSQL `SKIP LOCKED` leasing), plus deterministic Live Replay for CI, benchmarks, and reliable demos.

### In-Scope
- [ ] `ChannelWatcher` polling PostgreSQL `channels` (<= 5s hot-reload) with `lease_owner`/`lease_expires_at` (`FOR UPDATE SKIP LOCKED`).
- [ ] `TikTokLive` v7+ resilience (`add_listener`, `safe_teardown_client`, `live_core_sdk_data -> flv -> hls`, rate-limit/age-restriction backoff, `DEVICE_BLOCKED` partial fallback).
- [ ] Reconnect rule: open a **new `session_id`** on reconnect so 5-second frame indices stay gapless.
- [ ] `RollingSegmentRecorder`: FFmpeg `-c copy -f segment -segment_time 10`, `ffprobe` exact bounds, `timestamp_iso - recording.started_at` clock sync (fixing 2.6-2.9s drift), 12s overlapped 16 kHz mono `.flac`, and 5s frame tar (`IMAGES_PER_FRAME=1`, `frame_XXXXXX.jpg`, ~480 px width).
- [ ] Anonymous per-5s-frame chat/interaction counts plus in-memory `active_shopping_snapshot` (latest pinned `OecLiveShoppingEvent`) in `livestream.media.segments` (keyed by `session_id:seg_bucket`, zero viewer PII); raw `events/seg_XXXXX.jsonl` kept in MinIO for Pipeline 3 VLM shopping context.
- [ ] `LiveReplayRunner` (`video.mp4` + optional `events.jsonl` at `1x`, `4x`, or `max`).

### Out-of-Scope
- Importing offline `crawler/` code.
- STT, SigLIP encoding, `model2`, expansion, or VLM calls.

---

## 2. Data & Control Flow

```mermaid
sequenceDiagram
    autonumber
    participant PG as PostgreSQL (channels/sessions)
    participant TT as TikTok LIVE / Replay
    participant Col as Collector Replica
    participant MinIO as MinIO (sessions/)
    participant Kafka as Kafka (media.segments)

    Col->>PG: Claim enabled channels (FOR UPDATE SKIP LOCKED)
    TT-->>Col: Stream URL + Webcast events (or Replay fixture)
    Col->>PG: Create session (RECORDING) & lock recording.started_at
    loop Every closed 10s rolling segment
        Col->>Col: ffprobe bounds + sync via timestamp_iso - started_at
        Col->>Col: Extract 12s .flac + 5s frame tar (1 img/5s) + anon 5s counts
        Col->>MinIO: PUT seg_XXXXX.{ts,flac,jsonl} + _frames.tar
        Col->>PG: Upsert media_segments & set session STREAMING
        Col->>Kafka: Emit media.segments (key = session_id:seg_bucket)
    end
```

---

## 3. Invariants & Acceptance Criteria

- **Privacy-Clean Kafka:** No usernames or viewer IDs ever enter `livestream.media.segments`.
- **Gapless 5s Frames:** Disconnecting and reconnecting always starts a new `session_id`.
- **Clock Sync Accuracy:** All events align via `timestamp_iso - recording.started_at`, never raw drifting `elapsed_sec`.
- **`DEVICE_BLOCKED` Degradation:** Video/audio capture continues as `ws_status = 'DEGRADED'` with `has_chat = false`.
- **Concurrency Cap:** Enforce `COLLECTOR_MAX_CONCURRENT_CHANNELS` (default `2` on 15 GiB laptop).
