# Execution Checklist: Ingest & Overlapping Audio Chunking

> **Specification:** [spec.md](./spec.md)
> **Status:** Not Started

---

## Phase 1: Contracts & Math
- [ ] Implement Pydantic models for `VideoUploadedEvent` and `AudioChunkEvent` in `serving/common/events.py`.
- [ ] Implement pure chunk-window generator function `plan_audio_chunks(duration_sec, chunk_sec, overlap_sec)` matching `video-chunking-and-cutting.md`.

## Phase 2: MinIO & FFmpeg Splitter
- [ ] Implement presigned upload control-plane endpoints (`POST /api/v1/uploads/init`, `POST /api/v1/uploads/{job_id}/complete` with `MINIO_PUBLIC_ENDPOINT` signing and MinIO `HEAD` verification) in `serving/api/routes/uploads.py`, plus MinIO bucket CORS initialization.
- [ ] Implement `serving/ingest/splitter.py` using `ffprobe` + FFmpeg `-ar 16000 -ac 1 -c:a flac`.
- [ ] Record `ingest_chunk` latency in `pipeline_metrics` and emit `livestream.audio.chunks`.

## Phase 3: Tests & Verification
- [ ] Unit test `plan_audio_chunks` edge cases (`duration < chunk_sec`, trailing `< 1.0s` tail, exact multiples).
- [ ] Integration test `init -> direct MinIO PUT -> complete -> Kafka livestream.video.uploaded` emission (including missing-object 404 and idempotent repeat `complete` cases) with mock Kafka or Testcontainers.
- [ ] Run `python3 scripts/check_guardrails.py` and `pytest`.
