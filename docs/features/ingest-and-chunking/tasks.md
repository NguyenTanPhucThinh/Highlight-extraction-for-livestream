# Execution Checklist: Ingest & Overlapping Audio Chunking

> **Specification:** [spec.md](./spec.md)
> **Status:** Completed

---

## Phase 1: Contracts & Math
- [x] Reuse Pydantic models for `VideoUploadedEvent` and `AudioChunkEvent` from `serving/common/events.py`.
- [x] Implement pure chunk-window generator function `plan_audio_chunks(duration_sec, chunk_sec, overlap_sec)` matching `video-chunking-and-cutting.md`.

## Phase 2: MinIO & FFmpeg Splitter
- [x] Implement presigned upload control-plane endpoints (`POST /api/v1/uploads/init`, `POST /api/v1/uploads/{job_id}/complete` with `MINIO_PUBLIC_ENDPOINT` signing and MinIO `HEAD` verification) in `serving/api/routes/uploads.py`, using existing MinIO CORS initialization.
- [x] Implement `serving/ingest/splitter.py` using `ffprobe` + FFmpeg `-ar 16000 -ac 1 -c:a flac`.
- [x] Record `ingest_chunk` latency in `pipeline_metrics` and emit `livestream.audio.chunks`.

## Phase 3: Tests & Verification
- [x] Unit test `plan_audio_chunks` edge cases (`duration < chunk_sec`, trailing `< 1.0s` tail, exact multiples).
- [x] Integration test `init -> direct PUT -> complete -> Kafka livestream.video.uploaded` with real presigning and local object store and Kafka fakes, including missing-object 404 and idempotent repeat `complete` cases.
- [x] Run `python3 scripts/check_guardrails.py` and `pytest`.
