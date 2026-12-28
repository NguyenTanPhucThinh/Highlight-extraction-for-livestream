# Coding Conventions & Guardrails

> **Layer:** Layer 1 - Foundations
> **Enforcement:** Mandatory for all engineers working on `serving/` and shared contracts

---

## 1. Architectural Invariants

1. **Claim-Check Media & Vector Rule:**
   - Never serialize raw video bytes, `.ts` segments, raw PCM/FLAC audio, JPEG frames, `image_vector` arrays, or base64 media payloads inside Kafka messages.
   - Store media and vector Parquet blobs in MinIO and pass only metadata, anonymous 5-second counts, and `s3://` URIs in Kafka events.

2. **Privacy-Clean Chat Counters in Kafka:**
   - Never publish TikTok viewer usernames, nicknames, or user IDs into Kafka topics.
   - Publish aggregated anonymous counts per 5-second frame only.

3. **Zero-Edit Clip Cutting & Filter-Free Thumbnails:**
   - `serving/cutter/` must extract clips strictly without visual or audio filters (`-vf`, `-af`, `-filter_complex`, `drawtext`, `subtitles=`, `crop=`, `scale=`, `overlay=`, `setpts=`, `loudnorm`).
   - Use FFmpeg `concat` demuxer with `-c copy -avoid_negative_ts make_zero -movflags +faststart` by default, and filter-free plain re-encode (`libx264`/`aac`) only when keyframe drift exceeds `CLIP_MAX_KEYFRAME_SNAP_SEC`.
   - Extract keyframe and product thumbnail JPEGs directly from `seg_XXXXX_frames.tar` using Python `tarfile` (zero FFmpeg filter usage).

4. **Checkpoint-Consistent Stateful Discipline (ADR-011):**
   - Keep mutable streaming counters (`img_sum`, `img_count`, `df_count`, `open_run`, `pending_seeds`) inside Spark checkpointed RocksDB state; never treat an external cache as the primary store for mutable streaming counters.
   - Coordinate multi-replica collectors via PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` leasing.

5. **Provider & Boundary Isolation:**
   - Only `serving/stt/providers/` may import commercial STT vendor SDKs (`deepgram`, `assemblyai`, `google.cloud.speech`, `azure.cognitiveservices.speech`).
   - Only `serving/vlm_worker/providers/` may import external VLM SDKs.
   - Never import `training/`, `crawler/`, or `labeling/` internals inside `serving/`.
   - Share the exact reference math (`group_runs`, `frame_words`, `relevance`, `expand`, `finish`) between `training/` and `serving/` without drifting copies.
   - Apply the shared STT Hallucination Filter consistently between `training/` and `serving/` so session TF-IDF distributions stay aligned.

6. **Secret & Data Hygiene:**
   - Never commit `.env`, API keys (`DEEPGRAM_API_KEY`, `SIGN_API_KEY`, `VLM_API_KEY`), TikTok cookies (`TIKTOK_SESSIONID`), raw media, Parquet vectors, or real streamer/shop identifiers.
   - Use opaque lowercase UUIDs for `<session_id>`, `<highlight_id>`, and `<clip_id>` in MinIO keys.

---

## 2. Directory & Code Style Standards

### Python (`serving/collector/`, `serving/stt/`, `serving/model_service/`, `serving/spark/`, `serving/cutter/`, `serving/vlm_worker/`, `serving/api/`, `serving/common/`)
- **Python Version:** 3.11+ with Pydantic v2 DTOs at every service, Kafka, STT, VLM, and HTTP boundary.
- **Formatting:** 4-space indentation, UTF-8, LF line endings (`.editorconfig`), docstrings on public classes/functions.
- **Idempotency:** All consumers and Spark sinks tolerate replay without creating duplicate rows or retracting already-emitted clips.

### Frontend (`serving/web/`)
- **Stack:** React 19 + Vite + TypeScript (strict) + Tailwind CSS + shadcn/ui + Recharts.
- **Modules:** Organize features under `src/features/` (`channels`, `sessions`, `clips`, `telemetry`) and primitives under `src/shared/ui/`.
- **Complexity:** Keep page components under 300 lines; validate all REST/SSE payloads against typed schemas.

### Markdown Documentation
- Avoid em dashes (`U+2014`); use plain hyphens (`-`).
- Write one complete sentence per physical line in prose paragraphs.
- Keep relative Markdown links valid (`scripts/check_guardrails.py` enforces this).

---

## 3. Mandatory Verification Checklist (DoD)

```bash
python3 -m unittest scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py
```

During and after the v2 code refactor phases, also require:

```bash
pytest
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
```
