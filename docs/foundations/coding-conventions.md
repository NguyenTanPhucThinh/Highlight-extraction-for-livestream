# Coding Conventions & Guardrails

> **Layer:** Layer 1 - Foundations
> **Enforcement:** Mandatory for all engineers working on `serving/` and shared contracts

---

## 1. Architectural Invariants

1. **Claim-Check Media Rule:**
   - Never serialize raw video bytes, raw PCM/FLAC audio buffers, or base64 media payloads inside Kafka messages.
   - Store media blobs in MinIO and pass only metadata plus `s3://` or object key URIs in Kafka events.

2. **Zero-Edit Clip Cutting Rule:**
   - The clip cutter (`serving/cutter/`) must extract highlight clips without visual or audio transformations.
   - Never apply FFmpeg filters (`-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `scale`, `overlay`, `loudnorm`).
   - Use `-c copy -movflags +faststart` by default, and use accurate-seek plain re-encode (`-c:v libx264 -c:a aac`) strictly as a boundary accuracy fallback when keyframe snap exceeds `CLIP_MAX_KEYFRAME_SNAP_SEC`.

3. **Pluggable STT Provider Boundary:**
   - Only modules inside `serving/stt/providers/` may import commercial STT SDKs (`deepgram`, `google.cloud.speech`, `azure.cognitiveservices.speech`).
   - All pipeline stages (`serving/spark/`, `serving/api/`) must interact exclusively through the `STTProvider` protocol defined in `docs/contracts/stt-provider-contract.md`.

4. **Model-Agnostic Serving Boundary:**
   - Never import training notebooks, dataset builders, or Label Studio utilities from `training/` or `labeling/` inside `serving/`.
   - `serving/spark/` invokes the self-trained highlight model strictly via `docs/contracts/model-inference-contract.md` (`POST /v1/predict` in Served AI mode, or the shared predictor interface during benchmark comparisons).

5. **External Module Preservation:**
   - Keep `crawler/` and `labeling/` completely decoupled from `serving/`.
   - Preserve compatibility with `data/labels/<live_id>.json` and `data/transcripts/<live_id>.jsonl` formats defined in `docs/GIAO_UOC_DU_LIEU.md`.

6. **Secret & Privacy Safety:**
   - Never commit `.env`, API keys, cloud credentials, real TikTok room URLs, or raw livestream `.mp4`/`.jsonl` datasets.
   - Read all configuration from validated settings objects sourced from environment variables.

---

## 2. Directory & Code Style Standards

### Python (`serving/api/`, `serving/ingest/`, `serving/spark/`, `serving/stt/`, `serving/model_service/`, `serving/cutter/`)
- **Python Version:** 3.11+ (matching Spark/PySpark compatibility in Docker images while supporting local 3.11+ tooling).
- **Typing & Validation:** Use Pydantic v2 models at every API, Kafka, STT, and Model Service boundary; avoid untyped `dict` passing across module boundaries.
- **Formatting & Linting:** 4-space indentation, UTF-8, LF line endings (`.editorconfig`), and clean docstrings on public classes/functions.
- **Idempotency:** Every Kafka consumer and Spark `foreachBatch` sink must tolerate duplicate delivery without creating duplicate `highlights`, `clips`, or `transcript_segments` rows.

### Frontend (`serving/web/`)
- **Stack:** React 19 + Vite + TypeScript (strict) + Tailwind CSS + shadcn/ui + Recharts.
- **Routing & Modules:** Organize domain features under `src/features/` (`upload`, `jobs`, `highlights`, `telemetry`) and keep reusable primitives in `src/components/ui/`.
- **Boundary Validation:** Validate all REST and SSE JSON responses against typed schemas; never use raw `any` at API boundaries.
- **Page Complexity:** Keep page components under 300 lines by decomposing panels into focused components and hooks.

### Markdown Documentation
- Avoid em dashes (Unicode `U+2014`); use plain hyphens (`-`).
- Write one complete sentence per physical line in prose paragraphs for clean Git diffs.

---

## 3. Mandatory Verification Checklist (DoD)

Every pull request must pass automated guardrails and unit checks with exit code 0:

```bash
python3 -m unittest scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py
```

Once application code is implemented in `serving/`, also require:

```bash
pytest
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
```
