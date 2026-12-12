# Local Docker & Laptop Sizing Runbook

> **Layer:** Layer 5 - Runbooks
> **Target Baseline:** 4-core CPU, 15 GiB RAM laptop (no GPU) + optional VPS scale-out

---

## 1. Prerequisites

- Docker Engine + Docker Compose v2 (`docker compose version`)
- Free RAM budget before launching stack: target at least `8 GiB` available memory (close heavy browser/IDE background tasks before multi-video load runs)
- `.env` copied from `.env.example` (ensure `MINIO_PUBLIC_ENDPOINT` matches the browser-reachable host, e.g., `http://localhost:9000` locally, and MinIO bucket CORS is initialized for direct browser `PUT` uploads)

---

## 2. Container Memory Allocation Budget (15 GiB Laptop Baseline)

| Service | Mode / Notes | Suggested Memory Limit |
| :--- | :--- | :---: |
| `postgres` | PostgreSQL 16 (`highlight_db`) | `512m` |
| `minio` | Single-node S3 storage (`highlight-lake`) | `512m` |
| `kafka` | Single broker in KRaft mode (no ZooKeeper) | `768m` |
| `spark-master` | Spark 3.5+ Master | `512m` |
| `spark-worker` | 1 Spark Worker (`2` cores, `2g` worker RAM, `1536m` executor) | `2200m` |
| `model-service` | FastAPI Served AI container (`mock` or CPU `model.pt` / `model.onnx`) | `1536m` |
| `api` + `ingest` + `cutter` | FastAPI + FFmpeg splitter (`2` workers max) + FFmpeg cutter | `1536m` |
| `web` | Vite dev server or static Nginx bundle | `256m` |
| **Total Steady Footprint** | **Fits comfortably inside 15 GiB host RAM** | **~7.8 GiB max** |

---

## 3. Verification Modes

### Mode A: Offline Zero-Cost Smoke Test (CI / Local Laptop)
- Set `STT_PROVIDER=mock` and `MODEL_INFERENCE_MODE=mock` in `.env`.
- Exercises the full real path: `Web/API -> MinIO -> Kafka video.uploaded -> Ingest FFmpeg chunker -> Kafka audio.chunks -> Spark Structured Streaming -> Mock STT & Mock Model Service -> PostgreSQL -> FFmpeg Clip Cutter -> MinIO clips/ -> Web playback`.

### Mode B: Commercial STT + Self-Trained Model Demo
- Set `STT_PROVIDER=deepgram` (with `DEEPGRAM_API_KEY`) and `MODEL_INFERENCE_MODE=http` pointing at `model-service` with `models/active/model.pt` (or `model.onnx`) + `config.json` loaded in MinIO.

### Mode C: VPS Scale-Out Overrides
- Increase `KAFKA_CHUNK_PARTITIONS` (e.g., `18` or `24`), scale Spark workers (`--scale spark-worker=3`), scale cutter/ingest replicas, and increase `MODEL_SERVICE` replicas behind an internal load balancer.
- Set `MINIO_PUBLIC_ENDPOINT` to the public/reverse-proxied MinIO endpoint (and allow that origin in MinIO CORS) so browser presigned `PUT` signatures match the incoming `Host` header.
