# System Architecture

> **Layer:** Layer 1 - Foundations
> **Applies to:** `serving/` runtime Big Data pipeline and boundary interfaces with `crawler/`, `labeling/`, and `training/`

---

## 1. Executive Summary & System Goals

This system automatically extracts highlight short clips from long recorded Vietnamese e-commerce livestream videos without visual or audio post-editing.
Users can upload multiple long recorded livestream videos in parallel through a single-workspace Web UI or REST API.
The platform stores incoming video files in S3-compatible object storage, partitions audio into overlapping chunks streamed via Apache Kafka, processes chunks concurrently in Apache Spark Structured Streaming, transcribes speech through a pluggable third-party commercial STT service, classifies highlight timelines using a dedicated Served AI microservice backed by a self-trained model, and cuts raw highlight shorts via FFmpeg.

To satisfy SE363 (Application Development on Big Data Platforms), the runtime pipeline treats every uploaded video as a partitioned chunk stream rather than a single monolithic batch job.
Model training (`training/`) stays external and offline on GPU notebooks; the deployed Big Data system strictly executes scalable ingest, stream processing, AI serving, clip cutting, and observability.

---

## 2. Repository Module Boundaries

The repository keeps a strict 4-module separation aligned with team responsibilities:

| Folder | Role | Runtime Boundary |
| :--- | :--- | :--- |
| `crawler/` | TikTok Live video and event recorder | Offline dataset collection only; never imported by `serving/` |
| `labeling/` | Label Studio Docker config and JSON export validation | Offline annotation tooling (`data/labels/<live_id>.json`); never imported by `serving/` |
| `training/` | Offline ASR prep, PySpark dataset builder, and model training | Runs externally (Kaggle/GPU) to produce `model.pt` or `model.onnx` + `config.json`; `serving/` interacts only through `model-inference-contract.md` |
| `serving/` | Runtime Big Data streaming and highlight-cutting platform | Self-contained containerized stack (FastAPI, React/Vite UI, Kafka, Spark, MinIO, Postgres, STT/Model adapters, FFmpeg cutter) |

---

## 3. End-to-End Architecture Diagram

```mermaid
flowchart TB
    subgraph Client ["1. Browser Workspace (React 19 + Vite)"]
        UI["Multi-Video Upload UI | Live Progress | Timeline & Clips | SE363 Telemetry"]
    end

    subgraph ControlPlane ["2. Control Plane & Storage"]
        API["FastAPI Backend<br/>Upload Control Plane + REST + SSE"]
        PG[("PostgreSQL 16<br/>jobs | video_chunks | transcript_segments<br/>highlights | clips | pipeline_metrics")]
        MN[("MinIO Object Storage (S3)<br/>uploads/ | chunks/ | transcripts/<br/>analytics/ | clips/ | models/")]
    end

    subgraph StreamingPipeline ["3. Big Data Streaming Core (Kafka KRaft + Spark)"]
        KF{{"Apache Kafka (KRaft)<br/>livestream.video.uploaded | livestream.audio.chunks<br/>livestream.highlights.ready | livestream.clips.ready | livestream.pipeline.dlq"}}
        SPLIT["Ingest Splitter Worker<br/>FFmpeg 16 kHz Mono Overlapping .flac Chunks"]
        SPARK["Spark Structured Streaming<br/>audio.chunks (job_id:bucket) -> Watermarks & applyInPandasWithState (job_id)"]
        CUT["FFmpeg Clip Cutter Worker<br/>Presigned Byte-Range Read + Stream-Copy (-c copy) / Re-encode Fallback"]
    end

    subgraph ServedAI ["4. Served AI & External Providers"]
        STT["Commercial STT APIs (via STTProvider Adapter)<br/>Deepgram (vi) / Google / Azure / Mock"]
        MDL["Model Inference Microservice<br/>FastAPI + PyTorch/ONNX Highlight Classifier"]
    end

    OFF["Offline Pipeline (crawler/ -> labeling/ -> training/)"] -.->|"Deploy model.pt / model.onnx + config.json"| MN
    MN -.->|"Load weights on startup"| MDL

    UI -->|"1a. POST /uploads/init (get job_id + presigned PUT URL)"| API
    UI -->|"1b. Direct PUT video.mp4 (per-file progress)"| MN
    UI -->|"1c. POST /uploads/{job_id}/complete"| API
    API -->|"2a. HEAD verify + Insert job (UPLOADED)"| PG
    API -->|"2b. Publish livestream.video.uploaded (key=job_id)"| KF

    KF -->|"3a. Consume video.uploaded"| SPLIT
    SPLIT -->|"3b. Read video.mp4 & write chunk_i.flac"| MN
    SPLIT -->|"3c. Upsert video_chunks & set job STREAMING"| PG
    SPLIT -->|"3d. Publish N claim-checks to audio.chunks (key=job_id:bucket)"| KF

    KF -->|"4a. Micro-batch consume audio.chunks"| SPARK
    MN -->|"4b. Read chunk_i.flac"| SPARK
    SPARK <-->|"4c. Bounded async STTProvider.transcribe(vi)"| STT
    SPARK <-->|"4d. Batched HTTP POST /v1/predict"| MDL
    SPARK -->|"4e. Write transcripts & analytics Parquet"| MN
    SPARK -->|"4f. Idempotent upsert segments, highlights & metrics (CUTTING on final)"| PG
    SPARK -->|"4g. Emit incremental highlights.ready (batch_seq, is_final_batch)"| KF

    KF -->|"5a. Consume highlights.ready (key=job_id)"| CUT
    CUT -->|"5b. Range-read video.mp4 & write clip_k.mp4"| MN
    CUT -->|"5c. Upsert clips & set job READY on final batch"| PG
    CUT -->|"5d. Publish incremental clips.ready"| KF

    KF -->|"6a. Consume clips.ready"| API
    PG -->|"6b. Query jobs, timelines, telemetry & SSE deltas"| API
    MN -->|"6c. Range-stream clip MP4"| API
    API -->|"6d. Push SSE events & stream clips"| UI
```

---

## 4. Runtime Technology Stack (`serving/`)

| Layer | Technology | Role in Architecture |
| :--- | :--- | :--- |
| **Frontend UI** | React 19 + Vite + TypeScript + Tailwind CSS + shadcn/ui + Recharts | Multi-video parallel upload UI, clip preview/download, and real-time SE363 system telemetry charts |
| **Backend API** | FastAPI + Uvicorn + Pydantic v2 + SQLAlchemy/psycopg | Upload orchestration, SSE progress stream, clip delivery, and telemetry aggregation |
| **Object Storage** | MinIO (S3 API) | Claim-check blob store for original videos, audio chunks, transcripts, Parquet analytics, model weights, and cut clips |
| **Message Broker** | Apache Kafka (KRaft mode, no ZooKeeper) | Partitioned streaming bus decoupling ingestion, Spark processing, clip cutting, and DLQ handling |
| **Stream Processor** | Apache Spark 3.5+ Structured Streaming (PySpark) | Micro-batch Kafka consumption, stateful cross-chunk context windows, batched Served AI calls, and telemetry logging |
| **STT Layer** | Pluggable `STTProvider` (Deepgram `vi` primary, Google/Azure optional, Mock for CI) | Converts 16 kHz mono audio chunks into timestamped Vietnamese transcript segments |
| **Model Serving** | Dedicated FastAPI Inference Service (`serving/model_service/`) | Loads one shared copy of `model.pt` or `model.onnx` (CPU PyTorch/ONNX Runtime or deterministic mock) and serves `/v1/predict` |
| **Video Cutter** | FFmpeg Worker (`serving/cutter/`) | Extracts pure highlight clips via `-c copy` stream copy (with accurate-seek re-encode fallback, zero visual filters) |
| **Metadata DB** | PostgreSQL 16 | Relational source of truth for jobs, chunks, segments, highlights, clips, and latency/throughput metrics |

---

## 5. Deployment Profiles: Laptop Baseline vs. VPS Scale-Out

The reference local baseline targets a **4-core CPU, 15 GiB RAM laptop with no NVIDIA GPU**, while keeping the topology horizontally scalable on a multi-node VPS or cloud cluster.

| Parameter | Local Laptop Profile (`compose.yaml`) | VPS / Scale-Out Profile (`compose.vps.yaml`) |
| :--- | :--- | :--- |
| **Kafka** | 1 broker (KRaft), 6 chunk partitions | 3 brokers (KRaft), 18-36 chunk partitions |
| **Spark Cluster** | 1 Master + 1 Worker (`2 cores`, `2g` RAM) | 1 Master + N Workers (`4+ cores`, `4-8g` RAM each) |
| **Ingest Splitter** | 1 worker container (2 FFmpeg threads max) | N scaled worker replicas behind consumer group |
| **Model Service** | 1 CPU container (`model-service`, ~1-1.5 GiB RAM) | N stateless replicas behind HTTP load balancer (or GPU node) |
| **FFmpeg Cutter** | 1 worker container (`-c copy` primary) | N scaled worker replicas behind `clips` consumer group |
| **Total Expected RAM** | ~6.5 - 8.5 GiB active | Configurable per node |
| **Airflow** | Omitted from runtime stack (training is external) | Not required for inference-only deployment |
