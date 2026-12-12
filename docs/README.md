# Documentation & Context Map

Documentation in `docs/` follows a **Hierarchical Context Architecture** designed for fast navigation and high signal-to-noise ratio.
All runtime architecture, contracts, specs, ADRs, and runbooks are written in English to align with engineering conventions and SE363 presentation requirements.
Existing Vietnamese operational guides for TikTok data collection and Label Studio annotation are preserved under `docs/` and cross-linked below.
Product scope, non-goals, and priority trade-offs for the runtime `serving/` platform are defined in [`VISION.md`](../VISION.md).

---

## 1. Hierarchical Directory Map

```text
docs/
├── README.md                                  # [Layer 0] Overview map & selective context routing (this file)
│
├── foundations/                               # [Layer 1] Core architecture, Big Data streaming mechanics & conventions
│   ├── README.md
│   ├── architecture.md                        # End-to-end system topology, container stack, laptop vs VPS sizing
│   ├── big-data-pipeline.md                   # Kafka claim-check, Spark Structured Streaming, watermarks & scaling
│   └── coding-conventions.md                  # Invariants, boundary rules, Python/TypeScript conventions & DoD
│
├── contracts/                                 # [Layer 2] Data & service contracts (Single Source of Truth - SSoT)
│   ├── README.md
│   ├── kafka-events-contract.md               # Topics, partition keys, JSON payloads, retry & DLQ schemas
│   ├── storage-layout-contract.md             # MinIO bucket paths, object formats & retention rules
│   ├── database-schema-contract.md            # PostgreSQL DDL for jobs, chunks, transcripts, highlights, clips, metrics
│   ├── stt-provider-contract.md               # Pluggable STTProvider interface & Vietnamese timestamp DTOs
│   ├── model-inference-contract.md            # Serving/training HTTP + predictor boundary & mock fallback
│   └── api-contract.md                        # FastAPI REST + SSE endpoints & ProblemDetails error schema
│
├── specs/                                     # [Master Specs] System requirements, SE363 rubric & media math
│   ├── README.md
│   ├── prd-mvp.md                             # Product requirements & non-goals for multi-video highlight cutting
│   ├── se363-compliance-and-evaluation.md     # SE363 alignment, AI & Big Data metrics, Embedded vs Served benchmark
│   ├── video-chunking-and-cutting.md          # Overlapping audio chunking, timestamp realignment & zero-edit FFmpeg cuts
│   └── delivery-plan.md                       # Phased engineering milestones & verification gates
│
├── features/                                  # [Layer 3] Feature specs & execution checklists
│   ├── README.md
│   ├── _template/                             # Standard templates: spec.template.md & tasks.template.md
│   ├── ingest-and-chunking/                   # Parallel video upload, MinIO staging & FFmpeg audio chunking
│   ├── spark-streaming-pipeline/              # Kafka consumer, Spark Structured Streaming & stateful windowing
│   ├── stt-and-model-serving/                 # Commercial STT adapters & Served AI highlight classifier microservice
│   ├── clip-cutting-and-storage/              # Interval consolidation, FFmpeg zero-edit cutting & PostgreSQL persistence
│   └── web-dashboard-and-telemetry/           # React/Vite single-workspace UI, clip player & SE363 telemetry panel
│
├── ui-ux/                                     # [UI Reference] Design tokens & screen lookup
│   ├── README.md
│   ├── design-tokens.md                       # Color palette, status semantics, typography & spacing rules
│   └── screens-inventory.md                   # Dashboard screen inventory, upload queue & telemetry panels
│
├── decisions/                                 # [Layer 4] Numbered Architecture Decision Records (ADR)
│   ├── README.md
│   ├── 001-hybrid-spark-kafka-streaming-architecture.md
│   ├── 002-recorded-multi-video-parallel-ingest.md
│   ├── 003-pluggable-commercial-stt-vietnamese.md
│   ├── 004-served-ai-model-service-and-contract.md
│   ├── 005-stream-copy-clip-cutting-no-edits.md
│   ├── 006-open-single-workspace-web-ui.md
│   └── 007-incremental-mid-video-highlight-emission-and-cutting.md
│
├── runbooks/                                  # [Layer 5] Local operations, Docker sizing & benchmarking
│   ├── README.md
│   ├── local-docker-setup.md                  # Running Kafka KRaft, Spark, MinIO, Postgres & Web on 15 GiB laptop
│   └── se363-benchmark-runbook.md             # Measuring latency, throughput, Kafka lag & Embedded vs Served AI
│
└── [Preserved Vietnamese Operational Docs]    # Data collection & annotation guides shared with team
    ├── DECISIONS.md                           # Historical Phase 1 team decision log
    ├── GIAO_UOC_DU_LIEU.md                    # Canonical label JSON schema (data/labels/<live_id>.json)
    ├── HUONG_DAN_GAN_NHAN.md                  # Annotation rules for Vietnamese livestream labels
    ├── DU_LIEU_CHOT_LAY.md                    # Raw crawl filtering rules
    ├── KE_HOACH_GIAI_DOAN_1.md                # Initial Phase 1 research plan
    ├── KE_HOACH_BUOC_TIEP.md                  # Pilot data milestones
    ├── KE_HOACH_THU_THAP_VA_LUU_TRU.md        # Data collection & storage batches
    ├── PHAN_CONG_NGUOI_A.md                   # Data collector checklist
    └── bao_cao_du_lieu_livestream_highlight.md # Platform data feasibility study (TikTok vs Shopee)
```

---

## 2. Selective Context Routing Guide

Do not read the entire `docs/` tree before starting a task.
Route directly to the documents needed for your component:

| Task Type | Read First |
| :--- | :--- |
| **System Architecture Overview** | `foundations/architecture.md` + `foundations/big-data-pipeline.md` |
| **New Pipeline Feature** | `features/_template/` + `foundations/coding-conventions.md` + matching `contracts/` |
| **Upload & Audio Splitter** | `features/ingest-and-chunking/spec.md` + `contracts/storage-layout-contract.md` + `specs/video-chunking-and-cutting.md` |
| **Spark Structured Streaming Job** | `features/spark-streaming-pipeline/spec.md` + `contracts/kafka-events-contract.md` + `foundations/big-data-pipeline.md` |
| **STT Adapter or Model Microservice** | `features/stt-and-model-serving/spec.md` + `contracts/stt-provider-contract.md` + `contracts/model-inference-contract.md` |
| **FFmpeg Cutter & DB Persistence** | `features/clip-cutting-and-storage/spec.md` + `contracts/database-schema-contract.md` + `specs/video-chunking-and-cutting.md` |
| **FastAPI & React/Vite Dashboard** | `features/web-dashboard-and-telemetry/spec.md` + `contracts/api-contract.md` + `ui-ux/screens-inventory.md` |
| **SE363 Evaluation & Defense Prep** | `specs/se363-compliance-and-evaluation.md` + `runbooks/se363-benchmark-runbook.md` |
| **Data Labeling & Dataset Compatibility** | `GIAO_UOC_DU_LIEU.md` + `HUONG_DAN_GAN_NHAN.md` |

---

## 3. Feature Development Workflow

1. Review the active specification under `docs/features/<feature>/spec.md` (or clone `docs/features/_template/` for new modules).
2. Confirm any interface changes in `docs/contracts/` first so schemas remain the Single Source of Truth across Python, PySpark, FastAPI, and TypeScript.
3. Implement strictly in layer order: `Contracts` -> `Storage/Kafka` -> `Spark/Services` -> `API` -> `UI` -> `Tests`.
4. Check off completed milestones in `docs/features/<feature>/tasks.md` and pass all guardrail checks before opening a PR.
