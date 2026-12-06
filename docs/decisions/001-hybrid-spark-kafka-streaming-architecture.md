# ADR-001: Hybrid Kafka + Spark Structured Streaming Runtime with External Offline Training

> **Status:** Accepted
> **Date:** 2026-12-06
> **Supersedes:** Earlier 2026-11-20 batch-only Flow B design in `docs/DECISIONS.md` (which omitted Spark from runtime serving)

---

## 1. Context

Course SE363 requires building a scalable streaming or near-real-time Big Data + AI system using Apache Kafka, Apache Spark Structured Streaming, storage, and AI inference/serving.
The course explicitly warns against taking an offline task and attaching Kafka or Spark superficially.
At the same time, model training (`training/`) happens externally on GPU notebooks (Kaggle) and does not belong inside the runtime serving deployment.

## 2. Decision

- Adopt a **Hybrid Architecture** separating:
  1. **External Offline Training (`training/`):** Produces the exported highlight model artifact (`model.pt` + metadata) outside the deployed runtime stack.
  2. **Runtime Big Data Streaming Pipeline (`serving/`):** Uses Apache Kafka (KRaft) + Apache Spark Structured Streaming + MinIO + PostgreSQL + Served AI + FFmpeg Cutter, omitting Apache Airflow from the always-on runtime stack.
- Process uploaded recorded videos as partitioned overlapping audio chunk streams so Spark Structured Streaming performs genuine micro-batch scheduling, stateful cross-chunk context windowing, and multi-sink persistence.

## 3. Alternatives Considered

- **Pure offline FastAPI + Python workers (previous `DECISIONS.md`):** Lacks Spark Structured Streaming in the runtime pipeline and risks failing SE363 streaming requirements.
- **Always-on Airflow + PySpark retraining inside Docker Compose:** Consumes excessive RAM on a 15 GiB laptop and violates the scope boundary that training is external to the serving system.

## 4. Consequences

- **Positive:** Satisfies SE363 architecture criteria authentically, keeps laptop RAM around 6.5-8.5 GiB, and preserves clean boundaries with `training/`.
- **Trade-offs:** Requires an audio chunking stage (`serving/ingest/`) and cross-chunk state assembly in Spark instead of passing single monolithic files.
