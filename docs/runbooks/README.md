# Layer 5 - Operational & Benchmark Runbooks

Operational procedures for running the containerized Big Data stack locally and executing SE363 system evaluations:

- [`local-docker-setup.md`](local-docker-setup.md): Running `collector`, Kafka KRaft, MinIO, Postgres, Spark (RocksDB), `model-service`, `cutter`, `vlm-worker`, API, and Web on a 15 GiB RAM laptop and scaling out on a VPS.
- [`se363-benchmark-runbook.md`](se363-benchmark-runbook.md): Reproducible Live Replay concurrency benchmarks (`B1`-`B4`), `O(1)` memory verification, and Embedded vs. Served AI comparison.
- [`m95-development.md`](m95-development.md): Preserved offline M9.5 text-only development model runbook.
