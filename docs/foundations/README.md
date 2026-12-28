# Layer 1 - Foundations

This layer defines the **4-tier / 3-pipeline Big Data architecture**, streaming execution mechanics, `O(1)` running statistics math, and engineering guardrails shared across the repository.

- [`architecture.md`](architecture.md): End-to-end topology, stateless vs. stateful separation, module boundaries, runtime stack, and 15 GiB laptop vs. VPS/1,000-channel sizing.
- [`big-data-pipeline.md`](big-data-pipeline.md): Stateless (`session_id:seg_bucket`) vs. stateful (`session_id`) partitioning, `O(N^2)` to `O(1)` equivalence for Pipeline 2 expansion, Spark RocksDB ring-buffer eviction, Spark RocksDB checkpointed state, and async VLM decoupling.
- [`coding-conventions.md`](coding-conventions.md): Architectural invariants, repository separation rules, Python/TypeScript conventions, and Definition of Done commands.
