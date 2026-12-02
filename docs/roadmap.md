# Delivery roadmap

| Phase | Deliverable | Acceptance evidence |
| --- | --- | --- |
| P0 | Synthetic HTTP corpus, oracle, development services and CI | Verified graph from seed, reproducible exports, real HTTP samples, healthy Compose services |
| P1 | Delivered single-node asyncio fetcher with bounded I/O, thread-pool parser and optional process pool | Crawl a small SimWeb run through links and compare records, bytes and edges with the oracle |
| P2 | Independent Redis Streams consumers, atomic URL admission, PostgreSQL results and transactional outbox | Multi-replica real HTTP discovery, A–H replay tests and independent comparison of the SQL export with the complete formal corpus |
| P3 | 64 Host partitions, consistent hashing, live membership and fenced leases | Live join and drain, expired-owner refusal, complete SQL export comparison, measured migration versus modulo |
| P4 | Automatic Frontier and Pages recovery, Parser sessions, outbox inspection and fault-aware closure | Real Worker kills, pause/resume, Coordinator restart and complete reconciliation. [Operator guide and evidence](fault-recovery.md) |
| P5 | Read-only console, Prometheus and five provisioned Grafana dashboards | Inspect seeded work, partition handoff, real Worker failures, backlog and scored SQL exports. [Reproduce the monitoring trials](demo.md) |
| P6 | Kubernetes workloads and KEDA | Observe external metrics, Pod readiness, application membership, actual message processing and full SQL reconciliation. [Local cluster](kubernetes.md) |
| P7 | E1–E7 trials and analysis | Frozen conditions, independent full-graph reconciliation, per-trial observations and sample variance |
| P7.1 | Supplementary performance attribution, worker and network faults, protocol arguments and a bounded lease model | [39 valid measurements and one calibration failure](supplementary-evaluation.md) · [Model outcomes and witnesses](../formal/lease-fencing/README.md) |
| P8 | Feature freeze, reproducible release and local course delivery | [Clean reproduction](reproduction.md), [implementation and test index](mechanisms.md), [first release notes](releases/v0.1.0.md) |

## Quantitative experiments

Only the self-hosted SimWeb target is eligible for load testing. Record configuration and oracle digest, code and image revisions, resources, concurrency and cache state. Run each condition at least three times. Publish per-trial observations with mean and standard deviation.

| ID | Comparison or intervention | Measurements |
| --- | --- | --- |
| E1 | Full HTTP discovery versus independent truth | Coverage, duplicate requests, byte/edge agreement |
| E2 | Async versus threaded fetch; thread versus process parsing under identical input | Throughput, memory, concurrency and transfer overhead |
| E3 | Scale Fetcher and Parser replicas | Throughput, speedup, parallel efficiency |
| E4 | Interrupt a worker mid-delivery | Time to reclaim, duplicates and missing pages |
| E5 | Add a member to the partition owners | Moved partitions under consistent and modulo hashing |
| E6 | Burst from sealed initial seeds; compare fixed and elastic Parser capacity | Lag, PEL, replica curve and scaling delay |
| E7 | Exact set versus Bloom configurations | Memory, observed false positives and missed targets |

P0 establishes the target graph. P1 checks HTTP coverage and edge fidelity on the 48-page and 2,400-page profiles. P2 adds a 160,000-page distributed acceptance run and compares every persisted source/destination pair. P3 keeps that scoring protocol and varies Fetcher membership during separate rebalance trials. The small profile remains the routine CI target. P7 repeats experimental conditions to measure variation. [Distributed runs and evidence](distributed.md)
