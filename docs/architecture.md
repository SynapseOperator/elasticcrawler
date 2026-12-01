# Architecture and correctness contracts

## Running in P1

SimWeb and the crawler are independent processes. It maps an HTTP Host and page path to a deterministic representation. Offline tools export the oracle and traverse its edges. Redis and PostgreSQL start with persistent volumes so developers can check connectivity and capabilities. SimWeb has no database dependency. A client needs only the HTTP endpoint; only the experiment scorer reads the oracle.

### Single-node data path

Seeds enter a canonical-URL state map owned by the event loop. A fixed set of fetch workers shares one aiohttp session. A bounded queue holds fetched bodies, and parser workers offload lxml to a persistent thread or process pool. Each successful parser completion writes its source’s edges and page record and admits new destinations. One output directory holds one run. The scorer reads the finished JSONL and the offline oracle.

Breadth-first layers give each page its shortest hop depth. A frontier item's outstanding count is released after failure or after parsing and discovery. The scheduler can close a layer when this count reaches zero, then starts the next layer or finishes. A full body buffer can pause producers; parsers can always publish the next layer's URL strings. See [operator guide](crawler.md) for limits and metric definitions.

## Target architecture (P2–P6)

```mermaid
flowchart LR
    F[Fetcher] -->|HTTP GET| W[SimWeb]
    R[(Redis Streams)] -->|frontier partition| F
    F -->|pages| R
    R -->|pages consumer group| P[Parser]
    P -->|admit discovered URLs| R
    P -->|page and edges| DB[(PostgreSQL)]
    C[Coordinator] <-->|membership, leases, run state| R
    K[KEDA] -. backlog and pending work .-> P
```

The data plane carries URL tasks, HTTP bodies, extracted edges and durable page records. A Fetcher limits concurrency and rate per host. An asyncio event loop multiplexes socket I/O. A Parser resolves anchors against the effective URL, measures entity bytes and emits discoveries. Retain both thread-pool and optional process-pool implementations. Compare identical parsing work, including transfer overhead.

The control plane owns run creation, seed admission, membership, leases, recovery, progress and termination. Hash the canonical host with a stable digest into fixed partitions (initial design: 64). A consistent hash ring maps partitions to live Fetchers. The partition count and hash algorithm are fixed within a run. Redis holds queues, admission state, epochs and active work. PostgreSQL holds results and durable publication intent. Workers can disappear with all their local buffers.

## Proposed interfaces

The following are wire and storage proposals for later phases. Stream creation and business tables begin in P2.

| Interface | Proposed fields | Identity and use |
| --- | --- | --- |
| `ec:{run_id}:frontier:{partition}` | `schema_version, run_id, canonical_url, source_url?, depth, task_id` | Stable task ID per run and canonical URL. The consumer records its ownership epoch on claim. |
| `ec:{run_id}:pages` | `schema_version, run_id, task_id, requested_url, effective_url, status, content_type, body_bytes, body, partition, fence` | Binary body in the P2 design, with bounded message size. Any later blob reference must be durable before publication. |
| PostgreSQL `pages` | `run_id, canonical_url, effective_url, status, body_bytes, body_sha256` | Primary key `(run_id, canonical_url)` supports idempotent upsert. Define redirect and retry policy at P2. |
| PostgreSQL `edges` | `run_id, source_url, destination_url` | Primary key on all three fields. Destinations can be discovered before fetching. |
| Run metadata | `run_id, config_digest, seed_urls, code_revision, phase` | Use a fresh run ID for each trial. Prefix Redis keys and scope every database query and unique constraint by run. |

## URL identity

Start from the HTTP response's effective URL. Resolve relative references, remove the fragment, lowercase the scheme and hostname, canonicalize international hostnames, remove default ports, normalize dot segments and use `/` for an empty HTTP path. Accept HTTP(S) within the experiment's host allowlist. Preserve path case, significant trailing slash, repeated query keys, query order and reserved percent-escapes. Avoid globally removing parameters or sorting queries. Configure any trap-specific exclusions explicitly and store the policy in the run metadata. Count uncompressed HTML entity bytes, excluding HTTP headers and chunk framing. SimWeb serves identity encoding.

## Recovery and completion

1. **Admission.** Use exact membership as the coverage baseline. An atomic Redis operation must admit a canonical URL, publish its frontier item and account for the work together. Specify key types, preconditions and repair for errors or uncertain client replies. A crash between a separate seen mark and enqueue can otherwise lose the only reference to a page. Evaluate Bloom separately in E7 and measure missed URLs against the oracle. [Redis Bloom filter](https://redis.io/docs/latest/develop/data-types/probabilistic/bloom-filter/)
2. **Acknowledgement.** Publish the fetched body durably before acknowledging its frontier item. Commit the parsed page, edges and a durable record of derived work before finishing the pages item. One proposed bridge between PostgreSQL and Redis is a transactional outbox with replay-safe admission. Acknowledge after all derived tasks are reliably accounted for. An uncertain commit must be safe to replay. Claim abandoned pending items after an idle threshold. Discard or trim a stream range only when all relevant groups can safely release it. Unconditional length-based truncation can strand pending work. [Redis XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)
3. **Leases.** Keep an owner and monotonically increasing fencing token per partition. Renewal, handoff and stream publication must check the active owner and epoch atomically at the authoritative store. A paused former owner can resume after TTL expiry. Downstream writes must also reject stale epochs or consume only previously authorized immutable events. Validate this race under pause/resume and crash injection.
4. **Backpressure.** Bound local fetch and parse buffers, limit outstanding requests and slow admission from streams when downstream work accumulates. Keep unacknowledged work recoverable.
5. **Termination.** Seal external seed input. Track admitted work until durable completion, including PEL entries, in-flight fetch/parse, unreleased outbox items and recovery claims. A proposed completion protocol closes a run epoch only when authoritative accounting reaches zero with admission sealed, checked atomically against new work. Validate crash and replay transitions before treating zero as final.
6. **Elasticity.** On scale-in, stop new claims, finish or return in-flight work, and leave unacknowledged messages reclaimable. Size Parser replicas using outstanding work, PEL and lag with a recovery-capable minimum. A consumer may have zero lag and still be parsing. Fetcher concurrency is bounded by assigned partitions and host limits.

## Deployment and evidence

Compose provides a project-scoped network and per-service volumes. A single Redis and a single PostgreSQL instance are failure domains. Worker crash tolerance alone cannot establish durability across a storage outage. P5 will expose run-scoped counts, stream lag and pending work, lease changes, retries and latency to Prometheus and Grafana. P6 will add Kubernetes workloads, readiness, termination grace periods, storage and KEDA rules. Version experiment inputs, software revisions and raw results for every trial; score only against the matching oracle.
