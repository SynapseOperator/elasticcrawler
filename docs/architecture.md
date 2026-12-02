# Architecture and correctness contracts

## Running systems

SimWeb serves deterministic HTML through HTTP. A virtual Host and path identify a representation. It operates independently of the stores. Both crawler modes learn destinations by parsing the bytes they receive. The offline scorer compares finished results with truth from the matching SimWeb configuration.

The P1 single-node baseline owns a canonical-URL state map on the event loop, one aiohttp session, a bounded body queue and a persistent thread or process pool. Parsers write JSONL and admit links. A breadth-first layer closes after its HTTP requests, parsing and discoveries finish. [Single-node guide](crawler.md)

### P2 data plane

```mermaid
flowchart LR
    R[Run controller] -->|atomic seed admission| F[(Redis frontier by depth)]
    F -->|fetchers group| W[Fetcher replicas]
    W <-->|host-checked HTTP| S[SimWeb]
    W -->|publish bytes and ACK frontier| Q[(Redis pages)]
    Q -->|parsers group| P[Parser replicas]
    P -->|one transaction| D[(PostgreSQL pages, edges, failures and outbox)]
    D -->|committed discoveries| P
    P -->|idempotent child admission| F
    P -->|finish and ACK pages| Q
```

The P2 baseline uses one logical partition, labelled 0. Fetchers reuse the P1 network policy and Parsers invoke the P1 lxml function in a thread or process pool. Their only shared state is in Redis and PostgreSQL. Redis owns run-scoped URL membership, stage identities, task counts and delivery. SQL owns immutable results and the intent to publish discoveries. Body messages carry unmodified bytes. [Messages and database keys](distributed.md#message-and-storage-contracts)

The control plane creates the run with its seeds, configuration digest and source revision, initializes groups, seals seed input and advances BFS layers. Parser admission can append to the next layer while Fetchers pause at the Pages high-water mark. Only the current layer is eligible for fetching. Once its work has committed, admission at the next depth preserves the shortest hop count for each destination, including multi-seed runs.

The outstanding count starts at one per admitted URL. A Fetcher's handoff preserves that count. Each Parser first commits the result and outbox, publishes all children, marks the intent published and then finishes the source task. The serialized Redis transition checks the stable task stage and stream ID before decrementing and acknowledging. Completion also requires sealed input, zero uncompleted layer work, zero undelivered and pending entries, and agreement with SQL outcomes and pending intents. [Replay windows and completion](distributed.md#delivery-and-replay)

### P3 Fetcher control plane

A v2 run fixes the Host routing map and the number of partitions. Its coordinator commits a desired consistent-hash assignment with a compare-and-set on membership version and generation. Fetchers acquire, renew and release per-partition leases against Redis time. Each read and each result handoff carries the original session and token. The Parser consumes already-authorized Pages entries through the shared P2 SQL/outbox path. A global BFS layer spans all active partitions. [Partition protocol and operator commands](partition-leases.md)

## URL identity

Resolve relative references against the HTTP response's effective URL, subject to the first valid HTML base href. Remove fragments, lowercase the scheme and hostname, canonicalize international hostnames, remove default ports, normalize dot segments and use `/` for an empty HTTP path. Accept HTTP(S) within the experiment's allowlist. Preserve path case, significant trailing slash, repeated query keys, query order and reserved percent escapes. The page key uses the canonical requested URL. Edges retain their source even when another source has already discovered the destination. The body measurement counts entity bytes, excluding headers and chunk framing. SimWeb serves identity encoding. [URL and HTTP policy](crawler.md#network-policy-and-limits)

## Worker recovery in P4

Surviving Fetchers scan pending entries under their current partition leases. Parsers have independent timed sessions and per-delivery grants. Both reuse the existing streams, immutable SQL outcomes and BFS layer barrier. The Coordinator inspects SQL outbox recovery paths and both types of delivery bindings. [Failure model and replay protocol](fault-recovery.md)

## Run observation in P5

The Observer samples Redis, PostgreSQL and the optional SimWeb counter listener independently. Its web console, query API and Prometheus exporter share bounded snapshots. The crawler can keep admitting, recovering and committing work when the entire monitoring profile stops. Grafana reads Prometheus history. A completed run's coverage comes from the independent comparison of its SQL export and corpus. [Observation architecture and API](observability.md)

## Kubernetes deployment in P6

| Phase | Change to the running system | Correctness obligation |
| --- | --- | --- |
| P6 | Dedicated namespaces isolate StatefulSets, component credentials and one-shot Jobs. KEDA scales the Parser Deployment. [Workload topology](kubernetes.md) | Account for pending work and graceful shutdown. Keep sufficient replicas to process or reclaim outstanding messages. |

The P2 storage instances each form a single failure domain. P2 recovery covers immutable SQL commits and operator-controlled replay while shared state remains available. Storage failover, coordinated failback and global exactly-once execution require separate designs and evidence. E7 will compare Bloom filtering with the exact-membership baseline. [Roadmap and experiments](roadmap.md)
