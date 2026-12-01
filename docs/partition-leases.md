# Host partitions and Fetcher leases

## Run and inspect

Activate the project Python 3.12 environment after `make setup`. Each command below starts a fresh run and writes its SQL export and independent score under `artifacts/runs/<run_id>/`.

```sh
python scripts/p3.py --profile configs/small.toml --fetchers 2 --parsers 2
python scripts/p3.py --profile configs/rebalance.toml --fetchers 4 --parsers 4 --scale-to 5 --scale-after 50
python scripts/p3.py --profile configs/rebalance.toml --fetchers 5 --parsers 4 --scale-to 4 --scale-after 50
```

The runner measures crawl progress before changing the number of Fetchers. The scale commands target the live Fetcher service in the same Compose project. During manual operation use the same `EC_RUN_ID`, project and SimWeb configuration for subsequent Compose invocations. A change to the worker environment can cause Compose to replace the existing containers.

```sh
docker compose up -d --no-deps --scale fetcher=5 fetcher
docker compose up -d --no-deps --scale fetcher=4 fetcher
```

The distributed CLI is available through `elasticcrawler distributed` and the Compose `controller` service. With `EC_RUN_ID` set, `docker compose run --rm --no-deps controller members` shows the run's member records. The other control commands accept the same `--run-id` option.

| Command | What to inspect |
| --- | --- |
| `coordinator` or `run-wait` | Maintain assignments, advance BFS layers, validate terminal SQL results and wait for closure |
| `members` | Stable names, unique process sessions and heartbeat deadlines |
| `partitions` | Desired nodes, actual leases and partition work statistics |
| `leases` | Current holders, fencing tokens and lease deadlines |
| `rebalance-status` | Timestamped membership, assignment, acquisition, release, movement and rejection events |
| `export-run` | Results from a terminal run and the Redis state used to interpret them |

For a static formal run, use `configs/formal.toml`. The 200-host, 160,000-page fixture uses the same 64 logical partitions. Keep the scorer separate from workers and compare every page and edge. A single formal acceptance run demonstrates functional correctness for that configuration. Repeated performance measurements belong to P7.

## Routing and delivery

```mermaid
flowchart LR
    N[Fetcher sessions] -->|heartbeats| C[(Redis membership)]
    C --> R[Coordinator]
    R -->|generation CAS| D[(Desired owners)]
    D --> L[(Redis leases and token counters)]
    L -->|fenced read and publish| W[Owning Fetcher]
    F[(Frontier by partition and depth)] --> W
    W <-->|HTTP| S[SimWeb]
    W --> Q[(Shared Pages stream)]
    Q --> P[Parser replicas]
    P --> B[(SQL results and transactional outbox)]
    B -->|committed children via Parser| F
```

The run fixes its partition count and algorithm in its configuration digest. `sha256-64be-v1` hashes the P1-normalized hostname as UTF-8, reads the first eight digest bytes as an unsigned big-endian integer and takes the remainder modulo 64. Ports and paths do not enter the host hash. For example, `Example.com.` normalizes to `example.com` and maps to partition 37. Hosts sharing a partition keep distinct URL identities and per-host budgets.

At initialization the controller stores the authorized host-to-partition mapping. Atomic admission deduplicates across the entire run and routes new URLs to `ec:{<run_id>}:frontier:<partition>:<depth>`. The script checks all touched streams and counters before writing a multi-partition batch. It registers streams on demand. Each Frontier stream has one `fetchers` group. The shared Pages stream has one `parsers` group.

In schema v2 the Frontier entry records the run, stable task, partition, depth, and source Frontier stream. Redis supplies the entry ID on delivery. The immutable Pages record additionally names the original Frontier entry ID, owner node, Fetcher session and fencing token. Entry IDs are scoped to their stream. The Parser can finish a page after ownership changes because the publication was authorized when the Fetcher transferred responsibility.

The P2 runner requests one logical partition. Existing v1 runs retain their data, schema and processing/export paths. A fresh distributed `run-create` defaults to 64. Use `--partitions 1` to select the single-partition comparison. PostgreSQL keeps the P2 result and outbox schema. [P2 transactions and replay](distributed.md)

## Membership and authority

Member and lease deadlines use Redis server time in milliseconds. Default intervals are a two-second heartbeat, a ten-second member lifetime, three-second lease renewal, a fifteen-second lease and a ten-second drain window. The coordinator persists membership version and assignment generation in Redis. A session starts active on successful registration. A duplicate registration from the same live session is idempotent. A conflicting process with the same stable name must wait for departure or expiry. A restart always uses a fresh process session.

The coordinator hashes virtual-node labels `node:<name>:<index>` and partition labels `partition:<id>` with the same 64-bit digest convention. It assigns each partition to the first clockwise virtual point, wrapping at the end. Colliding points are ordered by node name and replica index. The default is 128 virtual points per member. Empty membership yields an empty desired map.

Before committing a computed map, Redis checks expiry again and compares both the membership version and assignment generation. Competing or restarted coordinators use the stored versions. A stale calculation cannot overwrite a newer one. Transfer changes processing rights while entries remain in their original streams.

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant R as Redis
    participant A as Existing Fetcher
    participant B as Joining Fetcher
    B->>R: Register fresh session
    C->>R: CAS desired owner to B
    A->>R: Finish claimed HTTP tasks with current token
    R->>R: Validate session, token, expiry and PEL owner before publication and ACK
    A->>R: Release after drain or record residual PEL
    B->>R: Acquire after release or expiry
    R-->>B: Next monotonic partition token
    B->>R: Read current-depth partition
    A->>R: Late publish with old token
    R-->>A: Reject and preserve pending work
```

An assignment makes a node eligible to acquire. The actual unexpired lease authorizes its session. Renew and release compare both session and token. Token counters survive release and expiry. A new acquisition increments the partition counter, while a retry of an existing grant returns the current token. On reassignment, the previous owner can finish previously claimed tasks within a bounded drain deadline. New reads require the active session, the current lease and the desired owner in the same nonblocking Redis operation. During each read or explicit claim, Redis records the delivery session and token for the source stream and entry ID. A fenced publication checks this original grant alongside the current lease, bound stage and PEL consumer. Redis clears the delivery binding when it appends to Pages and acknowledges Frontier. If a session expires and reacquires the same partition, its newer token cannot authorize an old HTTP result.

Fetchers share one HTTP concurrency budget across their partitions and retain P1 robots and pacing rules. The partitioned mode follows same-host redirects. It reports `cross_host_redirect` before sending a request to a different in-scope host. Authorization is checked at request boundaries, including retries. An HTTP request already on the wire can still reach the server. A handoff can overlap a previous request and resets the new process's local rate budget. Redis fences durable state transitions. Physical request counts remain independently observable.

SIGTERM moves the Fetcher to draining, stops new claims and lets it publish the results already in flight within its authority. A session that stops heartbeating eventually expires. Unacknowledged entries continue to belong to their old Redis consumer until an operator confirms that process has stopped and starts an authorized Fetcher with `--claim-stopped-consumer <session>`. An unresolved PEL can keep a run open. Automatic takeover, Parser recovery and Outbox recovery scans are P4 work. Single Redis and single PostgreSQL instances remain separate failure domains.

## BFS and observations

Every partition fetches from the same active depth. Parsers admit discoveries into next-depth streams. The layer barrier checks work counts and the registered Frontier groups for the layer as well as the Pages group. Closing the run checks all registered streams, Redis work counters, sealed seed input and the committed SQL outcomes and outbox. An empty leased partition contributes no work. Waiting deliveries, pending entries and unpublished discoveries can prevent closure during handoff.

Inspect the timestamped events alongside the per-partition work and per-node HTTP metrics. `plan` counts changed desired owners between two assigned nodes. `moved` records an acquisition by the desired node when the previous actual holder had a different stable name. `wait_ms` measures time from that plan to acquisition. A partition can be reassigned before its previous desired owner ever acquires it. The number of plans can therefore exceed the number of actual transfers. Per-node committed task counts measure workload, which also depends on the hosts in those partitions.

## Hash migration pre-experiment

```sh
python scripts/p3.py hash-study
```

The script saves before/after maps, moved partition IDs and per-node counts to `artifacts/p3/hash-study.json`. It uses the predefined `fetcher`, `replica` and `node` member-name families, three membership transitions and five virtual-node counts plus a modulo baseline. For the `fetcher-1` through `fetcher-5` family the 4→5 transition produced the following values.

| Allocation | Changed partitions / 64 | Changed share | Smallest / largest partition count after join |
| --- | ---: | ---: | ---: |
| Modulo by sorted-node index | 48 | 75.00% | 12 / 13 |
| Ring, 1 point per node | 44 | 68.75% | 1 / 44 |
| Ring, 8 points | 13 | 20.31% | 7 / 17 |
| Ring, 32 points | 14 | 21.88% | 6 / 22 |
| Ring, 128 points | 16 | 25.00% | 11 / 16 |
| Ring, 256 points | 14 | 21.88% | 10 / 16 |

Removing member 5 reverses the same changed partitions for these inputs. With 128 points the 5→4 ring has 12 to 25 partitions per remaining node. These are finite measurements on fixed keys. The approximate 20% ring and 80% modulo expectations for a uniform 4→5 change describe large populations. The full JSON also reports the 2→3 case and the other naming families for comparison.
