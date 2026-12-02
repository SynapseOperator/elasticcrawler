# ElasticCrawler P7.1 supplementary evaluation

[中文](supplementary-evaluation.zh-CN.md) · [Frozen protocol and reproduction](../experiments/supplementary/README.md) · [Trial-level measurements](../experiments/supplementary/results/trials.csv)

## Design and scope

Thirty-nine new crawls met their preregistered validity criteria. Across those independent runs, all 621,600 page observations and 12,439,068 directed edge observations matched truth. One additional formal attempt failed during pre-activation calibration and remains in the public attempt table. The three fault studies tracked 61 specific original deliveries through authorized completion.

P7 measured 505.307 pages/s and 36.614% parallel efficiency with eight Fetcher–Parser pairs. That observation motivates the factorial comparison below; its one-pair reference is not used to calculate a new efficiency. P7.1 uses separate run IDs, storage and analysis. The 192 original observations remain in the [primary evaluation](evaluation.md).

The local host exposes 24 physical cores and 32 logical CPUs, with 31.70 GiB RAM and a 15.46 GiB Docker VM. All business activity targets the isolated HTTP/1.0 SimWeb. Every distributed trial starts with one sealed seed, uses 64 partitions and automatic recovery, and is independently scored after SQL export. Timing starts at first complete fleet assignment and ends at coordinator-observed closure on the Redis clock. Statistics use independent crawls as units. Tables give arithmetic means and sample SDs. Docker and SQL activity samples can miss short peaks. [Protocol](../experiments/supplementary/protocol.md) · [Condition statistics](../experiments/supplementary/results/summary.csv)

## E3 follow-up — transaction cost

Each Parser looks up a committed task before parsing. Inside the winning persist transaction it creates the immutable Outbox decision, the page or failure and all source edges. Only after commit does it admit children in Redis. A separate per-task transaction marks publication, then an authorized Redis transition finishes the parent and acknowledges its Pages delivery. This dependency order is identical in the four experimental arms. Ordering batch entries by task ID allows competing transactions to acquire the same logical keys in the same order. An uncertain COMMIT triggers readback by stable identity; an unresolved group retains its recoverable messages. [SQL measurement and stage definitions](../experiments/supplementary/postgresql.md) · [Implementation](../src/elasticcrawler/distributed/storage.py)

The experimental session setting applies to Parser database connections. Server defaults remain synchronous and both fsync and full-page writes remain enabled. The asynchronous setting changes what a commit acknowledgement promises about local WAL flush. The experiment covers operation without a storage crash. It does not estimate recovery-point loss in a database crash.

All twelve 8+8 crawls matched the 20,000-page, 400,235-edge truth. Each row below summarizes three runs using the same runtime images.

| Parser commit / persist unit | Pages/s, mean ± SD | Business seconds, mean ± SD | Achieved pages per persist transaction |
|---|---:|---:|---:|
| On / single | 476.7 ± 12.9 | 41.97 ± 1.14 | 1.00 |
| Off / single | 486.7 ± 13.1 | 41.11 ± 1.09 | 1.00 |
| On / batch | 500.6 ± 35.4 | 40.08 ± 2.73 | 2.14 |
| Off / batch | 511.5 ± 47.2 | 39.31 ± 3.47 | 2.20 |

The paired main effects on throughput were +10.49 ± 18.79 pages/s for asynchronous commit and +24.33 ± 40.68 pages/s for batching. The interaction was +0.91 ± 12.81 pages/s. Each main effect was negative in one of three blocks. At synchronous durability, batching reduced the mean persist count from 20,000 to about 9,327 transactions and cumulative connection-pool wait from 16.03 to 2.86 ms per page. These waits overlap across tasks. At single-page granularity, disabling synchronous acknowledgement reduced mean WAL syncs from 22,167 to 270 and cumulative sync time from 22.50 to 0.56 s. Throughput increased by only 10.03 pages/s in that contrast. The interventions reduced distinct database costs. These observations cannot establish a unique limiting component or an isolated index-maintenance effect. [Trial values, SQL, WAL and sampled waits](../experiments/supplementary/results/pg-tables.md) · [Factorial contrast data](../experiments/supplementary/results/pg-contrasts.csv) · [PostgreSQL 17 asynchronous commit](https://www.postgresql.org/docs/17/wal-async-commit.html)

![Throughput, WAL sync calls and two measured Parser write stages](../experiments/supplementary/results/pg-factorial.png)

PostgreSQL's statement counters reported exactly 20,000 calls to each of the four business writes per run: insert an outbox, insert a page, insert its source edges, and mark the outbox. Grouping by statement, the edge insert accounted for 87.7–89.7% of those four writes' recorded execution time and 71.9–73.7% of their WAL bytes across conditions. The denominator excludes transaction commit, lookups and Redis. An edge insert also checks constraints and updates indexes, so the statement share alone cannot isolate indexing cost. [Statement-level observations](../experiments/supplementary/results/pg-statements.csv) · [Sampled backend waits](../experiments/supplementary/results/pg-waits.csv)

## E4 follow-up — expiry, recovery and delayed responses

In three 4+4 runs a Fetcher was suspended after receiving an HTTP body and before it could publish the result. Its original pending batches contained 2, 1 and 8 entries. The protocol sought four and retained the first nonempty batch after its bounded wait. A different authorized session claimed and completed every entry. Each gate task moved from token 1 to 2. SimWeb observed 1, 1 and 2 duplicate physical page requests. Each SQL export still matched all 20,000 pages and 400,235 edges with zero duplicate records.

When the processes resumed, the authority naturally refused 17, 14 and 24 operations, all during validation or release. No spontaneous stale publication reached Redis in these trials. The separate probes used the original grant, once before and once after restoration. Redis rejected all 18 calls across read, renewal and publish-with-ACK. This distinguishes the worker's response to lost authority from testing what the server would accept. [Delivery lineage and clock times](../experiments/supplementary/results/fault-deliveries.csv)

![Three suspended Fetchers, from injection to successor grant, original completion and observed restoration](../experiments/supplementary/results/figures/paused-fetcher-timeline.png)

**Twelve additional kills.** In each crawl the selected worker was killed with a nonempty PEL and remained stopped. Every one of the 41 original entries finished under a surviving session in the same run. Every export matched 20,000 pages and 400,235 edges. The Fetcher runs had four duplicate physical page arrivals in total; the Parser runs had zero. Neither group produced a duplicate persistent page or edge.

| Role killed | Original PEL by trial | Observed member expiry (s) | First successor authority (s) | First recovered completion (s) | Last recovered completion (s) |
|---|---|---:|---:|---:|---:|
| Fetcher | 3, 2, 7, 8, 8, 7 | 9.101 ± 0.562 | 13.036 ± 0.575 | 13.192 ± 0.709 | 14.538 ± 1.138 |
| Parser | 1, 1, 1, 1, 1, 1 | 8.911 ± 0.400 | 8.911 ± 0.400 | 8.962 ± 0.405 | 8.962 ± 0.405 |

Each mean and sample SD weights the six independently killed processes equally. A Fetcher needed a new lease before it could claim a delivery. A Parser obtained authority in the claim itself. The six Parser trials characterize singleton recoveries; their evidence cannot estimate the drain time for a large Parser PEL. The original P7 kills froze the first available gated PEL immediately. P7.1 waited up to three seconds for four entries from that same worker. Because that choice affects the sampled batch, the two sets are reported separately. [Per-trial timings and successors](../experiments/supplementary/results/fault-tables.md)

![Independent kill trials, mean and sample standard deviation for detection, completion and original batch size](../experiments/supplementary/results/figures/kill-recovery.png)

**Historical TTL evidence.** We reconstructed 44 original Frontier deliveries across nine earlier Fetcher kills. Three use the primary E4 default regime and six come from its preregistered TTL supplement. The mean observed detection times for the short, default and long TTL pairs were 4.789, 9.680 and 13.943 s. Mean first successor grant times were 8.081, 13.300 and 21.587 s. The means for the last original delivery to finish were 10.335, 14.154 and 22.134 s. The 2 s heartbeat and 3 s renewal cycles leave a variable residual TTL at injection. Membership expired 42–247 ms before its expiry was observed; first grants followed the corresponding lease deadlines by 4–252 ms. In these runs the handoff drain cap did not shorten the examined deadlines. Both lifetimes changed together, so neither factor's separate causal effect is identified. [Trial table and SDs](../experiments/supplementary/results/ttl-analysis.md) · [Delivery evidence](../experiments/supplementary/results/ttl-deliveries.csv)

![Historical expiry, grant and completion times](../experiments/supplementary/results/ttl-timeline.png)

## Network fault model

The delay/loss study impairs the SimWeb container's response path. The partition study isolates one live Fetcher's communications with the trial Redis endpoint. The measurements distinguish a client's inability to contact the authority, a healthy successor's grant, and the authority's rejection of a stale operation. Neither scenario simulates two Redis primaries. [Network apparatus](../scripts/p71_fault_network.py)

The first formal loss attempt failed before activation because the ICMP sender did not report the specified 100 transmissions. Its exact packet count was unavailable. In a separate two-container reproduction the original command sent 102 packets for 100 replies. The revised sender transmits exactly 100 and saves its complete output. All three network arms use this procedure. A separate 2,400-page pilot then measured 99 replies, 50.804 ms mean RTT and 119 kernel drops during the crawl; its values are excluded from the formal estimates. [Instrument correction and failed attempt](../experiments/supplementary/icmp-instrument.md)

The first isolated-Redis pilot revealed a different failure path. With the standard five-second Redis client timeout the gate held eight deliveries. The target lost its Redis connection, its HTTP check succeeded, and Redis still answered a peer and the coordinator. The target exited with code 1 before reconnection. This pilot was retained as a failed live-process measurement. The amended partition condition used a 45 s client socket and connect timeout on the four experimental Fetchers, enough to span membership and lease expiry. Each Fetcher's connection settings were checked, and the experiment required the original PID to remain alive through the successor claims. [Partition amendment](../experiments/supplementary/partition-amendment.md)

**Live Fetcher partition.** The same process stayed alive and unpaused through takeover in each of three runs. Redis PING failed from the isolated Fetcher, succeeded from a peer and the coordinator, and succeeded again from the target after reconnection. SimWeb remained reachable from the target. The three original batches had 1, 7 and 1 entries. Mean observed expiry was 9.226 ± 0.994 s, first successor grant 13.836 ± 0.946 s and first recovered completion 14.156 ± 1.214 s. The last original entry completed at 13.015, 15.464 and 15.432 s respectively (14.637 ± 1.405 s). Receiver-side duplicates numbered 1, 2 and 1. All three SQL exports matched 20,000 pages and 400,235 edges, with zero pending work.

Outside the probes, Redis rejected 42 releases, 17 reads and one validation from the isolated sessions. No natural stale publish was observed. The three normal API calls per probe were all refused before and after reconnecting, for 18 controlled refusals. Each probe used the old grant and original response. These results apply to the verified transport settings and intact shared storage. [Per-attempt connectivity, PID, tokens and timestamps](../experiments/supplementary/results/fault-tables.md)

**SimWeb response path.** All nine accepted 4+4 runs scored 2,400 pages and 48,002 edges exactly. Each condition has three measurements; the additional pre-activation failure remains in the attempt count.

| Egress treatment | Measured RTT (ms) | Business time (s) | Throughput (pages/s) | Sampled peak Pages backlog |
|---|---:|---:|---:|---:|
| Baseline | 0.046 ± 0.003 | 15.51 ± 0.38 | 154.85 ± 3.81 | 20.7 ± 3.5 |
| 50 ms | 50.789 ± 0.017 | 25.75 ± 0.43 | 93.21 ± 1.57 | 13.7 ± 3.1 |
| 50 ms and 1% loss | 50.802 ± 0.037 | 27.60 ± 2.72 | 87.55 ± 9.12 | 12.0 ± 1.7 |

All three loss runs dropped 119 egress packets; their sent counts were 12,362, 12,365 and 12,361. Dividing drops by sent plus dropped gives a mean observed drop rate of 0.9534%. The kernel loss coexisted with zero recorded HTTP errors, retries, duplicate page arrivals, unexpected member expiries or automatic claims. Redis was outside the impaired path. The longer network wait visibly reduced end-to-end throughput. With three trials and variable partition workloads, the smaller difference between the two delayed arms has more uncertainty. [Per-run observations](../experiments/supplementary/results/fault-tables.md)

![Observed RTT, throughput and sampled peak Pages backlog for the three network conditions](../experiments/supplementary/results/figures/network-impairment.png)

## Formal checks and deployment limits

The bounded single-partition model was exhaustively explored for one and two tasks with two sessions. TLC counted 30,016 and 122,168 distinct reachable states respectively. Removing live-lease validation allows a stale authorized transition at trace state 6. Removing delivery-token binding allows a later token to bless an old response at trace state 7. A separate reachability check finds a recovery and completion path. These checks cover the abstract lease and publication state machine. The nine implementation-level arguments also address admission, immutable SQL results, source edges, Outbox, BFS depth, accounting and closure. They state the assumptions needed for progress. [Model and checked output](../formal/lease-fencing/README.md) · [Implementation arguments](correctness.md)

No second physical host was authorized. A private two-machine deployment and its endpoint prerequisites are documented for future verification. Local kind nodes share a physical host. Redis and PostgreSQL each remain a single storage failure domain. An asynchronous replica promoted after losing acknowledged writes could roll back a lease token, task count or committed page on which an ACK depends. Preserving these contracts across storage failover requires additional fencing and reconciliation. [Cross-host procedure](cross-host-experiment.md) · [Design tradeoffs](design-tradeoffs.md)

## Reproducing the comparisons

An independent reader compared every exported page and directed edge with truth, and recomputed shortest hop distance from the seed for every reported page. All 39 exports agreed. An independent event join traced 61 of 61 original deliveries through the successor's authorized completion, and the published measurements reproduced 1,037 statistical rows and all five PNG/SVG figure pairs. Local regression testing against Redis and PostgreSQL passed 252 tests, including all 237 prior test identities and 15 new tests.

The trials used Python 3.12.3, Docker 29.9.2, PostgreSQL 17.12, Redis 8.4.8 and redis-py 8.2.0. The per-attempt journals preserve application image IDs and actual start order. The compact trial file carries the run ID, Git revision, input profile, protocol fingerprint and measured outcomes. Run `python scripts/p7_supplementary.py check-public` to recompute the condition summaries without starting a service. The figures can also be redrawn offline. To inspect a recovery, join a trial to its delivery file by run ID, then follow the specific stream, entry, task, session and grant. [Reproduction commands](../experiments/supplementary/README.md) · [Faults by trial](../experiments/supplementary/results/fault-tables.md)
