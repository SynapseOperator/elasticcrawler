# ElasticCrawler experimental evaluation

[中文报告](evaluation.zh-CN.md) · [Protocol](../experiments/protocol.md) · [Condition statistics](../experiments/results/summary.csv)

## Objectives

The seven studies link individual design decisions to their observed correctness, time and resource costs. The dataset contains 192 valid observations out of 192 planned, 0 failed attempts and 0 interruptions. Deterministic hash comparisons contribute one observation per predeclared member set.

## Experimental environment

| Component | Measurement |
| --- | --- |
| Host | Windows-11-10.0.26200-SP0 |
| CPU | Intel64 Family 6 Model 183 Stepping 1, GenuineIntel |
| Physical cores / logical CPUs | 24 / 32 |
| Host memory / Docker memory | 31.70 / 15.46 GiB |
| Docker / Compose | 29.9.2 / Docker Compose version v5.6.1 |
| Kubernetes / KEDA | v1.36.4 / 2.21.0 |
| Python / aiohttp / lxml | 3.12.3 / 3.14.5 / 6.2.1 |
| Redis / PostgreSQL | 8.4.8 / 17.12 |

## Synthetic graph and independent scoring

SimWeb renders deterministic HTML for a fixed random seed. Each crawl starts with a real seed URL. After the run, the scorer compares observed URLs, response lengths and SHA-256 digests, directed edges and duplicate records. Distributed trials score PostgreSQL exports, and count physical requests separately at SimWeb. E2 uses an independently captured HTTP workload and E7-B scores its experimental traversal after discovery.

## Controls and statistics

Each performance condition uses three independently initialized trials. Condition order is shuffled within each replicate block with seed 20261202. Each distributed trial has a fresh run ID and isolated state. The business clock starts at the first assignment after initial workers register and ends at the coordinator's terminal Redis-time sample. Deployment, readiness, export, truth generation and reconciliation have separate clocks. Tables give arithmetic means ± sample SD using n−1. A dash marks an unavailable measure. Sampled maxima refer to observed points. See the raw trial table for individual values and attempts. [trials.csv](../experiments/results/trials.csv)

## E1. End-to-end correctness

**Question**　Will repeated runs discover and persist the full graph?

**Hypothesis**　A fixed seed and exact admission should yield the same graph in every run.

**Comparison**　Four Fetchers and four Parsers crawl 200 hosts on 64 partitions with automatic recovery enabled, without fault injection.

| Replicate | Pages | Edges | Wrong length / SHA | Miss / extra pages | Duplicate physical GETs | Business (s) | Pages/s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 160,000 | 3,200,474 | 0 / 0 | 0 / 0 | 0 | 427.237 | 374.499 |
| 2 | 160,000 | 3,200,474 | 0 / 0 | 0 / 0 | 0 | 409.175 | 391.031 |
| 3 | 160,000 | 3,200,474 | 0 / 0 | 0 / 0 | 0 | 373.724 | 428.123 |

| Condition | Valid / attempts | Business (s) | Pages/s | Edge precision (%) | Edge recall (%) |
| --- | --- | --- | --- | --- | --- |
| formal | 3/3 | 403.379 ± 27.223 | 397.885 ± 27.461 | 100 ± 0 | 100 ± 0 |

All 3 scored runs matched the independent graph, including every digest and edge. Final PEL, delivery bindings and unpublished outbox were zero. This directly tests exact admission and persistence on this graph. Other web workloads can have different failure and HTTP characteristics.

![Full-corpus reconciliation](../experiments/results/figures/fig01-correctness.png)

[Full-corpus reconciliation · SVG](../experiments/results/figures/fig01-correctness.svg)

## E2. Network concurrency and parallel parsing

**Question**　How do the IO model and executor choice affect cost at equal work?

**Hypothesis**　The crossover can depend on network concurrency, document size and startup costs.

**Comparison**　Both HTTP clients make the same 2,048 requests across 512 distinct URLs from a loopback SimWeb with 25 ms response delay. Four concurrency limits use identical timeout, per-host rate/concurrency and body checks. Parsing uses 256 jobs of identical input per load, including the same byte/hash/link verification. Larger documents replicate real link subtrees. Cold timing includes executor startup, dispatch, transfer and teardown. Warm timing reuses the executor.

| Condition | Valid / attempts | GET/s | Success (%) | P95 (ms) | Client RSS (MiB) | Peak requests | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- |
| io-async-10 | 3/3 | 263.383 ± 4.449 | 100 ± 0 | 51.852 ± 2.7 | 52.44 ± 0.188 | 10 ± 0 | 0 ± 0 |
| io-thread-10 | 3/3 | 241.159 ± 17.573 | 100 ± 0 | 53.991 ± 1.707 | 54.441 ± 0.134 | 10 ± 0 | 0 ± 0 |
| io-async-50 | 3/3 | 668.753 ± 23.934 | 100 ± 0 | 166.318 ± 12.524 | 55.431 ± 0.16 | 42 ± 2.646 | 0 ± 0 |
| io-thread-50 | 3/3 | 500.344 ± 31.382 | 100 ± 0 | 547.684 ± 1.43 | 56.408 ± 0.205 | 50 ± 0 | 0 ± 0 |
| io-async-200 | 3/3 | 661.557 ± 68.683 | 100 ± 0 | 819.236 ± 134.394 | 65.884 ± 0.205 | 115.333 ± 18.556 | 0 ± 0 |
| io-thread-200 | 3/3 | 822.047 ± 28.068 | 100 ± 0 | 898.549 ± 251.685 | 62.184 ± 0.225 | 95.667 ± 0.577 | 0 ± 0 |
| io-async-500 | 3/3 | 564.45 ± 19.35 | 100 ± 0 | 1,835.152 ± 127.16 | 83.195 ± 0.508 | 194 ± 8.185 | 0 ± 0 |
| io-thread-500 | 3/3 | 832.776 ± 18.219 | 100 ± 0 | 997.387 ± 59.093 | 72.414 ± 0.010335 | 118.667 ± 7.371 | 0 ± 0 |

Async/thread mean successful throughput ratios at the requested concurrency levels were 10: 1.092×, 50: 1.337×, 200: 0.805×, 500: 0.678×. Read these alongside achieved concurrency, success rates and server load. The HTTP/1.0 thread-per-request origin is a potential shared limit.

The observed throughput ranking changed with the budget. Async had the higher mean at 10, 50, while the thread pool led at 200, 500. At the largest budget of 500 the mean achieved peak was 194 concurrent requests for async and 118.667 for threads. The corresponding mean successful-response P95s were 1,835.152 and 997.387 ms. These runs jointly measure client scheduling, HTTP libraries, local TCP, host budgets and the shared origin. They do not identify a single cause of the crossover.

| Condition | Valid / attempts | Cold docs/s | Warm docs/s | Warm speedup | Cold peak RSS (MiB) |
| --- | --- | --- | --- | --- | --- |
| parse-small-sync-1 | 3/3 | 2,265.768 ± 30.65 | 2,237.802 ± 21.477 | 1 ± 0.0095975 | 51.456 ± 0.344 |
| parse-small-thread-1 | 3/3 | 2,023.957 ± 133.065 | 2,052.047 ± 132.624 | 0.917 ± 0.059265 | 51.098 ± 0.394 |
| parse-small-thread-2 | 3/3 | 1,928.698 ± 208.671 | 2,019.13 ± 157.342 | 0.902 ± 0.070311 | 50.962 ± 0.339 |
| parse-small-thread-4 | 3/3 | 1,910.845 ± 125.023 | 2,115.39 ± 10.903 | 0.945 ± 0.0048721 | 51.913 ± 0.499 |
| parse-small-thread-8 | 3/3 | 1,940.973 ± 213.046 | 2,143.541 ± 31.469 | 0.958 ± 0.014062 | 52.046 ± 0.040091 |
| parse-small-process-1 | 3/3 | 322.933 ± 11.246 | 1,555.444 ± 14.865 | 0.695 ± 0.0066426 | 99.259 ± 1.231 |
| parse-small-process-2 | 3/3 | 295.49 ± 5.115 | 2,544.853 ± 158.886 | 1.137 ± 0.071001 | 146.177 ± 0.284 |
| parse-small-process-4 | 3/3 | 261.79 ± 4.039 | 5,461.178 ± 264.92 | 2.44 ± 0.118 | 236.727 ± 5.34 |
| parse-small-process-8 | 3/3 | 185.841 ± 5.732 | 5,365.894 ± 121.212 | 2.398 ± 0.054165 | 423.288 ± 0.92 |
| parse-large-sync-1 | 3/3 | 159.734 ± 1.511 | 161.77 ± 3.192 | 1 ± 0.019732 | 60.661 ± 0.367 |
| parse-large-thread-1 | 3/3 | 162.596 ± 4.631 | 161.418 ± 4.867 | 0.998 ± 0.030084 | 60.962 ± 0.152 |
| parse-large-thread-2 | 3/3 | 176.59 ± 4.336 | 177.714 ± 8.427 | 1.099 ± 0.052094 | 61.54 ± 0.299 |
| parse-large-thread-4 | 3/3 | 185.825 ± 2.427 | 186.183 ± 2.791 | 1.151 ± 0.017252 | 61.88 ± 0.826 |
| parse-large-thread-8 | 3/3 | 194.916 ± 0.69 | 196.111 ± 0.451 | 1.212 ± 0.0027871 | 62.99 ± 0.731 |
| parse-large-process-1 | 3/3 | 121.121 ± 1.129 | 169.866 ± 1.975 | 1.05 ± 0.012211 | 109.331 ± 0.219 |
| parse-large-process-2 | 3/3 | 152.906 ± 4.143 | 285.474 ± 3.582 | 1.765 ± 0.022141 | 156.624 ± 0.15 |
| parse-large-process-4 | 3/3 | 173.708 ± 2.545 | 451.6 ± 9.28 | 2.792 ± 0.057367 | 250.526 ± 0.263 |
| parse-large-process-8 | 3/3 | 149.869 ± 4.292 | 619.586 ± 85.322 | 3.83 ± 0.527 | 440.333 ± 1.121 |

For small documents the largest measured mean warm throughput was 5,461.178 documents/s with parse-small-process-4.

The same executor delivered 261.79 documents/s with startup included. Its warm rate relative to direct synchronous parsing was 2.44×. Across the entire cold matrix the highest mean was 2,265.768 documents/s with parse-small-sync-1. The cold batch contains 256 documents.

For large documents the largest measured mean warm throughput was 619.586 documents/s with parse-large-process-8.

The same executor delivered 149.869 documents/s with startup included. Its warm rate relative to direct synchronous parsing was 3.83×. Across the entire cold matrix the highest mean was 194.916 documents/s with parse-large-thread-8. The cold batch contains 256 documents.

lxml uses native code, while Python extraction, executor scheduling and process serialization still cost time. These trials measure their joint effect. RSS sums the sampled parent and descendants and can count shared pages twice. Server CPU, request errors and small sample sizes limit inference.

![HTTP throughput, memory and latency](../experiments/results/figures/fig02-io.png)

[HTTP throughput, memory and latency · SVG](../experiments/results/figures/fig02-io.svg)

![Cold and warm parser throughput](../experiments/results/figures/fig04-parser.png)

[Cold and warm parser throughput · SVG](../experiments/results/figures/fig04-parser.svg)

![Parser speedup and memory](../experiments/results/figures/fig04b-parser-resources.png)

[Parser speedup and memory · SVG](../experiments/results/figures/fig04b-parser-resources.svg)

## E3. Horizontal scaling

**Question**　Where does throughput depart from ideal scaling?

**Hypothesis**　Shared resources, load skew and BFS barriers may limit gains.

**Comparison**　Pair one Fetcher with one Parser. Grow from 1 to 8 pairs on the same 20,000-page, 200-host graph with fixed per-node budgets. All allocated workers must contribute SQL results.

| Condition | Valid / attempts | Pages/s | Speedup (×) | Efficiency (%) | Peak backlog | Maximum Fetcher share (%) | Redis CPU cores | PostgreSQL CPU cores |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| n1 | 3/3 | 172.511 ± 2.654 | 1 ± 0.015387 | 100 ± 1.539 | 258 ± 4 | 100 ± 0 | 0.208 ± 0.0010525 | 0.27 ± 0.0079722 |
| n2 | 3/3 | 279.602 ± 6.454 | 1.621 ± 0.03741 | 81.039 ± 1.871 | 258.667 ± 4.041 | 57 ± 1.732 | 0.344 ± 0.010391 | 0.668 ± 0.0024343 |
| n4 | 3/3 | 396.69 ± 6.375 | 2.3 ± 0.036955 | 57.488 ± 0.924 | 273.667 ± 1.528 | 31 ± 0.866 | 0.485 ± 0.0179 | 1.668 ± 0.096556 |
| n8 | 3/3 | 505.307 ± 12.908 | 2.929 ± 0.074823 | 36.614 ± 0.935 | 244.667 ± 3.055 | 19 ± 0.866 | 0.673 ± 0.066574 | 3.5 ± 0.393 |

Speedup divides by mean one-pair throughput, efficiency divides again by pair count. The total HTTP budget grows from 8 to 64 and total parser threads from 4 to 32. The same host also runs Redis, PostgreSQL and SimWeb. CPU occupancy, protocol synchronization and imbalance offer competing explanations. This design estimates the whole-system scaling curve.

Eight pairs achieved 2.929× against the ideal 8× reference.

Across the two endpoints mean rates changed from 172.511 to 505.307 pages/s. Redis occupied 0.208 and 0.673 sampled CPU cores respectively. Corresponding PostgreSQL loads were 0.27 and 3.5 cores. The shared services handle delivery and persistence throughout the run. The experiment did not isolate the contribution of any single service to elapsed time.

![Single-host scaling](../experiments/results/figures/fig05-scale.png)

[Single-host scaling · SVG](../experiments/results/figures/fig05-scale.svg)

![Shared services and queue load](../experiments/results/figures/fig06-resources.png)

[Shared services and queue load · SVG](../experiments/results/figures/fig06-resources.svg)

Fresh Compose projects also produce fresh Fetcher hostnames. These identities enter the hash ring, so page ownership can differ between repetitions at equal replica counts despite identical host-to-partition mappings. Per-node SQL page counts quantify this source of dispersion.

## E4. Recovery after a worker kill

**Question**　Can a healthy session complete each interrupted delivery, and how long does transfer take?

**Hypothesis**　Membership and ownership expiration contribute to recovery time.

**Comparison**　On the same 20,000-page workload, arm at 20% progress, pause to inventory the real PEL, then kill one Fetcher or Parser without restart. Compare with four paired workers and no fault. Match each original stream, entry, task and stale session to successor claim and completion, including token for Fetchers.

| Condition | Valid / attempts | Crawl (s) | Detection (s) | Authority (s) | First completed (s) | Drain (s) | Recovered entries | Duplicate GETs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| control | 3/3 | 51.87 ± 2.525 | — | — | — | — | — | 0 ± 0 |
| fetcher | 3/3 | 53.617 ± 1.278 | 9.68 ± 0.633 | 13.3 ± 1.247 | 13.475 ± 1.371 | 14.154 ± 1.364 | 3.333 ± 4.041 | 0.667 ± 1.155 |
| parser | 3/3 | 59.657 ± 0.894 | 9.568 ± 0.47 | 9.568 ± 0.47 | 9.614 ± 0.472 | 9.614 ± 0.472 | 1 ± 0 | 0 ± 0 |

The Fetcher checkpoint holds a delivered Frontier entry before its HTTP call. The Parser checkpoint holds a delivered Pages entry before persistence. Other in-flight work can finish or be interrupted. Latencies start at the pre-injection Redis sample. The subsequent freeze-confirmed and kill-confirmed timestamps record the injection interval. Recovery records name the original and successor and contain paired claim and completion events. SimWeb measures duplicate physical requests independently of SQL.

For the fetcher, expiry detection accounted for 9.68 s on average. Mean time from detection to successor authority was 3.62 s and from grant to the first completed original delivery 0.175 s. Membership detection and lease grants are separate events on the same Redis clock and can be recorded in a different order.

For the parser, expiry detection accounted for 9.568 s on average. Mean time from detection to successor authority was 0 s and from grant to the first completed original delivery 0.046 s. Membership detection and lease grants are separate events on the same Redis clock and can be recorded in a different order.

![Worker loss and recovery time](../experiments/results/figures/fig07-fault.png)

[Worker loss and recovery time · SVG](../experiments/results/figures/fig07-fault.svg)

![Throughput and queues during handoff](../experiments/results/figures/fig08-fault-timeline.png)

[Throughput and queues during handoff · SVG](../experiments/results/figures/fig08-fault-timeline.svg)

Across 6 kill runs, successors completed all 13 identified original deliveries. SimWeb counted 2 repeated physical page requests. Independent scoring found 0 duplicate SQL pages and 0 duplicate edges.

### Sensitivity to expiry periods

This separately preregistered comparison reuses the three default Fetcher-kill trials. Short and long regimes add three independent trials each. The membership and lease TTLs change together while heartbeat and renewal cadence remain constant. Supplemental runs followed the main blocks. [Protocol](../experiments/e4-ttl.md)

| Regime | Member / lease (s) | n | Detection (s) | Authority (s) | Drain (s) | Heartbeats/s | Lease renewals/s | Other expired sessions |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| short | 6 / 9 | 3 | 4.789 ± 0.51 | 8.081 ± 1.321 | 10.335 ± 1.733 | 1.776 ± 0.016444 | 30.244 ± 3.397 | 0 ± 0 |
| default | 10 / 15 | 3 | 9.68 ± 0.633 | 13.3 ± 1.247 | 14.154 ± 1.364 | 1.778 ± 0.015293 | 30.091 ± 2.611 | 0 ± 0 |
| long | 15 / 22.5 | 3 | 13.943 ± 0.752 | 21.587 ± 1.426 | 22.134 ± 0.946 | 1.738 ± 0.016749 | 38.839 ± 1.883 | 0 ± 0 |

Mean time to complete all original deliveries was 10.335 s with short expiry periods and 22.134 s with long periods. Heartbeat and renewal intervals remained 2 s and 3 s. Different counts of in-flight deliveries and the separate supplementary block also contribute to variation.

Other expirations count distinct sessions outside the intentionally killed one. These observations cannot estimate a production false-expiry probability or separate the member timeout from the partition timeout. Redis command rate includes both control and data work. Detailed trial values retain the injection and recovery evidence. [TTL trials](../experiments/results/e4-ttl-trials.csv) · [TTL summary](../experiments/results/e4-ttl-summary.csv)

**P7.1 secondary analysis of these same nine trials.** Redis recorded member expiry 42–247 ms after the nominal member deadline. Successors acquired the examined leases 4–252 ms after their deadlines. The plot follows original pending entries through to completion and retains the original P7 sample counts. [Reconstructed timestamps and assumptions](../experiments/supplementary/results/ttl-analysis.md)

![P7.1 reconstruction of authorization expiry and completion of the original deliveries](../experiments/supplementary/results/ttl-timeline.png)

## E5. Ownership migration and balance

**Question**　How much ownership moves, and is balanced partition count enough?

**Hypothesis**　A ring restricts transfers to owners joining or leaving. More virtual nodes may improve balance.

**Comparison**　Use 64 partitions and three prespecified naming cohorts. Compare modulo with 1, 8, 32, 128 and 256 virtual nodes for three membership transitions. Use actual scored formal host/page weights. Three separate live 4→5→4 trials measure assignment-to-settlement time.

| Condition | Valid / attempts | Moved (%) | Partition CV | Host CV | Page CV | Unrelated swaps |
| --- | --- | --- | --- | --- | --- | --- |
| 2-3-modulo | 3/3 | 65.625 ± 0 | 0.022097 ± 0 | 0.046368 ± 0 | 0.046368 ± 0 | 21 ± 0 |
| 2-3-ring-1 | 3/3 | 32.812 ± 47.522 | 1.14 ± 0.117 | 1.133 ± 0.112 | 1.133 ± 0.112 | 0 ± 0 |
| 2-3-ring-8 | 3/3 | 37.5 ± 11.797 | 0.207 ± 0.102 | 0.203 ± 0.078485 | 0.203 ± 0.078485 | 0 ± 0 |
| 2-3-ring-32 | 3/3 | 30.208 ± 7.864 | 0.276 ± 0.184 | 0.287 ± 0.227 | 0.287 ± 0.227 | 0 ± 0 |
| 2-3-ring-128 | 3/3 | 32.292 ± 6.505 | 0.185 ± 0.101 | 0.224 ± 0.107 | 0.224 ± 0.107 | 0 ± 0 |
| 2-3-ring-256 | 3/3 | 32.292 ± 6.315 | 0.181 ± 0 | 0.26 ± 0.07715 | 0.26 ± 0.07715 | 0 ± 0 |
| 4-5-modulo | 3/3 | 75 ± 0 | 0.03125 ± 0 | 0.179 ± 0 | 0.179 ± 0 | 36 ± 0 |
| 4-5-ring-1 | 3/3 | 56.25 ± 12.5 | 0.988 ± 0.232 | 1.017 ± 0.22 | 1.017 ± 0.22 | 0 ± 0 |
| 4-5-ring-8 | 3/3 | 22.396 ± 3.608 | 0.329 ± 0.070425 | 0.392 ± 0.057237 | 0.392 ± 0.057237 | 0 ± 0 |
| 4-5-ring-32 | 3/3 | 29.688 ± 7.16 | 0.425 ± 0.053266 | 0.455 ± 0.136 | 0.455 ± 0.136 | 0 ± 0 |
| 4-5-ring-128 | 3/3 | 25.521 ± 0.902 | 0.245 ± 0.082887 | 0.298 ± 0.143 | 0.298 ± 0.143 | 0 ± 0 |
| 4-5-ring-256 | 3/3 | 19.271 ± 2.387 | 0.197 ± 0.039953 | 0.302 ± 0.063725 | 0.302 ± 0.063725 | 0 ± 0 |
| 5-4-modulo | 3/3 | 75 ± 0 | 0 ± 0 | 0.115 ± 0 | 0.115 ± 0 | 36 ± 0 |
| 5-4-ring-1 | 3/3 | 56.25 ± 12.5 | 1.084 ± 0.191 | 1.092 ± 0.188 | 1.092 ± 0.188 | 0 ± 0 |
| 5-4-ring-8 | 3/3 | 22.396 ± 3.608 | 0.237 ± 0.123 | 0.293 ± 0.088508 | 0.293 ± 0.088508 | 0 ± 0 |
| 5-4-ring-32 | 3/3 | 29.688 ± 7.16 | 0.407 ± 0.089698 | 0.475 ± 0.15 | 0.475 ± 0.15 | 0 ± 0 |
| 5-4-ring-128 | 3/3 | 25.521 ± 0.902 | 0.302 ± 0.042407 | 0.336 ± 0.059634 | 0.336 ± 0.059634 | 0 ± 0 |
| 5-4-ring-256 | 3/3 | 19.271 ± 2.387 | 0.234 ± 0.081979 | 0.335 ± 0.132 | 0.335 ± 0.132 | 0 ± 0 |

| Condition | Valid / attempts | 4→5 moved | 4→5 (s) | 5→4 moved | 5→4 (s) | New worker pages |
| --- | --- | --- | --- | --- | --- | --- |
| resize | 3/3 | 11 ± 1 | 0.376 ± 0.069635 | 11 ± 1 | 0.218 ± 0.052887 | 1,210.333 ± 378.663 |

At 4→5 nodes the 128-vnode ring moved 25.521% of partitions versus 75% with modulo. Ideal uniform references are 20% and 80%. Each cohort is deterministic and 64 discrete partitions give finite-input variation. During these authority transfers Redis stream data stays in place.

After adding the fifth node, mean partition-count CV was 0.988 with one virtual node and 0.245 with 128. Weighting the same 128-vnode allocations by the formal graph's page counts yielded CV 0.298. Only 200 distinct hosts occupy the 64 partitions.

![Migration and allocation imbalance](../experiments/results/figures/fig09-hashing.png)

[Migration and allocation imbalance · SVG](../experiments/results/figures/fig09-hashing.svg)

![Observed partition handoffs](../experiments/results/figures/fig10-handoffs.png)

[Observed partition handoffs · SVG](../experiments/results/figures/fig10-handoffs.svg)

## E6. Elastic capacity and time

**Question**　How does KEDA trade completion time against replica occupancy?

**Hypothesis**　Elastic capacity may trade some fixed-four speed for lower occupancy.

**Comparison**　Compare fixed 1, fixed 4 and KEDA 1–4 Parsers. All use three Fetchers, one parser worker and one prefetch per Pod, 120 ms additional batch delay, the same 2,400-page graph, source, CPU budgets and sealed seeds. KEDA controls only the elastic group, with its lag, PEL and lag freshness guards active.

| Condition | Valid / attempts | Business (s) | Pages/s | Peak Ready Pods | Peak backlog | Desired, business (replica·s) | Desired, +90 s (replica·s) | Actual Pod·s, +90 s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fixed-1 | 3/3 | 309.78 ± 0.469 | 7.747 ± 0.011735 | 1 ± 0 | 274 ± 2.646 | 309.78 ± 0.469 | 399.78 ± 0.469 | 399.78 ± 0.469 |
| fixed-4 | 3/3 | 79.22 ± 0.152 | 30.296 ± 0.058314 | 4 ± 0 | 268 ± 1.732 | 316.879 ± 0.609 | 676.879 ± 0.609 | 676.879 ± 0.609 |
| elastic | 3/3 | 86.204 ± 0.163 | 27.841 ± 0.052589 | 4 ± 0 | 265.667 ± 5.132 | 316.311 ± 0.577 | 536.938 ± 0.217 | 536.938 ± 0.217 |

Mean desired replica occupancy for KEDA over business time plus a common 90 s tail was 536.938 replica·s. Its relative change from the Fixed-4 mean was -20.674%. These integrals use left-step observations. Actual Pod and active-session integrals are retained separately. The synthetic batch wait is part of the workload.

During crawling alone, mean desired occupancy was only 0.179% below Fixed-4. Most of the measured saving accrued during the common observation tail. Mean time from the first observed over-target sample to increased desired replicas was 6.031 s. Newly added Parsers first completed work 1.47 s after the desired count rose. Sampling and readiness probes determine the resolution of those milestones.

Elastic completion time differed by -72.173% from Fixed-1 and 8.816% from Fixed-4. A positive difference denotes a longer elapsed time.

![Parser capacity, throughput and backlog](../experiments/results/figures/fig11-autoscaling.png)

[Parser capacity, throughput and backlog · SVG](../experiments/results/figures/fig11-autoscaling.svg)

![Elapsed time versus replica-seconds](../experiments/results/figures/fig12-elastic-tradeoff.png)

[Elapsed time versus replica-seconds · SVG](../experiments/results/figures/fig12-elastic-tradeoff.svg)

### Supplementary run without injected delay

Zero-delay observation `E6-natural-o1` completed 2,400 pages and 48,002 edges in 18.478 s. Peak desired and Ready Parsers were 4 and 4. Peak measured lag + PEL was 256. This single observation has no zero-delay fixed-capacity control to quantify a speedup. [Protocol](../experiments/natural-load.md) · [Measurements](../experiments/results/e6-natural.csv) · [Observed time series](../experiments/results/e6-natural-timeline.csv)

## E7. Exact and probabilistic admission

**Question**　How much memory is saved, and how do false positives affect coverage?

**Hypothesis**　A fixed Bloom key should use fewer bytes and may reject new URLs.

**Comparison**　Each of three independent cohorts inserts 160,000 unique URLs and probes one million disjoint negatives in Redis. Compare SET and NONSCALING filters at 1%, 0.1%, 0.01%. In separate 20,000-page HTTP crawls, the selected Redis structure controls admission. An independent audit logs first-discovery mistakes without repairing them.

| Condition | Valid / attempts | Key (MiB) | B/input URL | Observed FPR (%) | False negatives | Negative probes/s |
| --- | --- | --- | --- | --- | --- | --- |
| exact | 3/3 | 13.986 ± 0 | 91.661 ± 0 | 0 ± 0 | 0 ± 0 | 332,295.277 ± 1,649.861 |
| p01 | 3/3 | 0.183 ± 0 | 1.199 ± 0 | 1.015 ± 0.0017578 | 0 ± 0 | 346,047.614 ± 10,352.677 |
| p001 | 3/3 | 0.274 ± 0 | 1.798 ± 0 | 0.097133 ± 0.0027737 | 0 ± 0 | 347,404.916 ± 3,295.187 |
| p0001 | 3/3 | 0.366 ± 0 | 2.397 ± 0 | 0.0105 ± 0.0011358 | 0 ± 0 | 334,349.826 ± 22,195.99 |

| Condition | Valid / attempts | Coverage (%) | Direct rejections | Never discovered | Missing pages | Missing edges | Duplicate HTTP |
| --- | --- | --- | --- | --- | --- | --- | --- |
| exact | 3/3 | 100 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 |
| p01 | 3/3 | 99.795 ± 0 | 41 ± 0 | 0 ± 0 | 41 ± 0 | 848 ± 0 | 0 ± 0 |
| p001 | 3/3 | 99.995 ± 0 | 1 ± 0 | 0 ± 0 | 1 ± 0 | 15 ± 0 | 0 ± 0 |
| p0001 | 3/3 | 100 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 |

| Target FPR (%) | Ideal bit-array (B) | Ideal hash count | BF.INFO SIZE (B) | MEMORY USAGE (B) |
| --- | --- | --- | --- | --- |
| 1 | 191,701.168 | 6.644 | 191,800 | 191,856 |
| 0.1 | 287,551.751 | 9.966 | 287,648 | 287,704 |
| 0.01 | 383,402.335 | 13.288 | 383,504 | 383,560 |

The continuous optimum sets the number of bits to −n ln(p)/(ln 2)² and the hash count to (m/n) ln 2. Redis reports filter allocation and whole-key memory separately. Query timing includes the batched local Redis client. Negative probes were performed after all attempted insertions. False positives seen while filling a filter have a different denominator.

FPR uses disjoint negative queries as its denominator. Direct coverage loss counts real first discoveries. The offline scorer also counts pages cut off from all observed paths. Bloom's key footprint excludes scheduler and audit storage. Experiments reuse deterministic admission order, so repeated coverage can have zero spread. Exact admission remains the production baseline for complete coverage.

p01: mean Redis key memory was 98.692% below SET in the microbenchmark with 160,000 distinct URL inputs per Redis key. In the separate 20,000-page HTTP traversal that policy missed 41 pages on average.

p001: mean Redis key memory was 98.038% below SET in the microbenchmark with 160,000 distinct URL inputs per Redis key. In the separate 20,000-page HTTP traversal that policy missed 1 pages on average.

p0001: mean Redis key memory was 97.385% below SET in the microbenchmark with 160,000 distinct URL inputs per Redis key. In the separate 20,000-page HTTP traversal that policy missed 0 pages on average.

![Redis key memory and false positives](../experiments/results/figures/fig13-membership.png)

[Redis key memory and false positives · SVG](../experiments/results/figures/fig13-membership.svg)

![Coverage under probabilistic admission](../experiments/results/figures/fig15-bloom-coverage.png)

[Coverage under probabilistic admission · SVG](../experiments/results/figures/fig15-bloom-coverage.svg)

Across all 12 traversals every missing page had itself been discovered and falsely rejected. No page became unreachable solely because all paths to it were blocked. The same site graph and discovery order were used in every replicate. A graph with bottleneck links can propagate a false rejection differently.

## Cross-study interpretation

**Coverage requirements determine admission policy.** E1 reproduced every page across 3 distributed exact runs. In the smaller E7 traversal, exact admission missed 0 pages on average and the 1% filter missed 41. The filter saves memory on a membership key, at the cost measured by this graph's actual HTTP discovery paths.

**Graceful changes and failures require different budgets.** After a planned 4→5 assignment, actual leases settled in 0.376 s on average. After a Fetcher kill, the original deliveries finished in 14.154 s after fault injection. These clocks start at different protocol events. A planned transfer avoids the membership and lease expiry waits involved in recovering an abrupt failure.

**Capacity has a measurable time cost.** E3's eight worker pairs used 36.614% of ideal linear efficiency on a shared machine. Under E6's distinct delayed-parser workload, KEDA used 536.938 desired replica·s and finished in 86.204 s. Decisions about capacity need both elapsed time and occupied replicas. Comparing the two deployments' raw throughput would mix different workloads and budgets.

## Limitations and threats to validity

**Internal validity.** Shuffling within repeat blocks reduces ordering bias. OS caches, background activity, thermal throttling and measurement overhead can still vary. Container CPU and RSS are sampled and can miss short peaks. Fresh state per trial isolates database growth. Timer boundaries and polling error matter for short events. Gate progress and the number of deliveries pinned at injection can vary. The host does not provide verified temperature or throttling telemetry.

**External validity.** All nodes share one physical machine. The deterministic HTML corpus uses HTTP/1.0, closed seeds and global BFS. It does not cover JavaScript rendering, external websites or cross-host network partitions. Redis and PostgreSQL each remain a single failure domain. Replica-seconds measure capacity occupancy, not cloud billing or CPU time. Lease fencing allows repeated physical requests during failures. Monitoring freshness and Kubernetes probes introduce observation delays.

**Statistical scope.** Three replicates support descriptive comparisons. Sample SD conveys observed spread within this environment. Theory-based hash/FPR predictions and observed coverage answer different questions.

## Reproduce the study

To verify the public statistics and redraw all 14 figures from the small published dataset, run the following commands from the repository root.

```sh
python -m pip install -r experiments/requirements-analysis.txt
python scripts/p7_publish.py redraw
```

Use the project Python 3.12 environment and follow the prerequisites in the protocol and study guides. Run one scheduler at a time. Each attempt writes to a new directory. Statistics and figures can be regenerated independently after raw trials are available.

```sh
python scripts/p7.py status
python scripts/p7.py run --experiment E3 --condition n2 --rep 1
python scripts/p7.py verify
python scripts/p7.py analyze
python scripts/p7_report.py
```

[Matrix](../experiments/matrix.toml) · [HTTP & parser benchmark](../experiments/e2.md) · [Bloom measurements](../experiments/e7.md) · [Figure captions and source coordinates](../experiments/results/figures/README.md)
