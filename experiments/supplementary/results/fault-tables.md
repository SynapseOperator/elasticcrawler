# Worker faults and network treatments by trial

Rows represent independent P7.1 crawls. Times in the recovery table are seconds from the last pre-injection Redis TIME observation. The confirmation interval includes the apparatus delay. A Parser obtains authority when it claims the delivery. A Fetcher receives a new lease first. The final latency ends at the last original delivery’s authorized completion. All accepted runs independently matched every body length, SHA-256 and directed edge, with zero outstanding work, PEL, delivery bindings and unpublished Outbox at closure.

Validated 27 independent runs from 28 finished attempts. The table below retains unsuccessful attempts outside the performance means.

| Failed condition | Replicate | Run ID | Observation |
| --- | --- | --- | --- |
| net-loss | 1 | s71-net-loss-1-9da1231c | Pre-activation ICMP transmission count differed from 100; original count unavailable |

## Original deliveries and successors

| Condition / trial | Pages before fault | Original node | Successor node(s) | Original PEL | Recovered | Duplicate HTTP |
| --- | --- | --- | --- | --- | --- | --- |
| fetcher-pause / 1 | 4741 | 68a9884f69b1 | 2e5cbdb4a61b,cb46e8c844cc | 2 | 2 | 1 |
| fetcher-pause / 2 | 5145 | 289e1df06641 | 9621e09e285f | 1 | 1 | 1 |
| fetcher-pause / 3 | 4871 | 030e533b3221 | 71b41f31578b,9fecff4f5b7b | 8 | 8 | 2 |
| fetcher-kill / 1 | 4734 | 58438fbe9a12 | 4a22edfb54bb,887cb2a42de4 | 3 | 3 | 1 |
| parser-kill / 1 | 5728 | d609c998e50b | 5c80e19f1be2 | 1 | 1 | 0 |
| parser-kill / 2 | 5668 | 9b7682c9b107 | e0a3878a9294 | 1 | 1 | 0 |
| fetcher-kill / 2 | 5462 | ca9237577a3f | 34397607ef7f,49c539c84913 | 2 | 2 | 0 |
| fetcher-kill / 3 | 5410 | 4cd2ba781cb6 | 3be0b37d86e0,a3146deba5d0 | 7 | 7 | 1 |
| parser-kill / 3 | 5378 | 89b3d226773e | 15f3b7133812 | 1 | 1 | 0 |
| parser-kill / 4 | 5642 | 497ec72adf0c | 258e41b673b4 | 1 | 1 | 0 |
| fetcher-kill / 4 | 4689 | d0d144d553a0 | 5ac36d955a0e,ba5f0eff2270,d508644d818a | 8 | 8 | 0 |
| fetcher-kill / 5 | 4970 | ac6c5d2fdd04 | 6b40f8d42462,be83b5258720 | 8 | 8 | 2 |
| parser-kill / 5 | 5458 | 3f8e4b010f68 | 56e3c287a216 | 1 | 1 | 0 |
| parser-kill / 6 | 5514 | 84e8e5545a8c | c5c296738a32 | 1 | 1 | 0 |
| fetcher-kill / 6 | 4674 | b401050b705e | 99fe7fc60b05,fa2ebb7f09d4 | 7 | 7 | 0 |
| redis-partition / 1 | 5937 | 9db6f088644a | 1bd593f47669 | 1 | 1 | 1 |
| redis-partition / 2 | 5134 | c34882fccd0c | 0f44d1566729,26c6d3cc13d2,e4839eef48a9 | 7 | 7 | 2 |
| redis-partition / 3 | 6574 | d552a58e12c7 | f3d76a52a0e5 | 1 | 1 | 1 |

## Recovery timing on the Redis clock

| Condition / trial | Confirmed by (s) | Kill confirmed (s) | Expiry observed (s) | First grant (s) | First claim (s) | First finish (s) | Last finish (s) | Restored (s) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fetcher-pause / 1 | 0.250 | NA | 9.899 | 12.732 | 12.918 | 12.937 | 13.191 | 14.729 |
| fetcher-pause / 2 | 0.265 | NA | 8.250 | 13.962 | 14.031 | 14.081 | 14.081 | 15.495 |
| fetcher-pause / 3 | 0.292 | NA | 9.656 | 14.832 | 14.832 | 14.869 | 16.956 | 18.985 |
| fetcher-kill / 1 | 0.239 | 1.088 | 9.179 | 12.869 | 12.906 | 12.954 | 13.436 | NA |
| parser-kill / 1 | 0.218 | 0.942 | 9.182 | 9.182 | 9.182 | 9.245 | 9.245 | NA |
| parser-kill / 2 | 0.221 | 0.901 | 9.457 | 9.457 | 9.457 | 9.512 | 9.512 | NA |
| fetcher-kill / 2 | 0.250 | 1.028 | 9.938 | 12.945 | 13.162 | 13.219 | 13.380 | NA |
| fetcher-kill / 3 | 0.264 | 1.070 | 8.621 | 12.964 | 12.973 | 13.010 | 14.963 | NA |
| parser-kill / 3 | 0.221 | 0.952 | 8.437 | 8.437 | 8.437 | 8.483 | 8.483 | NA |
| parser-kill / 4 | 0.200 | 0.916 | 8.870 | 8.870 | 8.870 | 8.914 | 8.914 | NA |
| fetcher-kill / 4 | 0.262 | 1.148 | 8.412 | 12.598 | 12.628 | 12.667 | 13.881 | NA |
| fetcher-kill / 5 | 0.289 | 1.108 | 8.965 | 14.170 | 14.536 | 14.580 | 16.095 | NA |
| parser-kill / 5 | 0.240 | 0.977 | 8.482 | 8.482 | 8.482 | 8.526 | 8.526 | NA |
| parser-kill / 6 | 0.238 | 0.958 | 9.039 | 9.039 | 9.039 | 9.092 | 9.092 | NA |
| fetcher-kill / 6 | 0.246 | 1.064 | 9.488 | 12.672 | 12.679 | 12.724 | 15.475 | NA |
| redis-partition / 1 | 0.231 | NA | 10.029 | 12.871 | 12.975 | 13.015 | 13.015 | 16.037 |
| redis-partition / 2 | 0.249 | NA | 9.535 | 13.874 | 13.984 | 14.022 | 15.464 | 18.585 |
| redis-partition / 3 | 0.242 | NA | 8.114 | 14.762 | 15.383 | 15.432 | 15.432 | 18.314 |

A nonempty original batch smaller than the preregistered target of four remains in the denominator. Each original is linked by run, stream, entry, task, old and new session, and original and successor grant or delivery epoch. For a Fetcher, completion is authorized publication plus Frontier ACK. Terminal SQL results are checked separately. [Delivery-level evidence](fault-deliveries.csv)

## Suspended or isolated Fetcher

| Condition / trial | Fetched body (bytes) | Delivery → successor token | Natural server refusals | Controlled before restoration | Controlled after restoration | Old Worker’s last sampled status |
| --- | --- | --- | --- | --- | --- | --- |
| fetcher-pause / 1 | 1277 | 1 → 2 | release=16,validate=1 | read,renew,publish | read,renew,publish | stopped |
| fetcher-pause / 2 | 987 | 1 → 2 | release=14 | read,renew,publish | read,renew,publish | stopped |
| fetcher-pause / 3 | 911 | 1 → 2 | release=20,validate=4 | read,renew,publish | read,renew,publish | stopped |
| redis-partition / 1 | 1146 | 1 → 2 | release=12 | read,renew,publish | read,renew,publish | stopped |
| redis-partition / 2 | 1587 | 1 → 2 | read=17,release=17,validate=1 | read,renew,publish | read,renew,publish | stopped |
| redis-partition / 3 | 1209 | 1 → 2 | release=13 | read,renew,publish | read,renew,publish | stopped |

The retained HTTP response was captured at the Fetcher’s post-fetch synchronization point. The two probes used its original identity. All three operations returned a refusal through the normal authority entry points. The refused publication includes ACK. Natural counts exclude the Redis event IDs of these probes. A stopped Worker sample describes its local final state. A natural release or validate refusal does not establish a natural attempt to publish the fetched response.

## Isolated Fetcher reachability

| Trial | Same live PID before restore | Target Redis PING during cut | Target SimWeb HTTP | Peer Redis PONG | Coordinator Redis PONG | Restored target namespace PONG |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 845701 | TimeoutError | True | True | True | True |
| 2 | 870874 | TimeoutError | True | True | True | True |
| 3 | 895558 | TimeoutError | True | True | True | True |

The amended partition condition gave all four experimental Fetchers 45 s connection and socket timeouts. A 5 s default-timeout pilot exited before restoration. It is excluded from these live-process trials. [Recorded apparatus amendment](../partition-amendment.md)

## SimWeb response-path impairment

| Condition / trial | ICMP received / sent | RTT (ms) | qdisc sent / dropped | Effective drop % | Pages/s | Peak backlog | Client HTTP errors / retries | Server retry / duplicate requests | Uncertain Fetcher Redis replies | Uninjected expirations / claims |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| net-loss / 1 | 99/100 | 50.817 | 12362/119 | 0.953 | 83.36 | 10 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-delay / 1 | 100/100 | 50.804 | 12367/0 | 0.000 | 95.02 | 11 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-baseline / 1 | 100/100 | 0.050 | NA | NA | 150.69 | 24 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-baseline / 2 | 100/100 | 0.044 | NA | NA | 158.17 | 21 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-loss / 2 | 99/100 | 50.829 | 12365/119 | 0.953 | 81.28 | 13 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-delay / 2 | 100/100 | 50.770 | 12367/0 | 0.000 | 92.30 | 13 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-loss / 3 | 99/100 | 50.759 | 12361/119 | 0.954 | 98.02 | 13 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-baseline / 3 | 100/100 | 0.044 | NA | NA | 155.69 | 17 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |
| net-delay / 3 | 100/100 | 50.794 | 12367/0 | 0.000 | 92.29 | 17 | 0 / 0 | 0 / 0 | 0 | 0 / 0 |

ICMP precedes activation. Kernel sent and dropped packet deltas cover the subsequent workload in the SimWeb egress namespace. Drop fraction uses dropped / (sent + dropped). The baseline has no netem rule. The three loss trials reuse netem seed 731, so they measure separate crawls under one loss generator seed. Client errors combine request exceptions. A missing client counter stays NA. Receiver retries and duplicate arrivals are counted independently at SimWeb. Uncertain Fetcher replies cover the instrumented Redis delivery operations. Complete Redis packet-level error counts were unavailable.

## By-condition comparisons

| Condition | Independent runs | Crawl (s) | Pages/s | Detection (s) | Last finish (s) | Probe RTT (ms) | Duplicate HTTP per run |
| --- | --- | --- | --- | --- | --- | --- | --- |
| fetcher-pause | 3 | 52.305 ± 2.224 | 382.826 ± 15.988 | 9.268 ± 0.890 | 14.743 ± 1.968 | NA | 1.333 ± 0.577 |
| fetcher-kill | 6 | 52.931 ± 1.982 | 378.277 ± 13.646 | 9.101 ± 0.562 | 14.538 ± 1.138 | NA | 0.667 ± 0.816 |
| parser-kill | 6 | 57.854 ± 1.933 | 346.020 ± 11.517 | 8.911 ± 0.400 | 8.962 ± 0.405 | NA | 0.000 ± 0.000 |
| redis-partition | 3 | 52.078 ± 2.411 | 384.572 ± 17.348 | 9.226 ± 0.994 | 14.637 ± 1.405 | NA | 1.333 ± 0.577 |
| net-baseline | 3 | 15.505 ± 0.385 | 154.848 ± 3.810 | NA | NA | 0.046 ± 0.003 | 0.000 ± 0.000 |
| net-delay | 3 | 25.754 ± 0.431 | 93.206 ± 1.574 | NA | NA | 50.789 ± 0.017 | 0.000 ± 0.000 |
| net-loss | 3 | 27.602 ± 2.723 | 87.551 ± 9.122 | NA | NA | 50.802 ± 0.037 | 0.000 ± 0.000 |

Summaries are means ± sample SD across independent runs. The prior P7 E4 samples and all apparatus pilots are outside these estimates. [Trial metrics and run IDs](trials.csv) · [Additional audited observations](fault-observations.csv) · [Study controls](../protocol.md) · [Fault instrument](../faults.md)
