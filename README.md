# ElasticCrawler

[简体中文](README.zh-CN.md) · [Documentation](docs/index.md) · [Reproduction guide](docs/reproduction.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![Kubernetes CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/kubernetes.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/kubernetes.yml) [![MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE) [![GitHub Release](https://img.shields.io/github/v/release/SynapseOperator/elasticcrawler)](https://github.com/SynapseOperator/elasticcrawler/releases/latest)

ElasticCrawler is a distributed-systems teaching and research crawler. A single seed starts an HTTP crawl of a deterministic, self-hosted web. Redis Streams connects independent Fetchers and Parsers. PostgreSQL retains each page, its outgoing edges and its publication intent. **Across three runs, each SQL export matched all 160,000 pages and 3,200,474 directed edges, including every body length and SHA-256 digest.** The scorer reads the truth after discovery. [Methods and measurements](docs/evaluation.md)

```mermaid
flowchart LR
    C[Coordinator] -->|membership and fenced leases| F[Fetchers]
    Q[(Redis Frontier)] -->|partition and BFS depth| F
    F <-->|HTTP| W[SimWeb]
    F -->|publish then ACK Frontier| S[(Redis Pages)]
    S --> P[Parsers]
    P -->|page, edges and outbox transaction| DB[(PostgreSQL)]
    DB -->|committed discoveries via Parser| Q
    DB -->|SQL export| V[Offline verifier]
    T[Independent truth] --> V
    Q --> O[Read-only Observer]
    DB --> O
    O --> UI[Console]
    O --> M[Prometheus]
    M --> G[Grafana]
```

![Live ElasticCrawler console showing partition ownership in the 64-partition run](docs/images/partitions.png)

## Run the 48-page fixture

Use Python 3.12 and Docker with Compose and Linux containers. From the checkout root, these commands create a virtual environment and local credentials, check the services, crawl from a seed and score the results. The small fixture contains 48 pages and 255 directed edges. The last command stops the development services and retains their volumes.

```sh
python scripts/dev.py setup
python scripts/dev.py up
python scripts/dev.py smoke
python scripts/dev.py crawl
python scripts/dev.py reconcile
python scripts/dev.py down
```

To observe distributed discovery and automatic recovery, activate the project environment (`. .venv/bin/activate` on POSIX or `.\.venv\Scripts\Activate.ps1` in PowerShell). Start the monitored runner with two Fetchers and two Parsers.

```sh
python scripts/p5.py --profile configs/small.toml --fetchers 2 --parsers 2 --rate 4
```

Default local endpoints are the [run console](http://127.0.0.1:18081), [Prometheus targets](http://127.0.0.1:19090/targets) and [Grafana dashboards](http://127.0.0.1:13000/dashboards). For a real failure demonstration, isolation settings and shutdown commands, see the [demo guide](docs/demo.md).

## What the measurements show

| Question | Observation |
| --- | --- |
| How does the crawler scale on one host? | One Fetcher–Parser pair averaged 172.511 pages/s. Eight pairs reached 505.307 pages/s, a 2.929× speedup. |
| Can the surviving workers finish an interrupted delivery? | Supplemental kills, pauses and live-process Redis isolation accounted for 61 original deliveries. Successors completed all 61. |
| How much ownership moves when a fifth Fetcher joins? | With 64 partitions, the 128-vnode ring moved 25.521% on average across the three member cohorts. Modulo moved 75%. |
| What does autoscaling save? | On the controlled 120 ms Parser workload, KEDA used 20.674% fewer Pod-seconds than fixed four **including the common 90 s tail**. Business-window Pod-seconds were close. |
| What does probabilistic deduplication cost? | The 1% Bloom key used 191,856 bytes versus 14,665,838 for the exact set in the structure benchmark. On the separate 20,000-page graph, Bloom missed 41 pages per run. |

Read the [seven experiments](docs/evaluation.md), the [supplementary trials and calibration failure](docs/supplementary-evaluation.md), and the [TLC model, counterexamples and recovery witness](formal/lease-fencing/README.md). The studies report independent observations, sample SDs and measurement boundaries.

## Reproduce and inspect

```sh
python -m pip install -r experiments/requirements-analysis.txt
python -m experiments list
python -m experiments plan --experiment scaling
python -m experiments verify
python -m experiments redraw
```

The offline commands regenerate statistics and 19 figure pairs from the published tables. [Mechanism → code → test → evidence](docs/mechanisms.md) · [Architecture](docs/architecture.md) · [Correctness argument](docs/correctness.md) · [Kubernetes and KEDA](docs/kubernetes.md) · [Engineering decisions](docs/decisions.md)

## Reliability boundary

Fault recovery assumes intact Redis and PostgreSQL histories, eventual healthy workers and a running coordinator. A retried HTTP request can reach the server twice. SQL constraints and the outbox preserve one durable business outcome. The multi-instance and kind experiments ran on one physical machine. The default network client timeout and recovery on large Parser pending lists remain documented limits. [Fault model](docs/fault-recovery.md) · [Cross-host deployment status](docs/cross-host-experiment.md)

[Contribute](CONTRIBUTING.md) · [Report a security issue](SECURITY.md) · [MIT license](LICENSE) · [Release history](CHANGELOG.md)
