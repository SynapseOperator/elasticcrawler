# ElasticCrawler

[English](README.md) · [简体中文](README.zh-CN.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ElasticCrawler studies HTTP discovery, reliable task delivery and recovery using a self-hosted Web corpus. Run the single-node baseline or start independent Fetchers and Parsers that communicate through Redis Streams. PostgreSQL stores the distributed run's results. An offline scorer checks every page, body digest and link against SimWeb's independent truth.

## What runs today

| Component | Available now |
| --- | --- |
| SimWeb | One Python process serves virtual hosts, HTML links, robots rules and repeatable fault scenarios. |
| Oracle and verifier | Export each canonical URL, its response size, digest and outbound links. Traverse the exported graph from the seed. |
| Single node (P1) | Bounded asyncio/aiohttp fetching, exact admission, per-host pacing, robots, lxml thread/process parsing and local JSONL results. |
| Distributed (P2) | Independent Fetcher and Parser replicas, depth-layered consumer groups, atomic URL admission, PostgreSQL pages and edges, a transactional outbox and controlled message replay. |
| Fetcher ownership (P3) | 64 fixed Host partitions, virtual-node ring assignment, live membership, bounded handoff and token-fenced delivery. |
| Automatic recovery (P4) | Surviving Workers reclaim expired deliveries, replay committed SQL outboxes, and close the run after all recovered work finishes. |
| Observability (P5) | A read-only run console, a 64-partition ownership map, a recovery timeline and five provisioned Grafana dashboards backed by Prometheus. |

```mermaid
flowchart LR
    C[Run controller] -->|seeds| F[(Redis frontier by partition and depth)]
    C -->|desired map| L[(Redis leases)]
    L -->|fenced delivery| W
    F --> W[Fetchers]
    W <-->|HTTP| S[SimWeb]
    W --> B[(Redis pages)]
    B --> P[Parsers]
    P -->|transaction| D[(PostgreSQL results and outbox)]
    D -->|committed discoveries via parser| F
    D -->|export| V[Offline scoring]
    T[Matching truth file] --> V
    F --> O[Read-only Observer]
    D --> O
    O --> UI[Run console]
    O --> M[Prometheus]
    M --> G[Grafana]
```

## Quick start

From a checkout with Docker Compose, Python 3.12 and Make, run:

```sh
make setup
make up
make smoke
make crawl
make reconcile
curl --noproxy "*" -H "Host: site-001.sim" http://127.0.0.1:8080/p/0
```

The crawl starts from one seed, then the scorer checks pages, body digests and every edge. The curl command displays the seed’s HTML anchors. The default development profile has 4 hosts and 48 pages. If port 8080 is occupied, set `SIMWEB_PORT` in the generated `.env` and use that port in the URL. Windows users can run `py -3.12 scripts/dev.py setup` and the same script with each target name.

| Command | Purpose |
| --- | --- |
| `make lint` / `make format` | Check or apply Python style |
| `make test` / `make test-p2` | Run all tests or just the distributed checks using real Redis and PostgreSQL |
| `make bench-parser` | Compare sync, thread and process parsing on one captured batch |
| `make truth` | Export the small development corpus |
| `make logs` | Read service logs |
| `make down` | Stop the stack and retain database volumes |

### Run the distributed crawler

From the project virtual environment, run the small profile with two Fetchers and two Parsers.

```sh
python scripts/p3.py --profile configs/small.toml --fetchers 2 --parsers 2
```

Use `.venv/bin/python` on Linux or WSL, or `.\.venv\Scripts\python.exe` in PowerShell if the environment is inactive. The runner migrates the database, admits the seed, waits for all work, exports SQL results and scores the run. Inspect `artifacts/runs/<run_id>/reconciliation.json` for complete page and edge agreement. Use `scripts/p2.py` for the single-partition baseline. [Distributed operator guide](docs/distributed.md) · [Membership and partition leases](docs/partition-leases.md)

### Observe a run

From the active project environment, launch a monitored run with two Fetchers, two Parsers and automatic recovery.

```sh
python scripts/p5.py --profile configs/small.toml --rate 4
```

Open the [run console](http://127.0.0.1:18081), [Grafana](http://127.0.0.1:13000/dashboards) or [Prometheus targets](http://127.0.0.1:19090/targets). The console distinguishes discovered work, corpus target progress and independently scored results. Select a partition to inspect its lease, or filter the timeline to investigate a handoff. [Demo and fault scenarios](docs/demo.md) · [Observation API](docs/observability.md) · [Metrics and units](docs/metrics.md)

| Run overview | Partition ownership |
| --- | --- |
| ![Live workload and queues](docs/images/overview.png) | ![Host partitions and active grants](docs/images/partitions.png) |
| **Grafana queues and backpressure** | **Recovery timeline** |
| ![Measured queue history](docs/images/queues.png) | ![Worker recovery events](docs/images/recovery.png) |

## Reproduce the target

The formal profile contains 200 hosts and 160,000 pages, each with 10–30 outgoing links. A fixed backbone guarantees a path from the seed. Independent traversal verifies the exported graph. Truth is for scoring; the crawler discovers links through HTTP. Small runs and CI use the same generator as the formal profile. Keep raw exports under ignored `artifacts/`. [Crawler usage and metrics](docs/crawler.md) · [SimWeb guide](docs/simweb.md) · [Development](docs/development.md)

## Roadmap

P1–P5 provide the local baseline, distributed crawling, live partition handoffs, automatic Worker recovery and monitoring. P6 deploys the crawler to Kubernetes and uses KEDA to scale Parser replicas from real Redis Streams lag and pending deliveries. [Run on kind](docs/kubernetes.md) · [Autoscaling](docs/autoscaling.md) P7 covers seven quantitative experiments and P8 packages the report and demonstration. [Fault recovery and measurements](docs/fault-recovery.md) · [Roadmap](docs/roadmap.md)

Use the contribution guide to report a bug or propose a change. Original project code and documentation use the MIT license. [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [License](LICENSE)

## Kubernetes autoscaling

In the 2,400-page run shown here, the HPA raised Parser capacity from one Pod to four. Three new Parser sessions processed deliveries. When work drained, capacity returned to one. All 48,002 edges matched the independent oracle.

![Observed Parser replicas, sessions, Pages lag and pending work](docs/images/keda-autoscaling.png)

[Pods · ScaledObject · HPA](docs/images/kubernetes-run.png)

## Quantitative evaluation

Three independent HTTP crawls each matched all 160,000 pages and 3,200,474 directed edges, including body sizes and SHA-256 digests. On the same physical host, increasing from one to eight Fetcher–Parser pairs raised mean throughput from 172.51 to 505.31 pages/s on the separate 20,000-page scaling workload. [Trial data and figures](experiments/results/README.md)

Reproduce the seven studies from their frozen matrix, run one condition, or regenerate the tables and figures from local observations. Each timing or fault condition uses three independent runs. The ring study uses three predefined membership cohorts. [Protocol](experiments/protocol.md) · [Reproduction commands](experiments/README.md) · [Evaluation](docs/evaluation.md)

P7.1 examines PostgreSQL commit cost, the recovery of specific pending deliveries during worker and network failures, and the limits of lease fencing. Its supplementary protocol, datasets and figures are versioned separately. [Supplementary evaluation](docs/supplementary-evaluation.md) · [Reproduction guide](experiments/supplementary/README.md) · [Correctness arguments and model](docs/correctness.md)
