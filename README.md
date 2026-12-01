# ElasticCrawler

[English](README.md) · [简体中文](README.zh-CN.md)

[![CI](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SynapseOperator/elasticcrawler/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ElasticCrawler is a distributed-systems project investigating how a crawler can discover every reachable page while workers fail, partitions move and parsing capacity changes. **P1 runs a single-node crawler** against SimWeb. It discovers URLs through HTTP, parses HTML in parallel and writes local results that can be checked against the target’s known graph.

## What runs today

| Component | Available now |
| --- | --- |
| SimWeb | One Python process serves virtual hosts, HTML links, robots rules and repeatable fault scenarios. |
| Oracle and verifier | Export each canonical URL, its response size, digest and outbound links. Traverse the exported graph from the seed. |
| Local infrastructure | Compose starts SimWeb, Redis 8 and PostgreSQL with health checks. The stores are reserved for P2. |
| Crawler | Bounded asyncio/aiohttp fetching, exact admission, per-host pacing, robots, lxml thread/process parsing, JSONL results and independent reconciliation. |

```mermaid
flowchart LR
    Client[Single-node crawler] -->|HTTP| S[SimWeb]
    Client -->|pages and edges| V
    Profile[TOML profile and seed] --> S
    Profile --> E[Offline truth export]
    E --> J[JSONL corpus]
    J --> V[Reachability and consistency checks]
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
| `make test` | Run unit and HTTP integration tests |
| `make bench-parser` | Compare sync, thread and process parsing on one captured batch |
| `make truth` | Export the small development corpus |
| `make logs` | Read service logs |
| `make down` | Stop the stack and retain database volumes |

## Reproduce the target

The formal profile contains 200 hosts and 160,000 pages, each with 10–30 outgoing links. A fixed backbone guarantees a path from the seed. Independent traversal verifies the exported graph. Truth is for scoring; the crawler discovers links through HTTP. Small runs and CI use the same generator as the formal profile. Keep raw exports under ignored `artifacts/`. [Crawler usage and metrics](docs/crawler.md) · [SimWeb guide](docs/simweb.md) · [Development](docs/development.md)

## Roadmap

P1 provides single-node fetching and parallel parsing. P2 introduces Streams and persistence. P3–P4 cover partitions, membership, recovery, backpressure and completion. P5–P6 add observability and Kubernetes/KEDA. P7 runs seven quantitative experiments. P8 packages the report and demonstration. [Architecture and proposed interfaces](docs/architecture.md) · [Roadmap and E1–E7](docs/roadmap.md)

Use the contribution guide to report a bug or propose a change. Original project code and documentation use the MIT license. [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [License](LICENSE)
