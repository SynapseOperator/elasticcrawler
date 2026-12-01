# Changelog

## Unreleased — P2

- Add independent Fetcher and Parser replicas communicating through Redis Streams, exact Lua admission, breadth-first layer barriers and an explicit consumer replay command.
- Persist immutable page or failure outcomes, source edges and discovery intents in a PostgreSQL transaction. Export each run for complete independent scoring.
- Add a Compose runner, per-worker HTTP and delivery metrics, and integration tests for concurrent admission, database rollback and replay across storage boundaries.

## P1

- Crawl a self-hosted HTTP corpus with a bounded asyncio pipeline, exact URL admission, robots rules and per-host limits.
- Parse HTML with a shared lxml implementation in a thread or process pool. Record page digests, edges, failures and run metrics.
- Score persisted results independently and reproduce small, medium, fault and parser comparison trials.

## P0

- Add a deterministic virtual-host HTTP corpus with a reachable normal graph and opt-in fault endpoints.
- Add streamed truth export, reachability verification and reproducible full-profile validation.
- Package local SimWeb, Redis and PostgreSQL services with Compose and validate the small profile in CI.
- Document later worker, message, lease and storage contracts.
