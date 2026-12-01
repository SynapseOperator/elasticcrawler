# Distributed data plane and single-partition baseline

P2 turns a seed into HTTP requests, Redis deliveries and durable PostgreSQL results. The same URL normalization, robots checks, timeouts, redirects and parser core are used by the P1 baseline. Each worker has a unique consumer ID and can run in its own container. This guide describes the shared data plane and the P2 single-partition configuration. The default distributed CLI creates a P3 partitioned run. [Run a 64-partition crawl or change membership](partition-leases.md)

## Run a trial

Run the setup command in the README, start Docker, then use the project virtual environment. The runner chooses a fresh run ID unless one is provided.

```sh
python scripts/p2.py --profile configs/small.toml --fetchers 2 --parsers 2
```

Use `--parser-mode process` for a spawn-based process pool. `--concurrency` limits simultaneous fetches per Fetcher and `--prefetch` limits the number of Pages deliveries each Parser can hold. Pass `--truth <path>` to score against an existing matching oracle after SQL export. Otherwise the runner exports truth at that point. Use `configs/medium.toml` for 2,400 pages or `configs/formal.toml` for 160,000. Allow disk space for PostgreSQL tables and indexes, Redis history and AOF, JSONL exports and the scorer. SimWeb and the controller receive the same profile. Each run directory under `artifacts/runs/` belongs to one trial.

The runner uses the selected Compose project, scales the `fetcher` and `parser` services, and starts a one-shot `controller` for each control operation. To run two trials simultaneously use separate Compose project names and loopback ports so each has its own SimWeb profile, containers and volumes. A failed run can leave worker containers running. Inspect their logs and status before operating on them.

For direct control, the controller container exposes the following subcommands. Compose supplies `EC_REDIS_URL`, the libpq `PG*` variables and `EC_RUN_ID`. Give each worker an explicit run ID through its environment. The CLI checks the saved SQL configuration digest against the Redis identity before starting work.

| Command after `docker compose run --rm controller` | Operation |
| --- | --- |
| `migrate` | Apply packaged, numbered SQL files transactionally. Repeated calls preserve existing schema and data. |
| `run-create --partitions 1 --run-id <id> --profile configs/small.toml --revision <git-sha>` | Create or resume matching initialization, admit seeds, seal input and open processing. Start with fresh IDs for independent trials. |
| `run-status --run-id <id>` | Inspect groups, pending work, worker distribution and SQL counts. Exact SQL edge counts scan run data. |
| `run-wait --run-id <id>` | Poll and advance eligible BFS layers, write progress and set the terminal SQL state. Keep this controller active while workers run. |
| `run-cancel --run-id <id>` | Close the run to further work and preserve its state for inspection. |
| `export-run --run-id <id>` | Stream pages, edges and failures from one read-only SQL snapshot. Wait for workers to exit first for complete HTTP metrics. |

For a manually created run, set `EC_RUN_ID` to its ID and start the workers with `docker compose up -d --no-deps --scale fetcher=2 --scale parser=2 fetcher parser`. Use the same project and profile throughout. The runner builds the worker image, starts the stores, executes these steps and performs post-run reconciliation. All load is directed to the project's own SimWeb. SimWeb's HTTP/1.0 thread-per-connection behavior affects throughput.

## Message and storage contracts

The prefix for each Redis key is `ec:{<run_id>}:`. A version 1 task ID is the lowercase hexadecimal SHA-256 of UTF-8 `run_id + "\n" + canonical_url`. The run ID and canonical URL therefore determine one logical task across clients.

| Key suffix | Type and contents |
| --- | --- |
| `meta` | Hash with configuration digest, status, sealed flag, active depth, limits and task counters |
| `frontier:0:<depth>` | Stream read by the `fetchers` group. Each record carries schema version, run ID, task ID, canonical URL, source URL, depth and partition. Seeds have an empty source. |
| `pages` | Stream read by the `parsers` group. Adds requested/effective URLs, status, content type, entity bytes and declared length, fetch attempts and seconds, Fetcher identity and optional error. A nonempty error identifies failed fetches. |
| `admitted`, `states` | Exact URL set and task-ID hash. Active values bind a task stage to a depth and stream entry. Terminal values record success or failure. |
| `layers`, `hosts`, `host_counts` | Unfinished logical tasks per depth, allowed host set and admitted count per host |
| `workers`, `http:requested`, `http:effective` | Per-consumer metric samples, distinct initial page GET targets and distinct successful HTML response URLs |

Each admission script processes up to 128 candidates. It checks run state, parent stage, input scope, quotas, key types and counter formats before creating tasks. New admissions update URL membership, stream entry, task identity, per-layer work and total work in one Redis execution. Repeated discovery can change the duplicate-discovery metric while leaving the logical work count unchanged. A lost reply is handled by resubmission. Redis script errors do not roll back earlier writes. If accounting is inconsistent, preserve the state and diagnose the failed run. `noeviction` is required.

PostgreSQL uses the `ec` schema. All business records, foreign keys and exports are scoped to one run.

| Table | Identity and contents |
| --- | --- |
| `runs` | Run ID, seeds, JSON configuration and digest, code revision, status, start and finish times |
| `outbox` | One row per source task. Stores its stable identity, URL, depth, success/failure and publication timestamp. An index finds unpublished rows. Its committed discovery payload is the source's edge set. |
| `pages` | Primary key (run ID, canonical URL), unique task ID within the run, HTTP and parse metadata, body size and SHA-256, depth, timing and worker identities |
| `edges` | Primary key (run ID, source URL, destination URL). Only the source has a page foreign key, so a destination may be unvisited or outside a quota. |
| `failures` | One terminal error per task, including HTTP status when available, attempts, worker identities and diagnostic detail |

The typed outbox foreign keys enforce mutually exclusive page/failure outcomes. An insert on a previously committed task returns the original decision. Success, all source edges and one outbox record commit together. This stores one bounded intent per page and uses the primary edge index to recover its destinations on replay.

## Delivery and replay

```mermaid
sequenceDiagram
    participant F as Fetcher
    participant R as Redis
    participant P as Parser
    participant D as PostgreSQL
    F->>R: Append binary Pages record, advance stage, ACK Frontier (Lua)
    R->>P: Deliver Pages entry in consumer group
    P->>D: Commit immutable outcome, edges and outbox
    Note over P,D: If the reply is lost, query by run and task ID
    P->>R: Admit committed destinations in bounded batches
    Note over P,R: Partial or unconfirmed publication may be retried
    P->>D: Mark outbox published
    P->>R: Set terminal stage, decrement work, ACK Pages (Lua)
```

Before the SQL commit, rollback leaves the Pages entry pending. After the commit, replay reloads the stored decision and its links. After any partial admissions, resubmit all committed destinations and rely on exact membership. A published outbox lets replay proceed straight to the terminal transition. Fetcher publication and final acknowledgement are each replay-safe Redis transitions. If a process dies after HTTP but before recording its handoff, recovery can repeat the physical request.

For controlled recovery, identify the old consumer in the worker log or group's pending list. Stop its process and verify that it exited. Start the same role against the same run with `fetch-worker --claim-stopped-consumer <old-consumer>` or `parse-worker --claim-stopped-consumer <old-consumer>`. These arguments follow the controller entry point and accept `--run-id <id>`. The worker claims only that retired consumer's entries, then resumes normal reads. If a stage transition already committed, its original entry is already acknowledged. Preserve Redis and SQL data until recovery and inspection are complete.

## Completion and capacity

Input is sealed after all seeds have been admitted. A task stays outstanding through HTTP, parsing, durable recording and derived URL admission. Children accumulate in the next depth's stream. A controller advances the active depth only after the current layer finishes. Before closing a run it checks zero outstanding tasks, layer counts, Pages backlog, lag and pending entries across the groups, along with SQL outcomes and published intents. Run states include `initializing`, `running`, `completed`, `completed_with_failures`, `limited`, `error` and `cancelled`.

Both concurrency and request pacing apply per Fetcher. With N replicas configured for concurrency C, per-host concurrency H and per-host start rate R, aggregate upper budgets are N×C operations globally, N×H operations and approximately N×R starts/second on one host. Scheduling bursts can coincide across replicas. Set conservative budgets against the local target. The high/low water marks pause Fetchers based on logical Pages backlog. Already claimed fetch batches can still finish. Parser prefetch, pool sizes, connections and maximum body size bound active work.

P2 retains stream history, including acknowledged HTML bodies. `XLEN` measures stored history, group lag measures undelivered entries and `XPENDING` measures delivered but unacknowledged work. The water marks limit active backlog. Total Redis and AOF storage grow with the corpus and previous runs. Use the project-scoped volumes for trial isolation and measure actual usage. Routine stopping preserves data. Cancellation can leave in-flight SQL results, pending messages and unpublished intents. Retain that partial state for inspection. A fresh run ID isolates logical records. Retiring a run's data requires an explicit, scoped maintenance decision after inspecting its state and preserving any needed evidence. The runner never clears a shared Redis database or removes database volumes.

## Reading the evidence

The SQL export contains `run.json`, `pages.jsonl`, `edges.jsonl` and `failures.jsonl`. The controller adds `distributed-state.json` with counts, stream/PEL details, pending outbox, worker identities and SQL sizes. `metrics.json` separates actual HTTP sends, robots, redirects, retries, duplicate successful transfers and message redelivery. Initial page GETs exclude robots, redirects and retries. Subtracting the number of distinct initial targets counts repeated physical fetches across nodes. Missing final worker samples may make wire totals unavailable. Task counts per winning Fetcher and Parser are measured from committed outcomes. `progress.jsonl` and `resources.jsonl` contain timestamped samples, so recorded peaks are observed lower bounds. PostgreSQL relation and database footprints include other runs in the same store. The summed per-run row sizes exclude indexes and physical page overhead.

An offline scorer reads the SQL JSONL and matching truth. Check `reconciliation.json` for missing, extra and duplicate records, byte and digest mismatches, complete edge precision/recall and unresolved failures. P2 assumes one available Redis and one available PostgreSQL. P3 adds Host ownership and fencing. Partitioned runs created with `--automatic-recovery` also recover failed Worker deliveries and unpublished SQL intents. Shared storage availability remains a prerequisite. [Recovery protocol](fault-recovery.md)
