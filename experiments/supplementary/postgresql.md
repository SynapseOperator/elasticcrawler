# PostgreSQL write-path study

The unit of treatment is an independent SimWeb crawl. The dedicated PostgreSQL 17 instance, database, run ID, Redis state and Parser pool are fresh for every trial. Each Parser holds at most the configured prefetch count across parsing, persistence and child publication.

## What changes

| Condition | Parser session synchronous_commit | Maximum pages per persist transaction |
| --- | --- | ---: |
| baseline | on | 1 |
| async_commit | off | 1 |
| batch_commit | on | 8 |
| combined | off | 8 |

The P7.1 override sets the PostgreSQL instance marker and enables block and WAL I/O timing and the pg_stat_statements module. Only the Parser service receives the session option. Before registering, the experimental Parser holds all four pool connections simultaneously and reads the effective settings and backend PID on each. This also warms the four connections in every cell. A replacement connection inherits the same libpq options. The instance default stays synchronous. Setting the Parser session option affects its page persistence and single-page publication-marking writes. A crash of PostgreSQL or its host can lose acknowledged asynchronous commits. All cells retain fsync and full_page_writes. [PostgreSQL 17 WAL settings](https://www.postgresql.org/docs/17/runtime-config-wal.html)

1. The Parser looks up the immutable decision in ec.outbox. Replay of an unpublished source also reads its committed edges.
2. After parsing, persist inserts the outbox identity, success or failure outcome, and the complete source edges. These operations share one transaction. The original single-page path and the experiment call the same insertion function. The batcher starts its timer on the first ready page and submits the available pages when eight are ready or the timer fires. Lookup and parsing remain concurrent. The timeout bounds the intended coalescing delay; event-loop scheduling or an unavailable database can add elapsed time.
3. Each batch acquires conflicting outbox identities in sorted (run_id, task_id) order. A conflicting insert reads the winner. COMMIT releases all page futures together. On an ambiguous SQL transport failure the writer confirms every requested identity using a fresh transaction. If any is missing, the failed operation stays eligible for Pages redelivery. SQL commits and PEL grants have separate lifetimes.
4. After commit, each task independently admits its children under its own original Pages grant, marks its outbox in a single-page SQL transaction, and invokes the authorized Redis finish/ACK. Parser heartbeats continue while the SQL worker thread is running. Stale readers can complete immutable SQL work before another consumer replays the outbox. The real-service regressions exercise this boundary in tests/p2/test_storage.py and tests/p4/test_parser_recovery.py.

## Measurement dictionary

| Raw field or file | Source and scope |
| --- | --- |
| timings.json and pages_per_second | P7 business window on the Redis server clock, from the initial full-fleet assignment to confirmed running-state closure as observed by the coordinator. |
| postgres-before.json and postgres-after.json | PostgreSQL server timestamps bracket activation and all worker exits. The second snapshot precedes SQL export. These snapshots include controller, monitoring and health checks. Statistics are read without a reset in a fresh instance. |
| database.xact_commit and database.xact_rollback | All transactions in the experimental database, including reads and observer queries. pg_commits_per_second divides the commit delta by the PostgreSQL snapshot interval. |
| wal.wal_write, wal.wal_sync, wal.wal_write_time, wal.wal_sync_time | Instance-wide counts and cumulative milliseconds. The runner verifies track_wal_io_timing and records wal_sync_method. Group commit may satisfy many logical commits with one sync. |
| io | pg_stat_io deltas by backend_type, object and context. Unsupported counters remain null. Block I/O reflects the PostgreSQL interface to the OS. |
| postgres-activity.jsonl | Approximately every two seconds, groups of current connections by role, state, wait type and wait event. Parser-active samples without a wait event are classified separately. Counts across observations are backend-samples; a brief fsync or lock wait may fall between observations. |
| statement_deltas | Normalized SQL identity, calls, accumulated executor milliseconds, rows, buffer activity and generated WAL for core writes, outbox reads and transaction control. Parameter values and page bodies are excluded. Planning time is outside total_exec_time. |
| relation_bytes and index_bytes | Final relation, index and total on-disk footprints. Index size alone cannot attribute additive time to index maintenance. |
| stage_seconds and stage_calls | Parser event-loop monotonic elapsed time around each offloaded lookup, persist transaction, Redis admit, single-page mark and Redis finish call. Includes thread scheduling, network round trips, connection checkout (SQL), and commit on context exit. Timer dwell before submitting a persist batch is outside persist_tx. Durations on different workers and tasks overlap. |
| transaction_sizes | Histogram of successful persist calls by number of pages. Sum of counts gives the number of persist transactions in a normal no-replay trial. The count-weighted sum gives the number of pages. The summarizer checks stage counts against actual exported SQL page counts. |
| parser_pool | Summed Psycopg pool requests, queued requests, acquisition-error events and cumulative queued milliseconds, relative to startup verification. These counters span reads and both kinds of write. Millisecond granularity and overlapping waits matter. |
| resources.jsonl and samples.jsonl | Existing P7 container CPU/memory, Redis command count and CPU, Pages lag/PEL and backlog. Point measurements may miss peaks. |

Retain the twelve independent trial rows and their randomized blocks. Within each block compare on/off at fixed granularity and batch/single at fixed durability. Report the difference of these simple effects as a descriptive interaction. A throughput change from off in this design measures the cost of a different durability acknowledgement policy for both write stages. Batch size is an assigned cap; use the observed histogram for achieved transaction granularity. Database statement time, pool waiting, business elapsed time and sampled CPU measure different quantities. In particular, overlapping Parser elapsed times cannot be added to obtain the critical path. New scaling efficiency would also require a contemporary one-pair run.

PostgreSQL defines cumulative statistics, snapshot lag and I/O counter availability in its [statistics reference](https://www.postgresql.org/docs/17/monitoring-stats.html). Statement counters and normalization rules are documented in the [pg_stat_statements reference](https://www.postgresql.org/docs/17/pgstatstatements.html).
