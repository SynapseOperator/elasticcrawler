# Metric dictionary

The Observer exposes one explicitly selected run at `/metrics`. Names below use the `elasticcrawler_` prefix. Every run metric includes `run_id`. Source and instance metrics omit it. Prometheus scrapes the cached exposition every three seconds. SQL is sampled every ten seconds by default. `EC_SAMPLE_SECONDS` controls the Redis and receiver interval and `EC_SQL_SECONDS` controls SQL. A scrape does no SQL, Redis or HTTP collection.

**Types and lifetime.** Cumulative event and task counts use Prometheus counters with a `_total` suffix. Prometheus `rate()` handles observed decreases. A new run gets a new series. An Observer restart reconstructs logical counters from Redis and withholds the recovery totals until its incremental reader reaches the head of both event streams. Source error counters restart with the Observer. Instance counters restart with Redis. Gauges report a sampled value. Data series from a stale or failed source disappear from the current exposition. The query API also returns the last value with its sample time and freshness.

### Observer and shared infrastructure

| Name | Type and unit | Extra labels | Meaning and origin |
| --- | --- | --- | --- |
| `source_up` | Gauge, 0/1 | source | Collector reached Redis, PostgreSQL or SimWeb. A successful query for an absent run still establishes connectivity. |
| `source_state` | Gauge, one-hot | source, state | One of ok, stale, unavailable, disabled or absent. A disabled receiver has no physical HTTP counts. |
| `source_last_success_timestamp_seconds` | Gauge, Unix seconds | source | Last successful collection time from the Observer clock. |
| `source_collection_seconds` | Gauge, seconds | source | Wall time of the most recent collection attempt. |
| `source_collection_errors_total` | Counter, attempts | source | Exceptions since Observer startup. |
| `redis_used_memory_bytes` | Gauge, bytes | — | Redis INFO allocator usage across the instance. |
| `redis_connected_clients` | Gauge, clients | — | Redis INFO connected clients across the instance. |
| `redis_commands_total` | Counter, commands | — | Redis INFO total commands processed. Includes monitoring and other runs. |
| `redis_cpu_seconds_total` | Counter, seconds | mode | Redis server CPU, user and sys. |
| `postgres_database_bytes` | Gauge, bytes | — | pg_database_size for the connected database, including other runs. |
| `postgres_connections` | Gauge, connections | — | pg_stat_database.numbackends for that database. |

### Logical work and delivery

| Name | Type and unit | Extra labels | Authority and definition |
| --- | --- | --- | --- |
| `run_status` | Gauge, one-hot | status | Redis run state. `running` is 1 only during an active run. |
| `run_admitted_tasks_total`, `run_succeeded_tasks_total`, `run_failed_tasks_total` | Counter, tasks | — | Global per-run Redis counters. A failed HTTP attempt does not by itself create a failed logical task. |
| `run_outstanding_tasks` | Gauge, tasks | — | Redis counts unfinished logical tasks through child admission and outbox completion. |
| `run_bfs_depth`, `run_sealed` | Gauge, layer or 0/1 | — | Redis active BFS layer and closed external seed input. |
| `duplicate_discoveries_total` | Counter, discoveries | — | Exact Redis admission rejected a previously admitted URL. |
| `run_elapsed_seconds` | Gauge, seconds | — | SQL start to last sample during a run, SQL finish minus SQL start after closure. |
| `stream_entries` | Gauge, entries | stage | XLEN. Frontier sums its registered streams. Includes retained acknowledged history. |
| `stream_lag` | Gauge, entries | stage | Redis XINFO GROUPS undelivered messages. Frontier sum requires known lags. |
| `stream_pending` | Gauge, entries | stage | Delivered and unacknowledged entries in the group's PEL. |
| `pages_delivery_work` | Gauge, entries | — | **Parser scaling input**. Pages lag + pending from one XINFO GROUPS reply. Omitted when either value is unknown. |
| `pages_backlog` | Gauge, messages | — | Redis counts accepted fetch results awaiting Parser completion. Sampled separately from the consumer group. |
| `pages_watermark_tasks` | Gauge, messages | bound | Immutable high and low Pages thresholds in the selected run configuration. |
| `bfs_layer_tasks` | Gauge, tasks | layer | Outstanding tasks in the current or next BFS layer. |
| `delivery_bindings`, `recovering_tasks` | Gauge, entries | stage | Number of live protocol bindings or recovery markers for Frontier or Pages. |

Group and authority snapshots are consistent at the documented operation boundary. A concurrent admission or completion can occur between reading the group, Redis logical state and SQL. The Observer does not use a discrepancy across those samples to decide closure. For the success rate use `rate(elasticcrawler_run_succeeded_tasks_total{run_id="my-run"}[30s])`. This is the rate of committed logical successes.

### Membership, partitions and recovery

| Name | Type and unit | Extra labels | Authority and definition |
| --- | --- | --- | --- |
| `configured_partitions` | Gauge, partitions | — | Immutable run partition count. |
| `assignment_generation`, `membership_version` | Gauge, revision | — | Redis control-plane generation and Fetcher membership version. |
| `valid_leases`, `unleased_partitions` | Gauge, partitions | — | Partition lease and matching owner session checked against Redis TIME. |
| `handoff_partitions` | Gauge, partitions | — | Desired and effective owners differ at sample time. Initial assignments or expired leases can contribute. |
| `partition_tasks` | Gauge, items | partition, state | Admitted, completed, outstanding, lag or pending for the fixed partition. |
| `lease_ttl_seconds` | Gauge, seconds | partition | Time remaining for an effective lease. Omitted for unleased partitions. |
| `ownership_events_total` | Counter, events | kind | Redis ownership counters for acquired, renewed, released, plan, moved, expired or acquire_failed. |
| `fetcher_denials_total` | Counter, operations | — | Sum of Redis authority's rejected Fetcher operations. |
| `last_handoff_seconds` | Gauge, seconds | — | Wait recorded by the last completed partition reassignment observed in the Redis event stream. |
| `worker_members` | Gauge, sessions | role, state | Authoritative session counts by role and active, draining, expired, left, inactive or unknown. Stream-only P2 exposes no session counts. P3 registers Fetchers, P4 also registers Parsers. |
| `recovery_history_caught_up` | Gauge, 0/1 | — | Incremental reader has caught up to both Redis event streams. |
| `recovery_events_total` | Counter, events | role, kind | Counts replayed from run-scoped recovery events. Both roles support claim and recovered. Parser adds expired and denied. Fetcher adds backpressure_pause and backpressure_resume. |
| `last_reclaim_to_completion_seconds` | Gauge, seconds | role | Redis event time from a matched claim to its reliable completion. Requires a matching stream, message ID and claiming session. An unavailable pair has no sample. |

The last two latency gauges retain their last observed value. Neither measures process death. Controlled experiment injection brackets and failure-to-detection timing remain in the experiment record. A Grafana annotation marks a positive claim-counter increase within a nine-second sampling window. Precise event times are in the console timeline.

### Worker checkpoints

These are **gauges from live or draining processes**, sampled through Redis. Each has `role` and `rank` labels. Within each role, rank 1 reports the largest checkpointed completed task count. At most 16 ranks per role appear. Ranks may change when loads or membership change. Use the API for node and session identity. An expired process may have lost its final checkpoint. Its historical sample stays in the console and its live rank disappears or is occupied by another process. Adding ranks cannot reproduce the authoritative run success count.

| Name | Unit | Checkpoint |
| --- | --- | --- |
| `worker_completed_tasks`, `worker_deliveries`, `worker_replays` | Tasks or deliveries | Local absolute counts as of the last sample. |
| `worker_http_requests`, `worker_retries` | Requests or retries | Local Fetcher attempts and scheduled HTTP retries. |
| `worker_in_flight`, `worker_peak_batch` | Tasks | Current in-flight tasks and sampled peak batch. |
| `worker_buffer_bytes`, `worker_peak_buffer_bytes` | Bytes | Current batch body size when recorded and sampled peak. |
| `worker_rss_bytes`, `worker_peak_rss_bytes` | Bytes | Process RSS and observed high-water mark. Excludes child processes. |
| `worker_last_sample_timestamp_seconds` | Unix seconds | Checkpoint time from the Worker clock. |
| `worker_owned_partitions` | Partitions | Effective leases attributed to the ranked process. |
| `worker_mean_duration_seconds` | Seconds | Cumulative observed time divided by operations. Adds a stage label for HTTP or parse. Omitted before the first measured operation. |

### SQL results and physical requests

| Name | Type and unit | Extra labels | Measurement |
| --- | --- | --- | --- |
| `outbox_pending`, `outbox_oldest_seconds` | Gauges, intents and seconds | — | Indexed SQL predicate on unpublished intents for this run. With no pending row there is no oldest age. |
| `outbox_published`, `sql_pages`, `sql_edges`, `sql_failures` | Gauges, rows | — | Terminal SQL snapshot, cached for this selected run. |
| `sql_mean_fetch_seconds`, `sql_mean_parse_seconds` | Gauges, seconds | — | Mean of independently stored page durations in the terminal SQL snapshot. |
| `simweb_requests_total` | Counter, receiver arrivals | kind | Page GETs, robots, redirect hops or retries at the instrumented SimWeb. The classes can overlap. |
| `simweb_unique_page_urls` | Gauge, unique targets | — | Distinct requested page targets in the current SimWeb process. |
| `simweb_duplicate_page_requests_total` | Counter, requests | — | Server-side page arrivals minus unique page targets. |

SimWeb HTTP observation is optional. It must identify the selected run. Its counters restart with the fixture process and count arrivals at that process. PostgreSQL and Redis remain the authoritative sources for results and logical work, respectively.

### Retention and cardinality

Prometheus keeps seven days of TSDB data with a one-gigabyte size bound in a project-local volume. One Observer exposes one selected run at a time. Switching runs changes the business series in the current exposition. Prometheus retains earlier samples until expiry. Fixed partition numbers, finite stages, statuses, sources, event types and 16 ranks per role bound cardinality for each run. Detailed task, node and session identities are available through the API and original experiment records. Historical SQL results can outlive Prometheus retention.

The exporter uses the official Python custom-collector interface. Config and rule tests use the same Prometheus executable and rules as the running service. [Collector interface](https://prometheus.github.io/client_python/collector/custom/) · [Prometheus configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/) · [Rule test format](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/) · [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/)

## Kubernetes replica samples

The replica observer reads the namespaced Parser Deployment and its KEDA-managed HPA at scrape time. `elasticcrawler_kube_parser_replicas{run_id,source}` separates desired, actual and Ready replicas from HPA state. `elasticcrawler_kube_resource_available{run_id,resource}` indicates whether the named API object supplied the sample. Missing HPA data omits its replica series. Live Parser membership still comes from Redis session deadlines. The experiment sampler joins these sources on Redis observation time, records physical Pod identity and integrates sampled replica counts in replica-seconds. [Sampling definitions](autoscaling.md)
