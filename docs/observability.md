# Observing a crawl

One Observer follows one explicitly selected run. Redis supplies the logical work count, BFS layer, member sessions, lease grants, delivery bindings and Stream group state. PostgreSQL supplies durable run metadata, unpublished discoveries and committed results. SimWeb can independently count the requests that reached its HTTP server. A browser or Prometheus scrape reads the Observer's shared sample. Worker and Coordinator processes have no dependency on any monitoring service.

```mermaid
flowchart LR
    W[Workers and Coordinator] --> R[(Redis)]
    W --> D[(PostgreSQL)]
    W --> S[SimWeb]
    R -->|read-only run ACL| O[Observer cache]
    D -->|read-only role| O
    S -->|aggregate arrivals on private port| O
    O -->|JSON| UI[Run console]
    O -->|metrics| P[(Prometheus)]
    P --> G[Grafana]
```

## Reading a live run

The Overview shows successful pages, outstanding work, queue depth and rates. The discovered set grows during the crawl. SimWeb target progress uses its configured page total. Independent coverage, digest agreement and complete edge precision/recall appear after the SQL export is scored.

Workers shows session state and sampled process activity. A worker can die after its last checkpoint. The Redis clock determines session and lease validity. The partition map relates the desired owner to the actual valid grant and lets you inspect each partition's token and work. Owners can hold partitions with no tasks. Recovery lists events with source, timestamp and identity. Counts of logical completions, re-deliveries and physical HTTP arrivals measure different operations.

The five provisioned Grafana dashboards cover the run, queues and persistence, partitions and members, failure recovery and resource use. Grafana queries Prometheus using a provisioned data source. The local deployment grants anonymous Viewer access and publishes the three UI ports on loopback. Prometheus keeps up to seven days or 1 GB of local samples. Select a run to inspect its retained interval. [Metric types, labels and PromQL](metrics.md)

## Query API

| GET route | Response |
| --- | --- |
| `/healthz`, `/readyz` | Observer process status, per-source health and readiness |
| `/metrics` | Prometheus exposition from the current cache |
| `/api/runs?offset=0&limit=25` | SQL run history, selected run ID and next offset |
| `/api/runs/{run_id}` | Run, summary, source health, queues, Workers, partitions and results |
| `/api/runs/{run_id}/{section}` | A single section: summary, workers, partitions, leases, queues or results |
| `/api/runs/{run_id}/events` | Filtered, newest-first event window and opaque next cursor |

Use `kind`, `worker`, `partition`, `from_ms`, `to_ms`, `limit` and `cursor` on the event endpoint. Time bounds use Unix milliseconds. Both list endpoints allow at most 100 records per page. The event window is bounded to 512 recent Redis events. The API validates run IDs and pagination at the HTTP boundary. A historical run can retain SQL results and a local score after its live telemetry has expired.

## Availability and sampling

Sources publish independent timestamps, durations and health states. The API keeps the last successful sample on a transient source error and labels it stale. Unavailable fields stay unknown. Redis collection batches queue and ownership queries and advances a separate cursor through each event stream. PostgreSQL sampling uses read-only transactions, indexed pending-outbox reads, and cached terminal counts. Browsing and scraping the active run share these results. The completed-run scorer is the only source of measured corpus coverage.

The setup command provisions a separate SQL reader and a scoped Redis reader. The Observer mounts the results directory read-only and exposes fixed query routes. The controls that create, resize or stop workers remain in the local CLI. The deployment assumes a trusted, project-local Docker network. The existing business services use Redis's default user within that network. Redis and PostgreSQL remain single storage failure domains.

The Redis observer ACL belongs to the running Redis process. After replacing or restarting Redis, rerun `observe-up` for the selected run to restore its reader credentials. Prometheus and Grafana keep their own data volumes when the monitoring services stop.

The optional internal SimWeb port serves aggregate arrivals at `/observations` on the project network. The original `/__observations` route requires a loopback peer in the SimWeb container and a matching Host. The P4 runner reads it from inside that container. The receiver counts GETs that reached a virtual site, including a repeated GET after an interrupted worker.

## Measured monitoring cost

Three paired Docker Desktop trials used the 2,400-page medium corpus, two Fetchers, two Parsers and 30 requests/s per Host. Redis and SimWeb sampling used a two-second interval, SQL five seconds and Prometheus three seconds. All six SQL exports matched their independent oracle.

| Pair | Monitoring off (s) | Monitoring on (s) | Change in crawl time |
| --- | ---: | ---: | ---: |
| 1 | 18.181 | 18.269 | +0.48% |
| 2 | 17.975 | 17.924 | −0.28% |
| 3 | 18.456 | 18.270 | −1.01% |

The order within the pairs was off/on, on/off and off/on. The three observed peaks were 508, 507 and 508 run-labelled series. These short runs measure the combined effect of collection and host scheduling at this scale. Repeat the trials in the deployment of interest before setting a monitoring budget. [Trial commands and local evidence files](demo.md)

## Parser scaling signal

`elasticcrawler_pages_delivery_work` is the sum of the Pages group's lag and pending count from the same group reply. A missing lag suppresses the series. Use the lag and PEL components to distinguish undispatched work from in-flight or recoverable deliveries. The stream retains past entries, so its length can remain large after every task finishes. In kind, KEDA reads the Redis lag and PEL separately. A freshness guard checks the run-scoped observation before HPA can shrink. The replica exporter reads the named Parser Deployment and HPA. Grafana displays their state alongside active application sessions and delivery work. [Autoscaling](autoscaling.md)
