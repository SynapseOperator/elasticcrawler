# Parser autoscaling

Each run namespace has its own Redis, initialized Pages stream, Parser Deployment and optional ScaledObject. The controller seals the initial seed set. Fetchers discover links over HTTP and publish the resulting bodies to Redis. HPA can add or drain Parsers while the P4 session, outbox and delivery protocols remain authoritative for finishing the run.

## Demand and replica decisions

KEDA chart 2.21.0 creates an autoscaling/v2 HPA for `parser`. Two native Redis Streams triggers address `ec:{<run_id>}:pages` and its `parsers` group. The lag trigger measures undelivered entries. The pending trigger measures delivered entries awaiting acknowledgement. Each uses an independently configurable `AverageValue` target. The group retains stream history after ACK, so stream length does not measure current demand. [Redis Streams scaler](https://keda.sh/docs/2.21/scalers/redis-streams/)

With valid measurements, each trigger proposes a replica count from its observed total divided by its per-Pod target. HPA takes the larger recommendation and applies its bounds, tolerance and rate policies. The two reads can occur at different times. The P5 dashboard separately shows their sum from one group reply as Pages delivery work. Parser minimum capacity is one, including during a quiet BFS layer or while waiting for a recoverable delivery. Workload completion remains a Redis and PostgreSQL protocol decision. [Kubernetes HPA algorithm](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)

The default upper bound is six, with 32 entries per Pod for either target. The ScaledObject polls at five seconds. HPA performs the 1-to-N control loop with its own sync period. Scale-up has a zero-second stabilization window. Scale-down has a 30-second window and can remove at most one Pod per 15 seconds. A Parser receiving SIGTERM drains with its P4 session and retains recoverable pending work. Kubernetes readiness and an active Parser session are recorded independently.

The P6 medium run `adaptive` started with one Parser, reached four under HPA and returned to one Ready Pod. The sampled interval from work above threshold to the first observed upward Deployment change was 5.960 seconds. A new Parser's completed work appeared 2.923 seconds after that change, and its Pod was observed Ready after 4.483 seconds. The Deployment first shrank 21.078 seconds after the final below-target sample. It took another 31.569 seconds to reach one. These measurements include the controller sampling interval. [Experiment methods](kubernetes-experiments.md)

## Unknown demand

Only the run's Pages key is readable by the scaler ACL. The user can connect and issue `INFO`, `XINFO GROUPS` and `XPENDING`. The ACL denies `XLEN`, preventing fallback to history when a group is absent. Initialization verifies known nonnegative lag before applying the ScaledObject. [Pinned scaler implementation](https://github.com/kedacore/keda/blob/v2.21.0/pkg/scalers/redis_streams_scaler.go)

A disposable local Redis and the real external metrics API produced the following readings. An unavailable metric represents an unsuccessful metrics request. These are scaler diagnostics from a fixed-capacity target.

| Redis state | Native lag | Native pending |
|---|---:|---:|
| Empty stream with valid group | 0 | 0 |
| Stream missing | 0 | Unavailable |
| Stream present, group missing | Unavailable | Unavailable |
| Group present, Redis reports null lag | 0 | 0 |
| Two undelivered entries | 2 | 0 |
| Two delivered entries awaiting ACK | 0 | 2 |
| Scaler account disabled | Unavailable | Unavailable |

Redis null lag can therefore appear as zero at KEDA's API. A third trigger named `lag-freshness` protects downscaling. Its run-scoped PromQL checks that the Observer has a numeric nonnegative Pages lag, reported its Redis source healthy and last read Redis within 12 seconds. The result is zero when valid. An empty vector, an unreachable Prometheus or an expired sample produces a metric error with `ignoreNullValues: "false"`. HPA skips a proposed downscale on a missing metric. A known native workload signal can still request more Pods. The guard depends on Prometheus for downscaling. Its observation can trail Redis by a sample and a scrape; the business protocols retain responsibility for recoverable in-flight work. [Prometheus scaler](https://keda.sh/docs/2.21/scalers/prometheus/) · [HPA multiple metrics](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)

## Observe the loop

The five P5 Grafana dashboards and a sixth **Parser autoscaling** dashboard share a provisioned datasource. The replica exporter performs two parallel reads per scrape. Its namespaced ServiceAccount can only GET `deployment/parser` and `horizontalpodautoscaler/keda-hpa-elasticcrawler-parser`. Failed or absent resources have separate availability series. Prometheus samples every three seconds. The dashboard aligns HPA recommendations, Deployment capacity, active Parser sessions, lag, pending, throughput and live Parser process memory.

| Gauge | Meaning |
|---|---|
| `elasticcrawler_kube_parser_replicas{run_id,source}` | Deployment desired, actual or ready replicas and HPA current or desired replicas |
| `elasticcrawler_kube_resource_available{run_id,resource}` | Whether the last GET produced that resource, tracked independently for Deployment and HPA |

An absent HPA is expected for a fixed-size run. A missing DeploymentStatus has no observed replica counts. Once the Deployment controller has observed the object, omitted optional replica counts mean zero. Worker counters describe real registered sessions and completed work. Individual Pods, HPA events and exact session identities are recorded separately by the experiment controller.

## Reproduce

Follow [Kubernetes setup](kubernetes.md) for image loading, storage initialization and KEDA installation. After a monitored run, query every dashboard via the actual Grafana datasource proxy and verify all three Prometheus targets:

```sh
python scripts/p6_monitoring_smoke.py --run-id isolation --require-hpa
```

The native scaler calibration uses a fresh diagnostic namespace, a disposable Redis and a fixed one-replica test target. Its protocol entries exercise error handling. Live autoscaling evidence comes from separate crawls with real HTTP discoveries. To reproduce the native signal diagnostics:

```sh
python scripts/p6_scaler_probe.py --run-id scaler-probe-new
```

For a guarded HPA calibration, initialize a fresh `lag-guard-*` run with the small profile and the two seeds `http://site-001.sim/p/0` and `http://site-002.sim/p/12`. Run `scripts/p6_lag_guard.py --run-id <id>`. Two HTTP responses are published before any Parser consumes them. The tool preserves the original group and entries, temporarily tests an unknown cursor while two standby Pods receive no work, restores the original state and enables actual Parsers. Run the normal wait, export and reconciliation commands for that same run.

In `lag-guard-clean`, the two native metrics returned zero while Redis reported null lag; the guard returned an error. The HPA held the Deployment at two in 20 observations spanning 66.482 seconds. After the known cursor was restored the HPA requested one replica. The same run resumed with real Parsers, and its 48 successful pages and 255 edges matched the independent oracle.

The monitor writes `monitoring-smoke.json` inside the local run evidence directory. Autoscaling records include Redis sample time, HPA observations, actual Pod UIDs and readiness, session work checkpoints, plus the result of independent SQL reconciliation. For a controlled burst, give the initializer legitimate seed URLs or let a wide BFS layer produce genuine deliveries. A reproducible per-batch delay is optional for a dedicated demonstration. P7 E6 should compare fixed and elastic runs at identical source, parser, seed, hardware and rate settings.
