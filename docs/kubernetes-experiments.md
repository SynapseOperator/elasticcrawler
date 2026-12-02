# Kubernetes experiment evidence

Use the deploy and export commands in [kubernetes.md](kubernetes.md). The experiment controller runs on the workstation with the dedicated kind kubeconfig. Every invocation verifies the context, namespace and run ConfigMap. Kubelet statistics come from the local cluster administrator's read access to the node summary API. Application Pods do not need this permission.

## Starting a trial

Initialize a fresh run with `scripts/p6.py deploy`. Start the evidence collector in one terminal **before** starting Workers in the second terminal. It writes incrementally to `artifacts/p6/<run>/<scenario>/` and exits nonzero if a required observation is missing. Each scenario uses a separate directory and retains earlier evidence. After the collector finishes, run `scripts/p6.py export --run-id <run>` and check the independent `reconciliation.json` before scoring the trial. `park` releases compute resources while retaining the volumes and local results.

| Collector scenario | Deployment | Evidence |
| --- | --- | --- |
| `observe` | Any initialized run | Application counters, Kubernetes placement, lifecycle, actual KEDA external metric values and final SimWeb receiver counters |
| `autoscale` | One Parser initially, KEDA on | Live queue overload, HPA recommendation, extra Pods, new Parser sessions with completed work and automatic return to one remaining Pod |
| `pel-only` | One seed, one Parser, KEDA on | Holds one genuine received Pages message at P4's synchronization point. Waits for zero application lag, positive PEL and a positive native pending external metric, then releases the delivery |
| `resize` | At least two Fetchers | Increases Fetcher replicas after pages commit, waits for a new member to process tasks, reduces replicas and checks draining and lease acquisition events |
| `faults` | At least two Workers of each role | Captures a real Frontier delivery and a real SQL-committed Pages delivery. Force-deletes each matching Pod, correlates each original stream/entry/task ID to an authorized successor and waits for completion |
| `drain` | At least two Parsers; no Parser HPA | Gates one Parser after SQL commit. Sets Pod deletion cost to prefer the gated Pod, scales down one replica, then verifies graceful termination and recovery of the original pending delivery |
| `isolation` | Monitored, KEDA on, sufficiently long run | Stops only this run's Observer and Prometheus, points its two native triggers at a closed port, verifies failed reads and continued business progress, then restores monitoring and checks metric recovery |
| `persistence` | Dedicated initialized and quiescent namespace | Recreates the two StatefulSet Pods, compares Pod and PVC UIDs, the Redis run marker and the committed SQL configuration digest |
| `hosts` | Completed 200-site run, after recording physical request counts | Sends a real request for each logical Host through the SimWeb Service and records status and body length. These diagnostic requests occur after the trial |

For example, the autoscaling workload uses `configs/medium.toml` (2,400 real pages), three Fetchers, one initial Parser, one Parser worker and prefetch of one, and a 120 ms experiment-only batch delay. The delay applies after delivery and keeps heartbeats running. ScaledObject uses a lag target of 16, a pending target of 8 and a maximum of four Parsers. The production profile has no artificial processing delay.

```shell
python scripts/p6_experiments.py autoscale --run-id adaptive --timeout 720
```

Start the Workers and KEDA from the second terminal once the collector is sampling.

```shell
python scripts/p6.py run --run-id adaptive --autoscale --max-parsers 4 --lag-target 16 --pending-target 8
```

## Reading the observations

* `samples.jsonl` records the Redis sample time in milliseconds. Pages lag and pending come from the same consumer group read, while application backlog comes from the logical run counter. External metrics, HPA, Deployment, Pod readiness and member heartbeats have independent sampling times. Missing external metrics carry an error and a null value.
* `resources.jsonl` retains timestamped container-runtime observations from the kubelet for Pods in the selected namespace, including CPU nanocores and memory working set when available. Redis reports its own allocator memory. Per-session Worker RSS and work counts are the most recent application checkpoints.
* `autoscale.json` reports first sampled milestones. The decision interval starts with the first measured over-target sample; Pod-ready and first-work intervals start with the increased Deployment specification. A Worker may commit its first page before the next readiness probe. A BFS layer boundary can briefly clear the queue, so first-empty time measures the first observed zero following scale-up. Samples after completion can show an idle Ready Pod with zero valid application sessions.
* The terminal low-water interval starts at the last continuous period with both native source metrics at or below their own target. The first step-down and final remaining Pod timestamps measure the observed scale-down policy. The last continuous sequence with zero delivery work gives final queue clearance.
* Desired replica-seconds use left-endpoint integration of the Deployment specification over consecutive sample timestamps, including the post-crawl HPA stabilization and scale-down observation. This measures requested replica time, distinct from billed CPU time or the physical lifetime of individual Pods.
* Fault timestamps use Redis TIME immediately before the Kubernetes request. Pod deletion and kubelet kill delivery are asynchronous. `faults.json` preserves all entries observed before deletion and identifies the single synchronized entry whose recovery is proven. The P4 report requires matching run, stream, entry ID, task ID, new session and, for a Fetcher, a newer authorized partition token. A replacement Pod appearing is insufficient evidence of a successful claim.

Each run has its own truth comparison and terminal Redis/SQL export. An HPA recommendation, successful collector exit or zero observed lag alone cannot certify crawl correctness.
