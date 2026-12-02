# Kubernetes operator guide

ElasticCrawler runs one crawl per namespace on a local three-node kind cluster. The two worker nodes and the control plane share a physical machine and Docker Engine. Each namespace has its own credentials, storage, Services and run ID. The existing Compose commands continue to use their original volumes and network.

```mermaid
flowchart LR
    I[Initialization Job] --> R[(Redis StatefulSet)]
    C[Coordinator Job] --> R
    F[Fetcher Deployment] <-->|virtual Host via ClusterIP| S[SimWeb Service]
    R -->|partitioned Frontier| F
    F -->|Pages| R
    R -->|consumer group| P[Parser Deployment]
    P -->|outbox and results| DB[(PostgreSQL StatefulSet)]
    P -->|child admissions and ACK| R
    K[KEDA] -->|external metrics| H[HPA]
    H -->|replicas| P
    R --> K
    R --> O[Read-only Observer]
    DB --> O
    O --> M[Prometheus]
    M -->|lag freshness| K
    M --> G[Grafana]
    DB --> E[Export and score Job]
```

## Prepare the cluster

Use Docker with Linux containers, Python 3.12, kubectl 1.36, kind 0.33.0 and Helm 3.19.4. Put the clients on PATH or place kind and Helm under `artifacts/p6/bin`. The runner supplies a private kubeconfig and checks both the node names and Docker's kind cluster label before working on a cluster. Keep the generated kubeconfig private. The release-matched kind node image is pinned by digest. KEDA 2.21 supports Kubernetes 1.34–1.36. [kind release](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0) · [KEDA compatibility matrix](https://keda.sh/docs/2.21/operate/cluster/#kubernetes-compatibility)

```sh
python scripts/p6.py cluster-up
python scripts/p6.py cluster-status
python scripts/p6.py install-keda
python scripts/p6.py build-images
```

If Docker reports that all predefined address pools have been subnetted, select an unused local subnet, create a dedicated bridge and set `KIND_EXPERIMENTAL_DOCKER_NETWORK` to its name before `cluster-up`. The Windows experiment used `elasticcrawler-p6-kind` on `10.235.62.0/24`. Check your own routes and Docker subnets first. The installer loads project images directly into the kind nodes. It uses the current Git commit as the image tag. Build from committed sources, and pass the same `--revision` to deploy when running a previously built image.

## Run and verify

```sh
python scripts/p6.py deploy --run-id example --profile configs/small.toml --fetchers 2 --parsers 2
python scripts/p6.py run --run-id example --autoscale
python scripts/p6.py status --run-id example
python scripts/p6.py export --run-id example
python scripts/p6_verify.py --run-id example
```

These commands work in PowerShell and POSIX shells. Use the project Python environment for local rescoring and experiments. The runner validates the namespace label. A repeat deploy requires the original initialization parameters. Migration and initialization are one-shot Jobs. The latter fixes the profile, seals the seeds and creates the Parser group before workers start. The coordinator Job advances the global BFS barrier and closes the run. Workers keep their pod name as node identity and register a fresh session for each process. The Fetcher resolves the SimWeb Service once to a private ClusterIP. HTTP identity still uses the canonical virtual Host.

The Worker entry point forwards SIGTERM to the P4 process and allows 40 seconds for shutdown. When a run closes, workers become idle; a new Pod starting after closure performs no new admission. Readiness checks the registered session or the completed idle state. Loss of a worker leaves unacknowledged deliveries available to surviving authorized sessions.

Fetchers can be resized independently with `python scripts/p6.py scale-fetchers --run-id example --fetchers 3`. KEDA owns Parser replicas for an autoscaled run. `wait` waits for the same coordinator. `stop-run` explicitly cancels running work. `export` waits for normal closure and copies the SQL export, SimWeb arrival counts and full independent comparison to `artifacts/p6/<run_id>/export/`. A local rescore uses `python scripts/p6.py reconcile --run-id example`.

After export, `python scripts/p6.py park --run-id example` releases compute resources while retaining the PVCs, namespace, Jobs and local evidence. Parking removes the run's ScaledObject. Record natural HPA scale-down before using it. Redis uses AOF and noeviction. PostgreSQL, Redis, the result directory, Prometheus and Grafana have separate PVCs. The default kind storage provider uses node-local data. Preserve the cluster and its node containers to retain that data. This deployment has one authoritative instance of each store.

## Observe a live run

Start each forward in its own terminal. The management console tracks the namespace's configured run.

```sh
python scripts/p6.py port-forward --run-id example --service observer
python scripts/p6.py port-forward --run-id example --service prometheus
python scripts/p6.py port-forward --run-id example --service grafana
```

Open the [console](http://127.0.0.1:28081), [Prometheus](http://127.0.0.1:29090) or [Grafana](http://127.0.0.1:23000). All Services use cluster networking. Port forwards default to loopback. Within the cluster, the Observer reads its scoped Redis ACL, limited SQL grants, received HTTP counters and read-only scores. A separate ServiceAccount reads the named Parser Deployment and HPA. Each Pod uses its own role's credentials. Redis loads its ACL file from an immutable Secret on restart.

For the full acceptance run, substitute `configs/formal.toml` and four Fetchers in the deploy command. Use the accompanying experiment sampler before starting the workers, then run `export`. On a resource-constrained machine, park closed experiments first. Scraping all 160,000 pages, storing the edges, generating the oracle, scoring it and copying the export are separate operations. Use the SQL comparison to judge coverage. [Scaling and failure experiments](autoscaling.md)
