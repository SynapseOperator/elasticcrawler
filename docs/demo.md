# Run the observation demo

Run `make setup` first. Activate the project environment and use the repository root. Each invocation below uses a fresh run ID, an isolated Compose project and the self-hosted SimWeb. The runner enables P4 recovery and 64 partitions, starts the observation services, launches independent workers, waits for closure, exports SQL results, and scores the export. The small profile has 48 pages and 255 edges.

```sh
python scripts/p5.py --profile configs/small.toml --rate 4
python scripts/p5.py --scenario resize --profile configs/demo.toml --rate 3
python scripts/p5.py --scenario faults --profile configs/demo.toml
python scripts/p5.py --scenario backpressure --profile configs/medium.toml --fetchers 4 --parsers 4
python scripts/p5.py --scenario isolation --profile configs/demo.toml
```

Open the [run console](http://127.0.0.1:18081), [Prometheus targets](http://127.0.0.1:19090/targets) and [Grafana dashboards](http://127.0.0.1:13000/dashboards). Override `OBSERVER_PORT`, `PROMETHEUS_PORT` or `GRAFANA_PORT` before startup if needed. The selected addresses are recorded under `artifacts/p5/<run_id>/addresses.json`. To use a second stack choose its own ports and `--project elasticcrawler-p4-p5-<name>`. The `p4` prefix preserves the existing fault runner's project scope check.

The resize scenario adds a Fetcher after measured progress, then removes a replica later in the same run. Open the partition map before and after each event. The faults scenario freezes a real pending delivery, terminates its owner, and waits for surviving workers to recover it. The isolation scenario stops the monitoring services during that process and starts them again against their existing volumes. In the backpressure scenario the P4 runner pauses Parsers, checks the high-water stop and low-water resumption, and scores all records. The demo profile uses the medium corpus with 180 ms of fixed server delay.

For the backpressure display the runner holds Parsers for nine seconds after observing the high watermark and uses a 30-second member TTL for that trial. This gives several three-second Prometheus scrapes time to record the actual backlog. Shorter peaks can fall between scrapes. The Redis events retain the backlog at each pause and resumption.

For a monitoring comparison, run the same profile, worker counts and rate with and without `--without-monitoring`. That option stops only the monitoring services. The independent HTTP arrival counter and business-side recording stay enabled in both conditions. Resource samples with a nonzero Docker stats exit identify partial observations during replica removal.

```sh
python scripts/p5.py --profile configs/medium.toml --without-monitoring
python scripts/p5.py --profile configs/medium.toml
python scripts/p5.py --profile configs/formal.toml --fetchers 4 --parsers 4
```

Read `artifacts/p5/<run_id>/result.json` for the score and terminal work, `samples.jsonl` for API observations, `range.json` for actual samples in Prometheus, and `artifacts/runs/<run_id>/reconciliation.json` for the per-field comparisons. P4 fault evidence is under `artifacts/p4/<run_id>/`. Browsers read live services during a trial. When revisiting Grafana later, select a time range that includes the run.

## Kubernetes experiments

Use the dedicated kind cluster for Parser autoscaling, live Fetcher resizing, Pod failure and persistence experiments. Start the experiment sampler after initialization and before admitting workers to the run. [Deployment and access](kubernetes.md) · [Scaling experiments](autoscaling.md)
