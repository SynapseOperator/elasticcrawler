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

## Rehearse a three-minute Fetcher failover demonstration

Use the medium SimWeb fixture (2,400 pages and 48,002 edges), two Fetchers and two Parsers. The following PowerShell commands run from the repository root after setup, with the virtual environment activated. Use a fresh run ID each time. Warm the services and generate the independent oracle before starting the presentation clock.

```powershell
$run = 'demo-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$env:COMPOSE_PROJECT_NAME = 'elasticcrawler-p4-demo-' + $run
$env:EC_RUN_ID = $run
$env:EC_OBSERVE_RUN = $run
$env:EC_OBSERVATION_PORT = '9108'
$env:EC_TARGET_PAGES = '2400'
$env:SIMWEB_CONFIG = 'configs/medium.toml'
$env:SIMWEB_PORT = '0'
$env:P4_SIMWEB_PORT = '0'
$env:OBSERVER_PORT = '28381'
$env:PROMETHEUS_PORT = '29390'
$env:GRAFANA_PORT = '23300'
$oracle = "artifacts/demo/$run/truth.jsonl"
New-Item -ItemType Directory -Path "artifacts/demo/$run" | Out-Null
python -m elasticcrawler.simweb truth --config configs/medium.toml --output $oracle
docker compose up -d --build --wait simweb redis postgres
docker compose build controller
python scripts/observe.py up --run-id $run
```

Select free loopback ports before starting. Open the Observer at the address printed by the last command. In the same terminal, start the timed run.

```powershell
python scripts/p4.py --project $env:COMPOSE_PROJECT_NAME --run-id $run --scenario fetcher-kill --profile configs/medium.toml --fetchers 2 --parsers 2 --after 36 --timeout 420 --truth $oracle
```

1. Open **Overview**, **Workers** and **Partitions** while pages are being fetched. The runner arms the gate after observing at least 36 successful pages. It checks the target's Compose project, role and run, freezes the original delivery, checks its pending entry and kills that container.
2. In **Recovery**, filter for the exact event kind `recovered`. In the local `artifacts/p4/<run>/recovery.json`, match each original Stream, entry ID and task to the successor session, increased token and completion. Docker exit 137 and restart count zero appear in `final-workers.json`.
3. Open **Runs & reconciliation** after SQL export and observer refresh. Inspect the page/body/edge comparison in `artifacts/runs/<run>/reconciliation.json` and pending work and Outbox counts in `distributed-state.json`. The run clock covers the fault, takeover, SQL export and independent scoring. Warm-up and optional evidence review have separate timings.

If a run misses its gate or the scorer fails, keep that run's files and show a successful rehearsal with its own visible run ID. To score the current export again, use `python -m elasticcrawler.cli reconcile --run "artifacts/runs/$run" --truth $oracle`. To stop this project's services after the demonstration, run `docker compose --profile distributed --profile observability stop` from the same shell. The project volumes and local evidence remain available.
