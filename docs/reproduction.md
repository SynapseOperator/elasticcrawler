# Reproduce from a clean checkout

Use a new checkout, Python 3.12 and Docker Compose with Linux containers. The default small profile contains four virtual hosts, 48 pages and 255 directed edges. The experiment scripts are checkout commands. Run them from its root.

## Local services and first HTTP crawl

```sh
git clone https://github.com/SynapseOperator/elasticcrawler.git
cd elasticcrawler
python scripts/dev.py setup
python scripts/dev.py up
python scripts/dev.py smoke
python scripts/dev.py crawl
python scripts/dev.py reconcile
python scripts/dev.py down
```

Setup creates a new virtual environment and credentials from the example. Activate with `source .venv/bin/activate` or `.\.venv\Scripts\Activate.ps1` on Windows before the remaining commands. The scorer compares the observed SQL or single-node export with the matching oracle. Reconciliation outputs and run IDs are under `artifacts/runs/`. Development cleanup retains named volumes. When reproducing alongside another installation, select a unique Compose project and available loopback ports; check the published ports of the running services. Each concurrent project needs its own network and storage. [Compose deployment](distributed.md) · [Observation ports and project isolation](observability.md)

## Monitored distributed recovery

```sh
python scripts/p5.py --project elasticcrawler-p4-p5-repro --profile configs/small.toml --fetchers 2 --parsers 2 --rate 4
python scripts/p4.py --project elasticcrawler-p4-repro --scenario fetcher-kill --profile configs/small.toml --fetchers 2 --parsers 2 --timeout 180
```

Use fresh run IDs (the runners generate them by default). Compare the original pending entry, successor and terminal delivery for the same run in the recovery evidence. The console and Grafana obtain observations independently of the work loop. [Demo commands and service lifecycle](demo.md) · [Recovery evidence](fault-recovery.md)

## Kubernetes and external metrics

Follow the cluster setup, image loading, deploy, run and SQL verification commands for a **new** run. The runner uses a dedicated kind context, namespace labels and a private kubeconfig. Keep the kubeconfig and generated secrets local. `scripts/p6_verify.py` checks real scaler observations, the SQL export and terminal invariants. [Cluster and run commands](kubernetes.md) · [External metrics and freshness](autoscaling.md)

## Recompute existing results without a crawl

```sh
python -m pip install -r experiments/requirements-analysis.txt
python -m experiments verify
python -m experiments summarize
python -m experiments redraw
```

`verify` recalculates the two public statistical reductions; `summarize` retains them in `artifacts/reproduction/primary` and `artifacts/reproduction/supplementary`. `redraw` also writes 14 primary and five supplementary PNG/SVG pairs there. The primary renderer checks the plotted numerical coordinates against the publication. The independent denominators are 192 primary observations, six extra TTL runs, one natural-load observation and 40 supplementary attempts (39 valid, one pre-crawl instrumentation failure). [Primary data](../experiments/results/README.md) · [Supplementary tables](../experiments/supplementary/results)

## Select or resume a measured condition

```sh
python -m experiments list
python -m experiments plan --experiment scaling
python -m experiments status --experiment scaling
python -m experiments run --experiment hashing --condition 4-5-ring-128 --rep 1
```

Only `run` executes the chosen workload. It delegates the condition and repetition to the original scheduler, which owns locking, trial identities, resume semantics and evidence paths. Plan lists the frozen cells; status reflects evidence in **this checkout**. Historical commands such as `python scripts/p7.py status`, `python scripts/p7_supplementary.py check-public`, and `python scripts/p7_publish.py redraw` remain available. The legacy supplementary redraw commands write next to their inputs; the unified command directs those writes to the reproduction folder. [Primary scheduler](../experiments/README.md) · [Supplementary scheduler](../experiments/supplementary/protocol.md)

## Check the lease model

Install Java, obtain the official [TLC v1.7.4 JAR](https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar) and choose a fresh output directory.

```sh
python -m experiments formal-check --jar /path/to/tla2tools.jar --output artifacts/reproduction/tlc-run1
```

The wrapper verifies the pinned JAR digest, runs both safety configurations, two mutations and the recovery witness, and checks the named invariant and expected exit status for each. Keep the five logs and summary together. [Model limits and witness interpretation](../formal/lease-fencing/README.md)
