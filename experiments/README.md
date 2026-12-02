# Reproducing the P7 evaluation

The formal schedule comprises 192 observations across seven studies. The 54 deterministic ownership comparisons use three different membership cohorts. Three separate live resize trials measure handoff. All other replication units are independent runs. [Frozen protocol](protocol.md) · [Machine-readable matrix](matrix.toml) · [HTTP and parser apparatus](e2.md) · [Membership and discovery apparatus](e7.md)

Use the repository's Python 3.12 environment, Docker Compose and the dedicated P6 kind cluster. Commands below assume the project virtual environment is active. Build and load the application images at the revision in the matrix before E6. Reserve the local trial subnet `10.235.72.0/24` for the serial Compose studies. Each Compose trial uses fresh volumes. Each E6 run uses a new namespace with its own stores. Keep sufficient free space for the independent truth files, SQL exports and persistent volumes. Inspect active workloads before measurement.

```shell
python scripts/p6.py cluster-status
python scripts/p6.py build-images --revision 9b69ba5df91726825887d9e9dc85c0c64071b0d5
python scripts/p7.py environment
python scripts/p7.py status
python scripts/p7.py run --experiment E3 --condition n2 --rep 1
python scripts/p7.py run
```

The scheduler runs one condition at a time and records starts in `artifacts/p7/execution-order.jsonl`. A failed attempt stops that invocation. Diagnose the saved exit and log, then invoke the same command to resume. New attempts get new run IDs. Passing results with their raw evidence survive resumption. If the scheduler was forcibly terminated, check the project-labelled container or namespace for that attempt before relaunching. Preserve the unfinished trial and its volumes.

Generate tables and figures after collecting data. The reader and plotting commands do not contact SimWeb. Verification checks independent trial identities, the expected number of observations, the raw results and evidence files. Install the pinned plotting dependency only in the analysis environment.

```shell
python -m pip install -r experiments/requirements-analysis.txt
python scripts/p7.py verify
python scripts/p7.py analyze
```

For publication, run `python scripts/p7_publish.py pack` after the complete matrix passes. It writes compact per-attempt measurements, condition counts, summary statistics, sanitized time series and both figure formats to `experiments/results/`. To independently regenerate the figures from a checkout containing that dataset, use `python scripts/p7_publish.py redraw`. This checks every summary row and plotted coordinate without access to the private corpus, Docker or Kubernetes.

`artifacts/p7/<experiment>/<condition>/r<rep>/<run_id>/` contains the command, UTC start and end, local exit evidence, a numeric result, and links to the experiment-specific raw records. Application image IDs are in the Docker or Kubernetes evidence. The Git revision in each attempt identifies the harness checkout. Changes to reporting can change the checkout revision without changing an experiment's executable or image. `trial.seed` is the graph seed or E7-A input cohort. E5 uses the graph seed only for workload weighting and uses the named membership cohort for the comparison.

`formal-host-pages.json` is the 200-row per-host aggregate of the verified P6 formal SQL page export. Each E5 ownership assignment is newly computed. The aggregate can also be regenerated from a complete E1 export with `python scripts/p7_hash.py --weights-from <pages.jsonl>`. The host counts are used only for offline weighting.

Access to the standalone measurement agents is limited to project-owned SimWeb. The E7 crawler uses its own Redis membership key and records exact audit decisions after admission. The deployed crawler continues to use its exact admission protocol.
