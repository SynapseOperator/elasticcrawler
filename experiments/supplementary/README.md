# Reproducing P7.1

Use Python 3.12, the P7 project environment, Docker Compose, and a private local SimWeb. Run commands from the repository root using the project virtual environment. The [protocol](protocol.md) and [matrix](matrix.toml) fix the controls for the 39 supplementary crawls. Historical TTL reanalysis and the finite model have separate inputs.

```sh
python scripts/p7_supplementary.py plan
python scripts/p7_supplementary.py pilot --study S3 --condition combined --profile configs/p7-scale.toml
python scripts/p7_supplementary.py run --study S3 --condition baseline --rep 1
python scripts/p7_supplementary.py run
python scripts/p7_supplementary.py status
```

The five blocks are S3 (database factorial), S4Pause (suspended Fetcher), S4Kill (six kills per role), Net (SimWeb response path), and Partition (a single live Fetcher's connection to Redis). The runner creates a project and private stores for each attempt. It retains volumes when stopping that project. Provision local disk for exports and retained volumes. Experiment subnet `10.235.72.0/24` must be available on the Docker host. On Windows use `.\.venv\Scripts\python` in place of `python`.

Raw scores, snapshots, receiver counts, commit timings and container identities are under `artifacts/p7-1/runs/<block>/<condition>/r<replicate>/<run-id>/`. Each attempt has its own journal and log. An interrupted scheduler can be resumed after inspecting its project's state. Valid attempts with their required evidence present are skipped. A completed unsuccessful attempt stays on disk. Record any repair before passing `--retry`. Inspect pilots under `artifacts/p7-1/pilots/`.

```sh
python -m pip install -r experiments/requirements-analysis.txt
python scripts/p7_supplementary.py summarize
python scripts/p7_supplementary.py check-public
python scripts/p7_supplementary.py redraw
python scripts/p71_pg_report.py
python scripts/p71_pg_report.py --from-public
python scripts/p71_fault_tables.py
python scripts/p71_fault_tables.py --from-public
python scripts/p71_ttl.py
python scripts/p71_ttl.py --from-public
python formal/lease-fencing/check.py --help
```

The summary reads closed trial journals, SQL reconciliation, Redis terminal state, runtime image identities and timing boundaries. The public CSVs retain measured values, unsuccessful attempts, missing data and the sample denominator. Redraw uses these compact records; it does not deploy workers. The original 192-observation dataset remains in its own directory. [P7 main evaluation](../../docs/evaluation.md) · [PostgreSQL measurement definitions](postgresql.md) · [Lease model](../../formal/lease-fencing/README.md)

For a future CLI consolidation, keep these scripts as compatibility entry points and share scheduling, evidence validation and publication behind subcommands once their interfaces stabilize. Do not change previously frozen paths or the P7 raw-data schema as part of that work.

The fault study records the original PEL, legal successor and completion, as well as natural and deliberately probed stale-authority outcomes. [Fault instrument, timing and packet-count definitions](faults.md)
