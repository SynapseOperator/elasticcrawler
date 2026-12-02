# Development

The optional `observability` profile includes the read-only console, Prometheus and Grafana. Use `python scripts/p5.py --profile configs/small.toml` in the project environment to run the complete monitored small fixture. For an existing run set `EC_RUN_ID` and select its Compose project before running `make observe-up` and `make observe-smoke`. `make observe-down` stops the three monitoring services and retains their volumes. The equivalent Windows entries are `python scripts/dev.py observe-up`, `observe-smoke` and `observe-down`. [Observation guide](observability.md) · [Demo scenarios](demo.md)

Use CPython 3.12, Docker with the Compose plugin, and GNU Make on Linux or WSL. Start Docker Desktop first on Windows. Windows PowerShell also supports the Python entry point below. Commands assume the repository root.

```sh
make setup
make up
make smoke
make logs
make test
make test-p2
make lint
make format
make truth
make crawl
make reconcile
make bench-parser
make down
```

`setup` creates a project virtual environment, installs the pinned development tools and generates an ignored `.env` with a random local PostgreSQL password. It preserves an existing `.env`. If you create the file yourself from `.env.example`, fill in a unique password before startup. Use one OS for a checkout's virtual environment. If `python3` selects a different minor version, run `make PYTHON=python3.12 setup`.

In Windows PowerShell use `py -3.12 scripts/dev.py setup` and replace `setup` with any of the Make targets above. On a machine where another service uses port 8080, change `SIMWEB_PORT` in the generated `.env` before `up`. No host-wide DNS settings are needed.

## Services and state

| Service | Access | State |
| --- | --- | --- |
| SimWeb | Loopback port 8080 by default, virtual-host HTTP on port 80 inside Compose | Deterministically generated from the read-only TOML configuration |
| Redis | Project network only, port 6379 | AOF in the project Redis volume |
| PostgreSQL | Project network only, port 5432 | Project PostgreSQL volume |
| Fetcher / Parser | Independent replicas on the project network | Per-process bounded batches, persistent deliveries and results in the shared stores |
| Controller | One-shot CLI on the project network | Run configuration in SQL, progress in Redis, local export under `artifacts/runs/<run_id>/` |

All three infrastructure services start independently. The optional `crawler` Compose profile runs a one-shot job. Its runtime dependencies are pinned in `requirements-runtime.lock`. To exercise only the crawl path, start SimWeb with `docker compose up -d --wait simweb`. The crawler uses the project network and local files. `up` builds the image and waits for health. `smoke` checks a real HTTP response, container DNS, Redis Streams/Bloom command availability and a PostgreSQL query. Local service names and aliases are supplied by [Compose networking](https://docs.docker.com/compose/how-tos/networking/).

Run `docker compose ps` for current state and `docker compose config --quiet` to validate interpolation without printing the password. `make logs` shows a bounded snapshot; `docker compose logs -f simweb` follows service messages. `make down` removes the project containers and network while retaining data. **An explicit `docker compose down --volumes` deletes the project's persisted databases.** Use it only for an intentional reset. PostgreSQL reads its initial password when creating a fresh database. Keep the local environment file with its volume.

P1 reads real HTTP and uses local result files. P2 uses the same HTTP and parser implementations with independent processes and durable shared state. Use the project Python interpreter for `scripts/p2.py` after setup. Select a profile and replica counts for each trial. The runner applies versioned migrations and takes the SQL export after the run closes. [P1 crawler guide](crawler.md) · [P2 operator guide](distributed.md)

## Quality and evidence

`make lint` checks Ruff rules and formatting. `make test` starts Redis and PostgreSQL and runs the whole suite in the Compose integration container. `make test-p2` runs the distributed checks alone. Both write JUnit and coverage XML under `artifacts/tests/`, with P2-only reports in the `p2/` subdirectory. Delivery tests exercise lost replies, transaction rollback and pending-message replay. The regular workflow also runs a small distributed crawl and offline reconciliation. The required GitHub check is named `P0 checks`.

`make truth` exports and traverses the small profile. For a formal distributed trial, select `configs/formal.toml` in the runner. The SimWeb graph verifier and distributed acceptance run test different paths. The first traverses exported edges. The second fetches HTML and checks the PostgreSQL export against the entire oracle. Keep generated data and screenshots local. [SimWeb validation](simweb.md) · [Distributed evidence](distributed.md#reading-the-evidence)

Before publishing, stage the intended files, inspect `git diff --cached`, then run `python scripts/check_public.py`. It scans indexed filenames and contents for common credential signatures and restricted files. Also review new files manually for private material. CI repeats the check with read-only repository permissions.

## Kubernetes development

Use the [documentation index](index.md) and the [checkout reproduction guide](reproduction.md) for release verification. Run `python -m experiments verify` after installing the project to recompute public statistics. Keep new evidence outside the frozen result directories. Course submission files and recordings belong in the ignored local artifacts tree.

Run scoped cluster commands through `scripts/p6.py`. Use the Kubernetes workflow for real workload, migration, external-metric and SQL export checks. Local Compose remains the baseline regression environment. [Kubernetes guide](kubernetes.md)
