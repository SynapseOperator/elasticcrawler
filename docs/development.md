# Development

Use CPython 3.12, Docker with the Compose plugin, and GNU Make on Linux or WSL. Start Docker Desktop first on Windows. Windows PowerShell also supports the Python entry point below. Commands assume the repository root.

```sh
make setup
make up
make smoke
make logs
make test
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

All three infrastructure services start independently. The optional `crawler` Compose profile runs a one-shot job. Its runtime dependencies are pinned in `requirements-runtime.lock`. To exercise only the crawl path, start SimWeb with `docker compose up -d --wait simweb`. The crawler uses the project network and local files. `up` builds the image and waits for health. `smoke` checks a real HTTP response, container DNS, Redis Streams/Bloom command availability and a PostgreSQL query. Local service names and aliases are supplied by [Compose networking](https://docs.docker.com/compose/how-tos/networking/).

Run `docker compose ps` for current state and `docker compose config --quiet` to validate interpolation without printing the password. `make logs` shows a bounded snapshot; `docker compose logs -f simweb` follows service messages. `make down` removes the project containers and network while retaining data. **An explicit `docker compose down --volumes` deletes the project's persisted databases.** Use it only for an intentional reset. PostgreSQL reads its initial password when creating a fresh database. Keep the local environment file with its volume.

See the [P1 crawler guide](crawler.md) for CLI options, fresh run directories, fault trials and standalone scoring.

## Quality and evidence

`make lint` checks Ruff rules and formatting. `make test` writes JUnit and coverage XML under `artifacts/tests/`. `make truth` exports and traverses the small profile. Use the [formal validation procedure](simweb.md) for 160,000 pages. Keep the generated files and screenshots local.

Before publishing, stage the intended files, inspect `git diff --cached`, then run `python scripts/check_public.py`. It scans indexed filenames and contents for common credential signatures and restricted files. Also review new files manually for private material. CI repeats the check with read-only repository permissions.
