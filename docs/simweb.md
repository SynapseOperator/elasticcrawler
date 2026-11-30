# SimWeb operator guide

## Profiles and addressing

| Profile | Hosts | Pages | Unique outgoing edges per page | Seed | Target local fraction |
| --- | ---: | ---: | ---: | ---: | ---: |
| `configs/small.toml` | 4 | 48 | 3–8 | 20261130 | 0.8 |
| `configs/formal.toml` | 200 | 160,000 | 10–30 | 20261130 | 0.8 |

Use `make setup && make up` to start the small stack. Fetch the seed or robots policy from the host:

```sh
curl --noproxy "*" -H "Host: site-001.sim" http://127.0.0.1:8080/p/0
curl --noproxy "*" -H "Host: site-001.sim" http://127.0.0.1:8080/robots.txt
curl --noproxy "*" http://127.0.0.1:8080/healthz
```

Substitute the published port if you changed `SIMWEB_PORT`. Inside the project network, `http://site-001.sim/p/0` works directly. Compose supplies network aliases through `site-200.sim`. The active profile decides which hosts and page IDs are valid. A valid ID on the wrong host returns 404. Absolute links use canonical port 80 inside the network. For single-page inspection from the host, connect to loopback with the virtual Host header.

Set `SIMWEB_CONFIG=configs/formal.toml` in the local `.env` and run `make up` to serve the formal profile. For a custom profile copy a TOML under `configs/`, set integer values for `seed`, `sites`, `pages`, `min_links` and `max_links`, set `internal_ratio` to a fraction between 0 and 1, then select that path. Keep per-machine experiment configurations outside public commits. Additional hosts beyond 200 need additional project-local DNS aliases for direct name resolution. Host-header access also works for those hosts.

## How the graph is built

Pages have contiguous numeric IDs and are distributed across hosts. Each page links first to its successor, and the last links to page zero. That cycle visits every page from the seed, even when the remaining edges stay on the same host. A page-local PRNG derived from the run seed and ID selects further distinct destinations without self-links. The local fraction is rounded per page and limited by available destinations and the mandatory edge. On-site hrefs are root-relative. Cross-site hrefs are absolute. HTML content, order and byte encoding are deterministic for a fixed revision and runtime.

## Oracle and validation

From the repository root, activate the virtual environment (`. .venv/bin/activate` on Linux, `.venv\Scripts\Activate.ps1` on Windows) and run:

```sh
python -m elasticcrawler.simweb truth --config configs/formal.toml --output artifacts/formal/truth.jsonl
python -m elasticcrawler.simweb verify --config configs/formal.toml --input artifacts/formal/truth.jsonl
python scripts/validate_formal.py --config configs/formal.toml --output-dir artifacts/formal
```

The JSONL manifest records the profile, seed URL and dimensions. Each following record contains canonical `url`, `body_bytes`, `body_sha256` and an ordered `links` array of resolved URLs. Size means the number of bytes in the actual uncompressed UTF-8 HTTP response body, excluding headers and framing. Export streams page bodies and retains only one URL per target for reuse.

`verify` reads emitted links, checks identity, degree and valid destinations, and uses a compact adjacency array to traverse from the seed. The formal script exports twice, compares file digests, verifies the graph and starts a real loopback server. It selects one page per host using a seeded sample, parses the returned anchors, and compares their order, byte length and SHA-256 with the exported record. The local report includes the degree histogram, timing and sample results. Allow disk space for both exports during the run. For reproduction record the git revision, Python or container version, full profile and truth digest. Future crawlers receive only seed URLs and network access to SimWeb.

## Fault scenarios

Normal pages are always in `/p/`. They contain no links into `/fault/`. Robots allows the normal pages and disallows the fault routes. To test explicit fault inputs, enable `faults = true` in a separate profile or start the stand-alone service with:

```sh
python -m elasticcrawler.simweb serve --config configs/small.toml --faults --bind 127.0.0.1 --port 18081
curl --noproxy "*" -i -H "Host: site-001.sim" http://127.0.0.1:18081/fault/redirect
```

| Route on any configured host | Observable behavior |
| --- | --- |
| `/fault/error` | HTTP 503 |
| `/fault/timeout` | Waits `timeout_ms` before responding. Use a shorter client timeout to trigger a real timeout. |
| `/fault/redirect` | HTTP 302 to that host's first normal page |
| `/fault/duplicate-a`, `/fault/duplicate-b` | Different URLs return identical bytes |
| `/fault/loop-a`, `/fault/loop-b` | Each page links to the other |
| `/fault/calendar/0` | Each month links to a later month outside the finite target set |

For latency experiments set `delay_ms` in TOML. It applies to normal pages. Use `--log-level DEBUG` on the standalone service to log individual requests. Faults are deterministic by route; reproduce them by keeping the same profile, explicit fault seed URL and client deadlines.
