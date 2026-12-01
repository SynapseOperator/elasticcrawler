# Running the single-node crawler

P1 accepts one or more seeds and discovers URLs by requesting the self-hosted site and parsing its HTML. The optional Compose job has access to virtual hosts on the project network. Run directories are local. Redis and PostgreSQL have no role in a crawl.

## Quick start

```sh
make setup
docker compose up -d --wait simweb
make crawl
make reconcile
```

The default job uses the small profile, one seed and a thread pool. It creates a unique directory under `artifacts/runs` and prints its location. The shortcut remembers the most recent successful crawl for `make reconcile`. The scorer exports the matching oracle after the crawl, then compares the output files. To score against a previously frozen oracle, use the separate `reconcile` CLI below.

```sh
python scripts/dev.py crawl --parser-mode process --output artifacts/runs/process-example
python scripts/dev.py reconcile --output artifacts/runs/process-example
```

Choose a fresh output directory for each crawl. For a custom profile, use the same TOML when serving SimWeb, running the shortcut (`--profile`) and exporting the oracle. The crawler reads only the virtual site count from that profile. The explicit `--allow-host` option replaces this allowlist and can be repeated. Standalone CLI commands are available inside the activated project virtual environment. For a service published on local port 18080:

```sh
elasticcrawler crawl --seed http://site-001.sim/p/0 --profile configs/small.toml --endpoint-port 18080 --parser-mode thread --parser-workers 4 --concurrency 16 --per-host 4 --rate 50 --parse-buffer 8 --output artifacts/runs/native-example
elasticcrawler reconcile --run artifacts/runs/native-example --truth artifacts/small/truth.jsonl
```

Generate the small oracle with `make truth` before using that second command. In Windows PowerShell, `py -3.12 scripts/dev.py <target>` runs any Make target. Use `elasticcrawler crawl --help` to inspect all flags.

## Network policy and limits

Every request uses the logical URL and Host header. The aiohttp resolver pins allowed names to one physical SimWeb endpoint. Compose resolves its service name on the project network; the native CLI connects to loopback. A failed virtual-host resolution has no public DNS fallback. HTTP(S) URL identity is supported; the supplied SimWeb service serves plain HTTP on logical port 80. Non-default logical ports are rejected. A physical loopback port is configured separately. HTTPS would require an endpoint with a trusted certificate for the logical hostname.

All requests, including robots and redirect hops, consume the global and per-host concurrency budgets and observe a minimum interval between starts on each host. Each hop is checked before network access. Robots policies are cached per origin. A missing policy (404 or 410) allows access, a 401 or 403 denies access, and transient errors have a finite retry budget. Only `--local-faults` exempts paths under `/fault/` from robots rules. SimWeb must also have its fault fixtures enabled.

`--timeout` applies per HTTP operation. `--retries` and `--backoff` control retries for connection errors, timeouts, 429 and 5xx. Other 4xx, unusable content types, excessive entity sizes and blocked redirects terminate the task. The reader requests identity encoding and bounds the streamed bytes with `--max-bytes`. A retry retains the admitted URL identity. The installed aiohttp version can transparently retry a GET on a disconnected socket. The fetcher disables that library behavior so every replay obeys the configured budget and host pacing; the disconnect integration test exercises this setting.

Use `--max-depth`, `--max-pages`, `--per-host-pages`, `--max-url-length` and `--max-redirects` for trap experiments. A reached page/depth quota produces a limited run if it excludes further work. A failed page or exhausted retry remains in the failure log. All valid edges from a parsed page are recorded, including destinations already seen or excluded at admission. With a hard quota, the last accepted pages can depend on response order within a depth.

## Discovery and completion

The event loop owns a dictionary keyed by canonical URL. First admission changes the state and appends to the next frontier without yielding. Per-page edge uniqueness is independent of that dictionary. Relative references use the effective response URL, overridden by the first valid HTML base href. Unsupported schemes and malformed hrefs are counted and ignored. HTTP charset is passed to lxml when present.

Fixed fetch workers feed a bounded body queue. A fixed number of consumers submit to one thread or spawn-based process pool for the run. Both call the same parser. Waiting URLs use an independent frontier that accepts derived tasks immediately. A body producer can wait for a queue slot without preventing a parser from admitting links.

A breadth-first layer stays outstanding through retries, parsing, result recording and admission of every child. Once the current layer has drained, the scheduler advances or finishes if there are no children. This maintains shortest discovered depth across concurrent seeds. `run.json` records `completed`, `limited`, `completed_with_failures`, `cancelled` or `error`. The CLI exits zero for completed crawls and successful comparisons. It exits nonzero on an incomplete run or reconciliation mismatch.

## Reading results

| File | Meaning |
| --- | --- |
| `run.json` | Run ID, seeds, network and parser options, terminal status and admission limits |
| `pages.jsonl` | One successfully parsed requested URL, effective URL, HTTP status, body bytes/SHA-256, depth, attempts, durations and parser worker identity |
| `edges.jsonl` | Unique ordered source/destination pair for each outgoing normalized target. Source uses the requested page identity. |
| `failures.jsonl` | Failed or interrupted admitted tasks with reason and prior state |
| `metrics.json` | Actual requests, worker activity, backlog, latency, resource and throughput measurements |
| `reconciliation.json` | Offline comparison of sets, duplicate rows, failures, body measurements and complete edges. Includes differences for inspection. |

Coverage and both body match rates use all oracle pages as their denominator. Edge precision divides correct edges by observed edges, and recall divides them by target edges. Reconciliation also rejects duplicate successes or edges and records with unsuccessful HTTP/parse status.

**Request counts.** `http_requests` counts issued header sends and splits into robots, initial page and redirect-following requests. `retry_requests` is a cross-cutting count of sends during retries. `retries` counts repeated task attempts. `request_attempts` includes operations that fail before headers are sent. `failed_requests` counts failed operations including policy/format errors at response processing. `duplicate_discoveries` counts repeated canonical admissions, `duplicate_fetches` counts repeated direct page requests outside retries, and `duplicate_html_responses` counts repeated successful HTML transfers for the same effective URL, including redirect destinations.

**Time and memory.** Page fetch duration includes pacing, robots, redirects, backoff and body transfer. Parse duration measures work inside the executor. Throughput is successful parsed pages divided by elapsed run time. `peak_http` and per-host peaks measure active client operations. Queue count and byte peaks cover queued bodies. The separate waiting-body peaks also count completed bodies held by producers waiting for a queue slot. These are bounded by `parse_buffer + concurrency` bodies, plus up to one in-progress parse per parser worker. The parent RSS peak is sampled at task transitions and excludes child parser processes.

## Reproduce acceptance and parser measurements

```sh
python scripts/validate_p1.py --trial medium --output artifacts/p1/medium-example
python scripts/validate_p1.py --trial faults --output artifacts/p1/fault-example
make bench-parser
```

The acceptance script starts a new loopback SimWeb server for each fixture. Medium validation uses 2,400 pages and 16 sites. It exports the oracle only after the crawler exits. Fault trials check expected failures, follow a redirect, traverse a cycle and stop a calendar at the depth limit.

The benchmark captures one batch of real HTML from the published small profile and replays identical bytes through sync, thread and process parsing. Its wall time includes executor startup, transfer and shutdown. It also reports overlapping parse intervals, worker identities, parser thread CPU time and parent RSS after each mode. Sample collection is excluded. The P0 HTTP server uses a thread per connection and serves HTTP/1.0; session reuse does not guarantee persistent connections. Machine scheduling, server threads, container networking and pool startup all affect these P1 observations. Formal E2 trials follow in P7.
