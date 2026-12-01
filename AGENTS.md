# ElasticCrawler development

- P5 adds an optional read-only Observer, Prometheus, Grafana and the run console. Preserve SimWeb and the P1–P4 baselines. Read docs/observability.md and docs/metrics.md before changing sample semantics, and docs/fault-recovery.md before changing recovery or termination. P6 requires separate authorization.
- Read docs/distributed.md and docs/partition-leases.md before changing data or control protocols. Bind v2 delivery to its stream, entry ID, session and original token. Check lease authority atomically on read and publish. A parent task stays outstanding through SQL commit and all child admissions. Preserve shortest-depth BFS and stable per-run identities. Test changes against real Redis and PostgreSQL using the Compose integration service.
- Keep the crawler's HTTP discovery independent of truth export. Exact deduplication is the correctness baseline. See docs/architecture.md before changing message or storage contracts.
- Use Python 3.12 and the project commands: make setup, lint, format, test, up, smoke, truth, crawl, reconcile, bench-parser, logs and down. Keep the small profile in routine CI. Validate graph changes on the full corpus before merging.
- Make scoped changes on a feature branch. Add real assertions, document observable changes, open a PR and pass required CI. Keep main stable.
- Never publish credentials, personal data, course source materials or generated corpora. Load-test only the project's self-hosted SimWeb. Preserve local volumes unless deletion is explicitly authorized.
