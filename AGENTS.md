# ElasticCrawler development

- P2 adds independent Redis Streams Fetchers and Parsers, PostgreSQL persistence and transactional discovery publication. Preserve P0 SimWeb and the P1 single-node baseline. Start P3 or later only when explicitly requested.
- Read docs/distributed.md before changing admission, ACK order or storage. A parent task stays outstanding through SQL commit and all child admissions. Preserve shortest-depth BFS and stable per-run identities. Test changes against real Redis and PostgreSQL using the Compose integration service.
- Keep the crawler's HTTP discovery independent of truth export. Exact deduplication is the correctness baseline. See docs/architecture.md before changing message or storage contracts.
- Use Python 3.12 and the project commands: make setup, lint, format, test, up, smoke, truth, crawl, reconcile, bench-parser, logs and down. Keep the small profile in routine CI. Validate graph changes on the full corpus before merging.
- Make scoped changes on a feature branch. Add real assertions, document observable changes, open a PR and pass required CI. Keep main stable.
- Never publish credentials, personal data, course source materials or generated corpora. Load-test only the project's self-hosted SimWeb. Preserve local volumes unless deletion is explicitly authorized.
