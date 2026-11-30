# ElasticCrawler development

- P0 delivers the deterministic SimWeb corpus, oracle and local Compose environment. Read the roadmap before changing a phase. Start P1 or later only when explicitly requested.
- Keep the crawler's HTTP discovery independent of truth export. Exact deduplication is the future correctness baseline. See docs/architecture.md before changing message or storage contracts.
- Use Python 3.12 and the project commands: make setup, lint, format, test, up, smoke, truth, logs and down. Keep the small profile in routine CI. Validate graph changes on the full corpus before merging.
- Make scoped changes on a feature branch. Add real assertions, document observable changes, open a PR and pass required CI. Keep main stable.
- Never publish credentials, personal data, course source materials or generated corpora. Load-test only the project's self-hosted SimWeb. Preserve local volumes unless deletion is explicitly authorized.
