# Contributing

Start with the [development guide](docs/development.md) and the small profile. Run `make setup`, `make lint` and `make test`. Use `make format` before opening a pull request. For service changes also run `make up`, `make smoke` and `make down`.

Open a bug report with the profile, seed, revision, reproduction steps and expected/actual results. Remove tokens, machine identifiers, personal data and private inputs from logs. Use the feature template to explain the problem, affected phase and acceptance test. Follow [the security policy](SECURITY.md) for vulnerabilities.

Branch from current `main`, keep each change within its approved phase, add assertions covering changed behavior and update both READMEs when user-facing commands change. Use type annotations at public boundaries and Ruff formatting. Describe verification in the PR. Wait for required CI before merging. Keep generated truth and machine-specific evidence under ignored `artifacts/`.
