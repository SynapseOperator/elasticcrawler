# Documentation

| I want to… | Start here | Evidence or next step |
| --- | --- | --- |
| Run a first crawl | [Quick start](../README.md#run-the-48-page-fixture) · [中文首页](../README.zh-CN.md) | [Small corpus and truth](simweb.md) |
| Understand the architecture | [System diagram and boundaries](architecture.md) | [Mechanism, implementation and test index](mechanisms.md) |
| Read the reliability protocol | [Message delivery and SQL](distributed.md) · [Partition leases](partition-leases.md) | [Failure recovery](fault-recovery.md) · [Nine correctness properties](correctness.md) · [中文论证](correctness.zh-CN.md) |
| Operate a crawl | [Crawler limits](crawler.md) · [Observation and API](observability.md) · [Metrics](metrics.md) | [Live fault and backpressure demos](demo.md) |
| Deploy on Kubernetes | [Local kind cluster](kubernetes.md) · [KEDA guard and triggers](autoscaling.md) | [Kubernetes acceptance experiments](kubernetes-experiments.md) |
| Inspect the measurements | [E1–E7](evaluation.md) · [中文正式实验](evaluation.zh-CN.md) | [Supplementary research](supplementary-evaluation.md) · [中文补充研究](supplementary-evaluation.zh-CN.md) |
| Review a formal counterexample | [TLA+ model and configurations](../formal/lease-fencing/README.md) | [Actual TLC outcomes](../formal/lease-fencing/checked.json) |
| Evaluate a design decision | [Engineering choices](decisions.md) | [Storage failover assumptions](design-tradeoffs.md) · [Cross-host design and status](cross-host-experiment.md) |
| Reproduce published work | [Clean checkout and commands](reproduction.md) | [Main protocol](../experiments/protocol.md) · [Supplementary protocol](../experiments/supplementary/protocol.md) |
| Contribute or maintain the project | [Development](development.md) · [Contributing](../CONTRIBUTING.md) | [Roadmap](roadmap.md) · [Changelog](../CHANGELOG.md) · [Security](../SECURITY.md) |
