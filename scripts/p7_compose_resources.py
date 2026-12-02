"""Summarize sampled Docker and database loads for one isolated Compose experiment."""

import json
from collections import Counter, defaultdict
from statistics import fmean


def summarize(path, project):
    samples = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    if not samples:
        raise ValueError("no resource observations")
    series = defaultdict(list)
    units = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}
    for row in samples:
        cores, memory = Counter(), Counter()
        for c in row["containers"]:
            role = c["Name"].removeprefix(project + "-").rsplit("-", 1)[0]
            if role not in {"redis", "postgres", "fetcher", "parser", "simweb"}:
                raise ValueError("resource sample labelled outside the trial")
            cores[role] += float(c["CPUPerc"].rstrip("%")) / 100
            usage = c["MemUsage"].split(" / ")[0]
            unit = next(unit for unit in reversed(units) if usage.endswith(unit))
            memory[role] += float(usage.removesuffix(unit)) * units[unit]
        for role in cores:
            series[role + "_cpu_cores"].append(cores[role])
            series[role + "_memory_bytes"].append(memory[role])
    out = {key + "_sample_mean": fmean(values) for key, values in series.items()}
    out.update({key + "_sample_peak": max(values) for key, values in series.items()})
    out["resource_samples"] = len(samples)
    first, last = samples[0], samples[-1]
    span = last["at_unix"] - first["at_unix"]
    out["redis_commands_per_second"] = (
        (last["redis"]["total_commands_processed"] - first["redis"]["total_commands_processed"])
        / span
        if span > 0
        else None
    )
    out["sql_transactions_per_second"] = (
        sum(last["postgres"][k] - first["postgres"][k] for k in ("xact_commit", "xact_rollback"))
        / span
        if span > 0
        else None
    )
    return out
