"""Validate P7 trial records and regenerate long-form tables without running a crawler."""

import argparse
import csv
import json
import math
import statistics
import tomllib
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRIMARY = {
    "E1": ("business_seconds", "successful_pages", "observed_edges", "coverage"),
    "E2A": (
        "requests",
        "successes",
        "failures",
        "seconds",
        "throughput_per_second",
        "client_peak_rss_bytes",
    ),
    "E2B": (
        "cold_seconds",
        "steady_seconds",
        "cold_documents_per_second",
        "steady_documents_per_second",
    ),
    "E3": (
        "business_seconds",
        "pages_per_second",
        "successful_pages",
        "workers_fetching",
        "workers_parsing",
    ),
    "E4": ("business_seconds", "pages_per_second", "successful_pages"),
    "E5": ("moved_partitions", "migration_fraction", "partition_cv", "host_cv", "page_cv"),
    "E5R": ("growth_moved_partitions", "shrink_moved_partitions", "new_fetcher_pages"),
    "E6": (
        "business_seconds",
        "desired_business_seconds",
        "pod_business_seconds",
        "desired_observation_seconds",
        "pod_observation_seconds",
    ),
    "E7A": (
        "negative_queries",
        "false_positive_queries",
        "false_negative_queries",
        "measured_fpr",
        "key_memory_bytes",
    ),
    "E7B": (
        "coverage",
        "successful_pages",
        "missing_pages",
        "direct_false_positive_urls",
        "indirect_missing_urls",
    ),
}


def read(path):
    return json.loads(path.read_bytes())


def conditions(matrix):
    out = {}
    for study, spec in matrix.items():
        if not isinstance(spec, dict):
            continue
        names = spec.get("conditions")
        if study == "E5":
            names = [
                f"{transition}-{algorithm}"
                for transition in spec["transitions"]
                for algorithm in spec["algorithms"]
            ]
        for name in names:
            if (study, name) in out:
                raise ValueError(f"duplicate matrix condition: {study}/{name}")
            out[study, name] = spec["profile"]
    return out


def units(metric):
    if metric.endswith("_complete_samples"):
        return "count"
    if metric == "wrong_body_bytes":
        return "count"  # pages whose observed byte length differs from truth
    if metric in {"start_ms", "close_ms"}:
        return "Unix ms"
    if metric == "input_seed":
        return "seed"
    if metric.endswith("replica_seconds") or metric in {
        "desired_business_seconds",
        "pod_business_seconds",
        "desired_observation_seconds",
        "pod_observation_seconds",
        "session_business_seconds",
        "session_observation_seconds",
    }:
        return "replica s" if not metric.startswith("session") else "session s"
    if metric.endswith("_pages_s") or metric == "pages_per_second":
        return "pages/s"
    if metric.endswith("documents_per_second"):
        return "documents/s"
    if metric in ("positive_queries_per_second", "negative_queries_per_second"):
        return "queries/s"
    if metric == "insert_urls_per_second":
        return "URLs/s"
    if metric == "throughput_per_second":
        return "requests/s"
    if metric.endswith("_ms"):
        return "ms"
    if metric.endswith("_seconds") or metric == "seconds":
        return "CPU s" if "cpu_" in metric else "s"
    if "_cpu_cores_" in metric:
        return "CPU cores"
    if metric.endswith(("_bytes_sample_mean", "_bytes_sample_peak")):
        return "B"
    if metric == "redis_commands_per_second":
        return "commands/s"
    if metric == "sql_transactions_per_second":
        return "transactions/s"
    if metric.endswith("_bytes"):
        return "B"
    if metric == "bytes_per_attempted_url":
        return "B/URL"
    if metric.endswith("_bits"):
        return "bits"
    if (
        any(
            metric.endswith(s)
            for s in (
                "_fpr",
                "_ratio",
                "_rate",
                "_fraction",
                "_cv",
                "_efficiency",
                "_speedup",
                "_recall",
                "_precision",
            )
        )
        or metric == "coverage"
    ):
        return "ratio"
    return "count"


def describe(values):
    return {
        "n": len(values),
        "mean": statistics.mean(values) if values else None,
        "sd": statistics.stdev(values) if len(values) > 1 else None,
        "median": statistics.median(values) if values else None,
        "min": min(values, default=None),
        "max": max(values, default=None),
    }


def verify_metrics(folder, study, condition, report):
    if report.get("valid") is not True or report.get("pilot"):
        raise ValueError(f"trial did not meet validity checks: {folder}")
    values = report["metrics"]
    for name, value in values.items():
        if value is not None and (not isinstance(value, (int, float)) or not math.isfinite(value)):
            raise ValueError(f"nonfinite or nonnumeric metric {name}: {folder}")
    for name in PRIMARY[study]:
        if name not in values or values[name] is None:
            raise ValueError(f"required metric {name} unavailable: {folder}")
    if not report.get("evidence"):
        raise ValueError(f"missing evidence list: {folder}")
    for file in report["evidence"]:
        path = (folder / file).resolve()
        if not path.is_relative_to(folder.resolve()) or not path.is_file():
            raise ValueError(f"invalid evidence path {file}: {folder}")
    if study in ("E2A", "E2B"):
        raw = read(folder / "raw.json")
        if raw["metrics"] != values:
            raise ValueError(f"raw and summary E2 metrics disagree: {folder}")
        if study == "E2A":
            successes = [r for r in raw["requests"] if r["error"] is None]
            if (
                len(raw["requests"]) != values["requests"]
                or len(successes) != values["successes"]
                or len(raw["requests"]) - len(successes) != values["failures"]
                or not raw["content_verified"]
            ):
                raise ValueError(f"HTTP outcomes do not reconcile: {folder}")
            latencies = sorted(r["seconds"] for r in successes)
            for q in (50, 95, 99):
                expect = latencies[math.ceil(len(latencies) * q / 100) - 1] if latencies else None
                if values.get(f"p{q}_seconds") != expect:
                    raise ValueError(
                        f"latency percentile differs from successful requests: {folder}"
                    )
            if values["throughput_per_second"] != len(successes) / values["seconds"]:
                raise ValueError(f"HTTP throughput denominator mismatch: {folder}")
        elif not raw["signature_verified"]:
            raise ValueError(f"parser signature mismatch: {folder}")
    if study == "E7A":
        if read(folder / "micro.json") != values:
            raise ValueError(f"membership benchmark raw metrics disagree: {folder}")
        raw = read(folder / "query-discrepancies.json")
        for key, count, total in [
            ("false_negative_indices", "false_negative_queries", "positive_queries"),
            ("false_positive_indices", "false_positive_queries", "negative_queries"),
        ]:
            ids = raw[key]
            if (
                len(ids) != values[count]
                or len(ids) != len(set(ids))
                or any(i < 0 or i >= values[total] for i in ids)
            ):
                raise ValueError(f"membership discrepancy indices disagree: {folder}")
        if not math.isclose(
            values["false_positive_queries"] / values["negative_queries"], values["measured_fpr"]
        ):
            raise ValueError(f"false-positive denominator mismatch: {folder}")
        if values["false_negative_queries"] or (
            condition == "exact" and values["false_positive_queries"]
        ):
            raise ValueError(f"membership controls failed: {folder}")
    if (
        study == "E7B"
        and values["direct_false_positive_urls"] + values["indirect_missing_urls"]
        != values["missing_pages"]
    ):
        raise ValueError(f"missing URL attribution mismatch: {folder}")
    if study == "E5":
        raw = read(folder / "assignments.json")
        original, target = raw["before"], raw["after"]
        moved = {k for k in original if original[k] != target[k]}
        if (
            set(original) != set(target)
            or len(target) != 64
            or len(moved) != values["moved_partitions"]
            or moved != {str(i) for i in raw["moved"]}
        ):
            raise ValueError(f"ownership map and transfer list disagree: {folder}")
        for unit, expected in (("partition", 64), ("host", 200), ("page", 160000)):
            loads = list(raw["loads"][unit].values())
            if sum(loads) != expected or not math.isclose(
                statistics.pstdev(loads) / statistics.mean(loads), values[unit + "_cv"]
            ):
                raise ValueError(f"ownership load CV mismatch: {folder}")
    if study == "E5" and not math.isclose(
        values["moved_partitions"] / 64, values["migration_fraction"]
    ):
        raise ValueError(f"partition migration denominator mismatch: {folder}")
    if study in {"E1", "E3", "E4", "E5R", "E6", "E7B"}:
        matches = [
            folder / name for name in report["evidence"] if Path(name).name == "reconciliation.json"
        ]
        if not matches:
            raise ValueError(f"missing independent reconciliation: {folder}")
        score = read(matches[0])
        if (study != "E7B" or condition == "exact") and not score["ok"]:
            raise ValueError(f"failed exact reconciliation: {folder}")
        if not math.isclose(score["successful_pages"] / score["target_pages"], score["coverage"]):
            raise ValueError(f"coverage denominator mismatch: {folder}")
        for name in ("coverage", "successful_pages", "observed_edges", "missing_pages"):
            if name in values and values[name] != score[name]:
                raise ValueError(f"reconciliation mismatch for {name}: {folder}")
        if study in {"E1", "E3"}:
            counts = list(
                read(matches[0].with_name("distributed-state.json"))["postgres"][
                    "fetcher_tasks"
                ].values()
            )
            nodes = 4 if study == "E1" else int(condition[1:])
            if len(counts) != nodes or min(counts) < 1 or sum(counts) != score["successful_pages"]:
                raise ValueError(f"SQL Fetcher page totals disagree with scored run: {folder}")
            values = {
                **values,
                "max_fetcher_page_fraction": max(counts) / sum(counts),
                "fetcher_pages_cv": statistics.pstdev(counts) / statistics.mean(counts),
            }
    if study == "E6":
        with (folder / "samples.jsonl").open(encoding="utf-8") as stream:
            series = [json.loads(line) for line in stream if line.strip()]
        start, close = values["start_ms"], values["close_ms"]
        if not series or series[0]["at_ms"] > start or series[-1]["at_ms"] < close + 90000:
            raise ValueError(f"incomplete E6 capacity series: {folder}")
        for window, end in (("business", close), ("observation", close + 90000)):
            integrated = Counter()
            for a, b in zip(series, series[1:]):
                dt = min(end, b["at_ms"]) - max(start, a["at_ms"])
                if dt <= 0:
                    continue
                integrated["desired"] += dt * a["deployments"]["parser"]["desired"] / 1000
                integrated["pod"] += (
                    dt
                    * sum(
                        p["role"] == "parser" and p["phase"] not in ("Succeeded", "Failed")
                        for p in a["pods"].values()
                    )
                    / 1000
                )
                integrated["session"] += (
                    dt
                    * len(
                        {n for session, n in a["members"].items() if session.startswith("parser-")}
                    )
                    / 1000
                )
            for unit, v in integrated.items():
                if not math.isclose(v, values[f"{unit}_{window}_seconds"], abs_tol=1e-6):
                    raise ValueError(f"{unit} seconds inconsistent with E6 samples: {folder}")
        if condition == "elastic":
            proof = read(folder / "autoscale.json")
            if not (
                proof["maximum_desired"] > 1
                and proof["added_processing_nodes"]
                and proof["final"]["desired"] == 1
            ):
                raise ValueError(f"elastic capacity evidence incomplete: {folder}")
    if study == "E4" and condition != "control":
        faults = read(folder / "faults.json")
        recovery = read(folder / "recovery.json")
        if (
            len(faults) != 1
            or not faults[0]["held"]
            or recovery["recoveries"] != len(faults[0]["held"])
            or recovery["session"] != faults[0]["session"]
            or recovery["session"] in recovery["successors"]
        ):
            raise ValueError(f"fault custody and recovery disagree: {folder}")
    return {k: v for k, v in values.items() if not isinstance(v, bool)}


def load_trials(root, matrix):
    plan = conditions(matrix)
    records = []
    runs = set()
    slots = set()
    by_condition = {}
    e2_corpora = set()
    compose_images = {}
    for file in sorted(root.glob("E*/*/r*/*/trial.json")):
        trial = read(file)
        study, condition, rep_dir, run_id, _ = file.relative_to(root).parts
        rep = trial["replicate"]
        if (
            [study, condition, rep_dir, run_id]
            != [trial["experiment_id"], trial["condition_id"], f"r{rep}", trial["run_id"]]
            or (study, condition) not in plan
            or not (1 <= rep <= matrix["replicates"])
        ):
            raise ValueError(f"trial identity outside matrix: {file}")
        if run_id in runs:
            raise ValueError(f"duplicate run_id: {run_id}")
        runs.add(run_id)
        if trial.get("application_revision") != matrix["application_revision"]:
            raise ValueError(f"application revision differs from matrix: {file}")
        if trial["profile"] != plan[study, condition]:
            raise ValueError(f"profile differs from matrix: {file}")
        if trial["status"] not in ("valid", "failed", "running", "interrupted"):
            raise ValueError(f"unknown attempt state: {file}")
        if not trial.get("start_utc"):
            raise ValueError(f"missing trial timestamp: {file}")
        if trial.get("end_utc") and datetime.fromisoformat(
            trial["end_utc"]
        ) < datetime.fromisoformat(trial["start_utc"]):
            raise ValueError(f"end precedes start: {file}")
        values = {}
        ev = []
        if trial["status"] == "valid":
            if (
                not trial.get("end_utc")
                or not trial.get("code_revision")
                or "image_ref" not in trial
                or (study not in ("E2A", "E2B", "E5") and not trial["image_ref"])
            ):
                raise ValueError(f"missing trial provenance: {file}")
            identity = (study, condition, rep)
            if identity in slots:
                raise ValueError(f"duplicate valid replicate: {identity}")
            slots.add(identity)
            metrics = read(file.with_name("metrics.json"))
            if (
                metrics.get("run_id", run_id) != run_id
                or metrics.get("condition_id", condition) != condition
            ):
                raise ValueError(f"metrics belong to another trial: {file}")
            values = verify_metrics(file.parent, study, condition, metrics)
            ev = metrics["evidence"]
            if study.startswith("E2"):
                e2_corpora.add(metrics["corpus_sha256"])
            if study in ("E1", "E3", "E4", "E5R"):
                snapshot = read(file.parent / "images.json")
                if not all(
                    len(snapshot.get(role, [])) == 1
                    for role in ("fetcher", "parser", "redis", "postgres", "simweb")
                ):
                    raise ValueError(f"nonuniform Compose service image: {file}")
                if study in compose_images and compose_images[study] != snapshot:
                    raise ValueError(f"service image changed within {study}")
                compose_images[study] = snapshot
            if study == "E6":
                pods = read(file.parent / "pod-images.json")
                selected = {
                    role: {
                        image
                        for pod in pods
                        if pod["pod"].startswith(role + "-")
                        for image in pod["images"]
                    }
                    for role in ("fetcher", "parser", "redis", "postgres", "simweb")
                }
                if (
                    any(len(images) != 1 for images in selected.values())
                    or study in compose_images
                    and compose_images[study] != selected
                ):
                    raise ValueError(f"Kubernetes service image drift: {file}")
                compose_images[study] = selected
            key = (study, condition)
            image = trial["image_ref"]
            invariant = (
                trial["profile"],
                trial.get("profile_sha256"),
                trial.get("matrix_sha256"),
                image,
            )
            if key in by_condition and by_condition[key] != invariant:
                raise ValueError(f"runtime image or profile changed within {key}")
            by_condition[key] = invariant
        records.append(
            {**trial, "source": file.relative_to(root).as_posix(), "values": values, "evidence": ev}
        )
    if len(e2_corpora) > 1:
        raise ValueError("E2 trials used different input corpora")
    return records


def derive(records):
    bases = defaultdict(list)
    for r in records:
        if r["status"] != "valid":
            continue
        study, c, m = r["experiment_id"], r["condition_id"], r["values"]
        if study == "E3" and c == "n1":
            bases["E3"].append(m["pages_per_second"])
        if study == "E2B" and c.endswith("-sync-1"):
            for window in ["cold", "steady"]:
                bases[c.split("-")[1], window].append(m[window + "_documents_per_second"])
        if study == "E6" and c == "fixed-4":
            for field in ("desired_business_seconds", "desired_observation_seconds"):
                bases["E6", field].append(m[field])
    for r in records:
        if r["status"] != "valid":
            continue
        study, c, m = r["experiment_id"], r["condition_id"], r["values"]
        if study == "E3" and bases["E3"]:
            m["scaling_speedup"] = m["pages_per_second"] / statistics.mean(bases["E3"])
            m["parallel_efficiency"] = m["scaling_speedup"] / int(c[1:])
        if study == "E2B":
            for window in ["cold", "steady"]:
                baseline = bases[c.split("-")[1], window]
                if baseline:
                    m[window + "_speedup"] = m[window + "_documents_per_second"] / statistics.mean(
                        baseline
                    )
        if study == "E6" and c == "elastic":
            for field in ("desired_business_seconds", "desired_observation_seconds"):
                if bases["E6", field]:
                    m[field.removesuffix("_seconds") + "_savings_fraction"] = 1 - m[
                        field
                    ] / statistics.mean(bases["E6", field])


def aggregate(records, matrix):
    derive(records)
    groups = defaultdict(list)
    for r in records:
        groups[r["experiment_id"], r["condition_id"]].append(r)
    summary = []
    counts = []
    for study, condition in conditions(matrix):
        group = groups[study, condition]
        statuses = Counter(r["status"] for r in group)
        valid = [r for r in group if r["status"] == "valid"]
        counts.append(
            dict(
                experiment_id=study,
                condition_id=condition,
                planned=matrix["replicates"],
                valid=len(valid),
                failed=statuses["failed"],
                finalized_attempts=len(valid) + statuses["failed"] + statuses["interrupted"],
                success_fraction=len(valid)
                / (len(valid) + statuses["failed"] + statuses["interrupted"])
                if len(valid) + statuses["failed"] + statuses["interrupted"]
                else None,
                interrupted=statuses["interrupted"],
                running=statuses["running"],
                missing=sorted(
                    set(range(1, matrix["replicates"] + 1)) - {r["replicate"] for r in valid}
                ),
            )
        )
        for metric in sorted({k for r in valid for k in r["values"]}):
            points = [r["values"][metric] for r in valid if r["values"].get(metric) is not None]
            summary.append(
                dict(
                    experiment_id=study,
                    condition_id=condition,
                    metric=metric,
                    unit=units(metric),
                    valid=len(valid),
                    failed=statuses["failed"],
                    missing_values=len(valid) - len(points),
                    **describe(points),
                )
            )
    return summary, counts


def write_tables(root, out, records, matrix):
    summary, counts = aggregate(records, matrix)
    columns = [
        "experiment_id",
        "condition_id",
        "replicate",
        "trial_id",
        "run_id",
        "code_revision",
        "image_ref",
        "profile",
        "profile_sha256",
        "matrix_sha256",
        "application_revision",
        "seed",
        "parameters",
        "start_utc",
        "end_utc",
        "timing",
        "status",
        "reason",
        "source",
    ]
    fields = sorted({m for r in records for m in r["values"]})
    out.mkdir(exist_ok=True, parents=True)
    with (out / "trials.csv").open("w", encoding="utf-8", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=columns + fields)
        wr.writeheader()
        for r in sorted(records, key=lambda v: v["start_utc"]):
            row = {k: r.get(k) for k in columns}
            row["reason"] = r.get("reason") or r.get("error")
            for k in ("parameters", "image_ref"):
                if isinstance(row[k], (dict, list)):
                    row[k] = json.dumps(row[k], sort_keys=True, separators=(",", ":"))
            wr.writerow({**row, **r["values"]})
    summary_fields = [
        "experiment_id",
        "condition_id",
        "metric",
        "unit",
        "valid",
        "failed",
        "missing_values",
        "n",
        "mean",
        "sd",
        "median",
        "min",
        "max",
    ]
    with (out / "summary.csv").open("w", encoding="utf-8", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=summary_fields)
        wr.writeheader()
        wr.writerows(summary)
    index = {
        "protocol": matrix["protocol"],
        "conditions": counts,
        "attempts": [
            {
                k: r.get(k)
                for k in (
                    "experiment_id",
                    "condition_id",
                    "replicate",
                    "run_id",
                    "status",
                    "source",
                    "error",
                    "reason",
                    "evidence",
                )
            }
            for r in records
        ],
        "source_root": "artifacts/p7",
        "summary_definition": "Mean, sample SD (n-1), median and extrema over valid independent replicates with finite observations. Empty CSV fields denote unavailable values.",
    }
    (out / "experiment-index.json").write_text(
        json.dumps(index, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return counts


def verify_figure_data(records, coordinates):
    """Read back exported numeric figure coordinates using their source run and units."""
    by_run = {r["run_id"]: r for r in records if r["status"] == "valid"}
    checked = 0
    with coordinates.open(encoding="utf-8", newline="") as stream:
        for point in csv.DictReader(stream):
            trial = by_run[point["run_id"]]
            if int(point["replicate"]) != trial["replicate"]:
                raise ValueError(f"figure replicate mismatch: {point}")
            if point["transform"]:
                expected = trial["values"][point["metric"]] * float(point["transform"])
                if not math.isclose(expected, float(point["y"]), rel_tol=1e-12):
                    raise ValueError(f"figure and trial disagree: {point}")
                if point["figure"] == "fig12-elastic-tradeoff" and not math.isclose(
                    float(point["x"]), trial["values"]["business_seconds"]
                ):
                    raise ValueError("resource tradeoff uses the wrong time interval")
                checked += 1
    return checked


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--root", type=Path, default=ROOT / "artifacts/p7")
    cli.add_argument("--matrix", type=Path, default=ROOT / "experiments/matrix.toml")
    cli.add_argument("--output", type=Path, default=ROOT / "artifacts/p7/summary")
    cli.add_argument("--figures", type=Path)
    cli.add_argument("--require-complete", action="store_true")
    args = cli.parse_args()
    with args.matrix.open("rb") as f:
        matrix = tomllib.load(f)
    rows = load_trials(args.root, matrix)
    counts = write_tables(args.root, args.output, rows, matrix)
    if args.figures:
        from p7_figures import render

        render(rows, args.root, args.figures)
        print(
            f"Read back {verify_figure_data(rows, args.figures / 'figure-data.csv')} scalar coordinates against validated trial records."
        )
    print(
        f"{len(rows)} attempts; {sum(c['valid'] for c in counts)}/{sum(c['planned'] for c in counts)} valid independent trials."
    )
    if args.require_complete and any(c["missing"] for c in counts):
        raise SystemExit("incomplete matrix; see experiment-index.json")


if __name__ == "__main__":
    main()
