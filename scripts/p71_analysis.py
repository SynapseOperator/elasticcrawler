"""Build the compact P7.1 results from closed trials and their independent SQL scores."""

import csv
import json
import math
import os
import statistics
import tomllib
from collections import Counter, defaultdict
from pathlib import Path

from p7 import read, save
from p7_supplementary import OUT, SPEC, fingerprint, schedule, verified_study

PUBLIC = Path(os.environ.get("EC_SUPPLEMENTARY_RESULTS", SPEC / "results"))


def normalize_svg(path):
    lines = path.read_text("utf-8").splitlines()
    path.write_text(
        "\n".join(line.rstrip() for line in lines) + "\n", encoding="utf-8", newline="\n"
    )


ZEROS = (
    "missing_pages",
    "extra_pages",
    "duplicate_successes",
    "wrong_body_bytes",
    "wrong_sha256",
    "missing_edges",
    "extra_edges",
    "duplicate_edge_records",
)


def write_csv(path, rows):
    if not rows:
        return
    fields = dict.fromkeys(key for row in rows for key in row)
    with path.open("w", encoding="utf-8", newline="") as dest:
        writer = csv.DictWriter(dest, fieldnames=list(fields), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def validate(folder, record):
    result = read(folder / "metrics.json")
    data = result["metrics"]
    score = read(folder / "storage/export/reconciliation.json")
    state = read(folder / "storage/export/distributed-state.json")
    if (
        not verified_study(folder, record)
        or result["run_id"] != record["run_id"]
        or score["run_id"] != result["run_id"]
    ):
        raise ValueError(f"incomplete evidence or wrong run identity: {folder}")
    sizes = {"configs/p7-scale.toml": (20000, 400235), "configs/medium.toml": (2400, 48002)}
    if sizes[record["profile"]] != (score["target_pages"], score["expected_edges"]):
        raise ValueError(f"unexpected corpus: {folder}")
    if not score["ok"] or any(score[k] != 0 or data[k] != score[k] for k in ZEROS):
        raise ValueError(f"independent post-crawl differences: {folder}")
    for key in (
        "frontier_lag",
        "frontier_pending",
        "pages_lag",
        "pages_pending",
        "outstanding",
        "frontier_bindings",
        "parser_bindings",
        "pages_backlog",
    ):
        if state["redis"][key] != 0 or data[key] != 0:
            raise ValueError(f"nonempty terminal {key}: {folder}")
    if state["postgres"]["outbox_pending"] or state["redis"]["status"] != "completed":
        raise ValueError(f"inconsistent durable completion: {folder}")
    timing = read(folder / "timings.json")
    seconds = (timing["completed_observed_redis_ms"] - timing["active_start_redis_ms"]) / 1000
    if seconds != data["business_seconds"] or not math.isclose(
        score["successful_pages"] / seconds, data["pages_per_second"]
    ):
        raise ValueError(f"timing mismatch: {folder}")
    return {k: v for k, v in data.items() if v is None or type(v) in (float, int, bool)}


def summarize(rows):
    by_condition = defaultdict(list)
    for row in rows:
        by_condition[row["study"], row["condition"]].append(row)
    summaries = []
    for (study, condition), all_rows in by_condition.items():
        valid = [r for r in all_rows if r["status"] == "valid"]
        keys = sorted({k for r in valid for k in r if k not in {"replicate", "attempt", "pairs"}})
        for key in keys:
            values = [r[key] for r in valid if type(r.get(key)) in (float, int, bool)]
            if values:
                summaries.append(
                    dict(
                        study=study,
                        condition=condition,
                        metric=key,
                        n=len(values),
                        valid=len(valid),
                        attempts=len(all_rows),
                        mean=statistics.fmean(values),
                        sample_sd=statistics.stdev(values) if len(values) > 1 else None,
                        minimum=min(values),
                        maximum=max(values),
                    )
                )
    return summaries


def check_public():
    """Recompute the published statistics without access to Redis or the private exports."""
    with (PUBLIC / "trials.csv").open(encoding="utf-8", newline="") as src:
        trials = list(csv.DictReader(src))
    spec = tomllib.loads((SPEC / "matrix.toml").read_text("utf-8"))
    valid = Counter(
        (r["study"], r["condition"], int(r["replicate"])) for r in trials if r["status"] == "valid"
    )
    if valid != Counter(schedule(spec)) or len({r["run_id"] for r in trials}) != len(trials):
        raise ValueError("incomplete matrix or duplicate run identity")
    metadata = {
        "study",
        "condition",
        "replicate",
        "attempt",
        "run_id",
        "status",
        "pairs",
        "start_utc",
        "end_utc",
        "revision",
        "profile",
        "protocol_fingerprint",
    }
    for trial in trials:
        if trial["protocol_fingerprint"] != fingerprint(trial["study"]):
            raise ValueError(f"protocol differs for {trial['run_id']}")
        for key in trial.keys() - metadata:
            value = trial[key]
            trial[key] = json.loads(value.lower()) if value else None
    with (PUBLIC / "summary.csv").open(encoding="utf-8", newline="") as src:
        published = list(csv.DictReader(src))
    expected = [
        {k: "" if v is None else str(v) for k, v in row.items()} for row in summarize(trials)
    ]
    if expected != published:
        raise ValueError("summary.csv differs from independent trial observations")
    print(f"Verified {len(valid)} cells, {len(trials)} attempts and {len(expected)} statistics")
    return expected


def analyze():
    from p71_recovery_figures import publish_deliveries

    spec = tomllib.loads((SPEC / "matrix.toml").read_text("utf-8"))
    cells = list(schedule(spec))
    rows, ids, valid_cells = [], set(), set()
    runtimes = defaultdict(set)
    fault_folders = []
    for study, condition, rep in cells:
        journal = [
            read(p) for p in (OUT / "runs" / study / condition / f"r{rep}").glob("*/trial.json")
        ]
        for attempt, r in enumerate(sorted(journal, key=lambda trial: trial["start_utc"]), 1):
            folder = OUT / "runs" / study / condition / f"r{rep}" / r["run_id"]
            if r["run_id"] in ids or (study, condition, rep) != (
                r["study"],
                r["condition"],
                r["replicate"],
            ):
                raise ValueError(f"duplicate or mismatched trial: {folder}")
            ids.add(r["run_id"])
            row = dict(
                study=study,
                condition=condition,
                replicate=rep,
                attempt=attempt,
                run_id=r["run_id"],
                status=r["status"],
                pairs=r["pairs"],
                start_utc=r["start_utc"],
                end_utc=r.get("end_utc"),
                revision=r["revision"],
                profile=r["profile"],
                protocol_fingerprint=r["protocol"],
            )
            if r["status"] == "valid":
                cell = (study, condition, rep)
                if cell in valid_cells or r["pilot"] or r["protocol"] != fingerprint(study):
                    raise ValueError(f"invalid replicate/protocol: {folder}")
                valid_cells.add(cell)
                if (r["profile"], r["pairs"]) != (spec[study]["profile"], spec[study]["pairs"]):
                    raise ValueError(f"experimental conditions changed: {folder}")
                images = read(folder / "images.json")
                runtimes[study].add(json.dumps(images, sort_keys=True))
                row.update(validate(folder, r))
                if study in {"S4Pause", "S4Kill", "Partition"}:
                    fault_folders.append(folder)
            rows.append(row)
    if any(len(variants) > 1 for variants in runtimes.values()):
        raise ValueError("runtime image identity changed within a formal study")
    if not rows:
        raise ValueError("no supplementary attempts yet")
    PUBLIC.mkdir(exist_ok=True)
    write_csv(PUBLIC / "trials.csv", rows)
    write_csv(PUBLIC / "summary.csv", summarize(rows))
    publish_deliveries(fault_folders)
    index = []
    for path in sorted(OUT.glob("*/*/*/r*/*/trial.json")):
        r = read(path)
        index.append(
            dict(
                run_id=r["run_id"],
                study=r["study"],
                condition=r["condition"],
                replicate=r["replicate"],
                pilot=r["pilot"],
                status=r["status"],
                journal=path.relative_to(OUT).as_posix(),
                evidence=sorted(f.name for f in path.parent.iterdir() if f.is_file()),
            )
        )
    save(OUT / "experiment-index.json", index)
    print(
        f"{len(valid_cells)}/{len(cells)} valid cells; attempts {dict(Counter(r['status'] for r in rows))}"
    )
