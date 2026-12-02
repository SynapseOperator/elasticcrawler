"""Run the isolated P7.1 matrix and keep a permanent record of every attempt."""

import argparse
import hashlib
import random
import subprocess
import sys
import tomllib
import uuid
from pathlib import Path

from p7 import ROOT, capture, exclusive, read, save, utc, verified
from p7_compose import Trial

SPEC = ROOT / "experiments/supplementary"
OUT = ROOT / "artifacts/p7-1"
STUDIES = ("S3", "S4Pause", "S4Kill", "Net", "Partition")


def study_evidence(study):
    if study == "S3":
        return [
            "postgres-before.json",
            "postgres-after.json",
            "postgres-activity.jsonl",
            "postgres-summary.json",
        ]
    files = ["network.json"] if study in {"Net", "Partition"} else []
    if study != "Net":
        files.extend(["faults.json", "recovery.json", "delivery-timeline.json"])
    if study in {"S4Pause", "Partition"}:
        files.append("fencing-probe.json")
    if study == "Partition":
        files.append("partition-client-settings.json")
    return files


def verified_study(folder, record):
    return (
        verified(folder)
        and read(folder / "metrics.json")["run_id"] == record["run_id"]
        and all(
            (folder / f).is_file() and (folder / f).stat().st_size
            for f in study_evidence(record["study"])
        )
    )


def schedule(spec):
    for study in STUDIES:
        config = spec[study]
        for rep in range(1, config["repetitions"] + 1):
            conditions = list(config["conditions"])
            random.Random(f"{spec['order_seed']}/{study}/{rep}").shuffle(conditions)
            for condition in conditions:
                yield study, condition, rep


def fingerprint(study=None):
    frozen = (
        (SPEC / "protocol.md").read_text("utf-8").encode()
        + b"\0"
        + (SPEC / "matrix.toml").read_text("utf-8").encode()
    )
    if study == "Partition":
        frozen += b"\0" + (SPEC / "partition-amendment.md").read_text("utf-8").encode()
    return hashlib.sha256(frozen).hexdigest()


def one(folder, spec):
    record = read(folder / "trial.json")
    group = record["study"]
    condition = record["condition"]
    if group == "S3":
        from p71_pg import PgStudy

        study = PgStudy(condition, spec["batch_size"], spec["batch_wait_ms"])
    else:
        from p71_fault import FaultStudy

        study = FaultStudy(condition, seed=spec["order_seed"])
    trial = Trial(record["run_id"], folder, record["profile"], 1200)
    result = trial.execute(group, condition, record["pairs"], study=study)
    if read(folder / "storage/export/reconciliation.json")["ok"] is not True:
        raise ValueError("trial did not reconcile")
    result["evidence"].extend(study_evidence(group))
    save(folder / "metrics.json", result)


def run_attempt(spec, group, condition, rep, pilot_profile, retry):
    root = OUT / ("pilots" if pilot_profile else "runs") / group / condition / f"r{rep}"
    prior = sorted(root.glob("*/trial.json"))
    for file in prior:
        previous = read(file)
        if previous["status"] == "valid" and not pilot_profile:
            if previous["protocol"] != fingerprint(group) or not verified_study(
                file.parent, previous
            ):
                raise ValueError(f"existing evidence or protocol changed: {file}")
            return
        if previous["status"] == "running":
            project = "elasticcrawler-p7-" + previous["run_id"]
            if capture(
                "docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"
            ):
                raise RuntimeError(
                    f"inspect still-live trial {previous['run_id']} before restarting"
                )
            if (file.parent / "metrics.json").exists() and verified_study(file.parent, previous):
                previous.update(status="valid", end_utc=utc(), recovered_journal=True)
                save(file, previous)
                if not pilot_profile:
                    return
            else:
                previous.update(status="interrupted", end_utc=utc())
                save(file, previous)
    if prior and not retry and not pilot_profile:
        raise ValueError(
            f"earlier unsuccessful attempt for {root}; record the repair and use --retry"
        )
    run_id = f"s71-{condition.replace('_', '-')}-{rep}-{uuid.uuid4().hex[:8]}"
    folder = root / run_id
    folder.mkdir(parents=True)
    record = dict(
        run_id=run_id,
        study=group,
        condition=condition,
        replicate=rep,
        pilot=bool(pilot_profile),
        profile=pilot_profile or spec[group]["profile"],
        pairs=spec[group]["pairs"],
        revision=capture("git", "rev-parse", "HEAD"),
        protocol=fingerprint(group),
        start_utc=utc(),
        status="running",
    )
    save(folder / "trial.json", record)
    print(f"{record['start_utc']} starting {run_id}", flush=True)
    with (folder / "runner.log").open("x", encoding="utf-8") as log:
        code = subprocess.call(
            [sys.executable, __file__, "one", "--folder", str(folder)],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    record.update(
        end_utc=utc(),
        exit_code=code,
        status="valid" if code == 0 and verified_study(folder, record) else "failed",
    )
    save(folder / "trial.json", record)
    print(f"{record['end_utc']} {record['status']} {run_id}", flush=True)
    if record["status"] != "valid":
        raise RuntimeError(f"inspect {folder / 'runner.log'}")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "action",
        choices=["plan", "status", "pilot", "run", "summarize", "check-public", "redraw", "one"],
    )
    cli.add_argument("--study", choices=STUDIES)
    cli.add_argument("--condition")
    cli.add_argument("--rep", type=int)
    cli.add_argument(
        "--profile", choices=["configs/small.toml", "configs/medium.toml", "configs/p7-scale.toml"]
    )
    cli.add_argument("--retry", action="store_true")
    cli.add_argument("--folder", type=Path, help=argparse.SUPPRESS)
    args = cli.parse_args()
    spec = tomllib.loads((SPEC / "matrix.toml").read_text("utf-8"))
    if args.action == "one":
        folder = args.folder.resolve()
        folder.relative_to(OUT)
        one(folder, spec)
        return
    if args.action == "summarize":
        from p71_analysis import analyze

        analyze()
        return
    if args.action == "redraw":
        from p71_recovery_figures import plot

        plot()
        return
    if args.action == "check-public":
        from p71_analysis import check_public

        check_public()
        return
    if args.action == "pilot" and not (args.study and args.condition and args.profile):
        cli.error("pilot requires --study, --condition and --profile")
    if args.action != "pilot" and args.profile:
        cli.error("--profile applies only to pilots")
    cells = [
        (g, c, r)
        for g, c, r in schedule(spec)
        if (not args.study or g == args.study)
        and (not args.condition or c == args.condition)
        and (args.rep is None or r == args.rep)
    ]
    if not cells:
        cli.error("no matching matrix cells")
    if args.action == "pilot":
        cells = cells[:1]
    if args.action in {"plan", "status"}:
        for g, c, r in cells:
            statuses = [
                read(f)["status"]
                for f in sorted((OUT / "runs" / g / c / f"r{r}").glob("*/trial.json"))
            ]
            print(g, c, r, ",".join(statuses) or "pending")
        return
    # Share the original P7 scheduler's host-wide experiment lock.
    (ROOT / "artifacts/p7").mkdir(parents=True, exist_ok=True)
    with exclusive():
        for g, c, r in cells:
            run_attempt(spec, g, c, r, args.profile, args.retry)


if __name__ == "__main__":
    main()
