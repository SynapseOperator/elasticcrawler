"""Navigate, run and reproduce the frozen ElasticCrawler studies."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from p7 import matrix, schedule  # noqa: E402
from p7_supplementary import SPEC  # noqa: E402
from p7_supplementary import schedule as supplementary_schedule  # noqa: E402

MAIN = {
    "correctness": "E1",
    "io": "E2A",
    "parser": "E2B",
    "scaling": "E3",
    "recovery": "E4",
    "hashing": "E5",
    "membership": "E5R",
    "autoscaling": "E6",
    "dedup-memory": "E7A",
    "dedup-coverage": "E7B",
}
SUPPLEMENT = {
    "database": "S3",
    "pause": "S4Pause",
    "worker-loss": "S4Kill",
    "network": "Net",
    "partition": "Partition",
}
STUDIES = MAIN | SUPPLEMENT
OUTPUT = ROOT / "artifacts/reproduction"


def public_tables(out):
    from p7_public_tables import check_supplements
    from p7_publish import read_trials, stats_tables
    from p71_analysis import check_public, write_csv

    main = ROOT / "experiments/results"
    primary = out / "primary"
    primary.mkdir(parents=True, exist_ok=True)
    for name, content in stats_tables(read_trials(main), matrix()).items():
        if content != (main / name).read_text(encoding="utf8"):
            raise ValueError(f"published {name} differs from recomputed statistics")
        (primary / name).write_text(content, encoding="utf8", newline="")
    check_supplements(main, primary)
    extra = out / "supplementary"
    extra.mkdir(parents=True, exist_ok=True)
    write_csv(extra / "summary.csv", check_public())
    print("Verified both published trial reductions.", flush=True)


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="list study names and frozen matrix identifiers")
    for name in ("plan", "status", "run"):
        command = sub.add_parser(
            name,
            help={
                "plan": "show frozen trial order",
                "status": "show local attempt status",
                "run": "execute a selected study",
            }[name],
        )
        command.add_argument("--experiment", choices=STUDIES, required=name == "run")
        command.add_argument("--condition")
        command.add_argument("--rep", type=int)
    sub.add_parser("verify", help="check both public datasets without starting services")
    sub.add_parser(
        "summarize", help="write recomputed public statistics under artifacts/reproduction"
    )
    sub.add_parser("redraw", help="regenerate 19 public figure pairs under artifacts/reproduction")
    formal = sub.add_parser("formal-check", help="run the pinned TLC model and its mutations")
    formal.add_argument("--jar", required=True, type=Path)
    formal.add_argument("--output", required=True, type=Path)
    args = cli.parse_args(argv)
    if args.command == "list":
        for name, code in STUDIES.items():
            print(f"{name:16} {code}")
        return 0
    if args.command in {"plan", "status", "run"}:
        if not args.experiment and (args.condition is not None or args.rep is not None):
            cli.error("select --experiment when filtering by condition or repetition")
        names = [args.experiment] if args.experiment else list(STUDIES)
        if args.command == "plan":
            primary = matrix()
            extra = tomllib.loads((SPEC / "matrix.toml").read_text("utf8"))
            selected = {STUDIES[name] for name in names}
            cells = [
                row
                for row in [*schedule(primary, MAIN.values()), *supplementary_schedule(extra)]
                if row[0] in selected
                and (args.condition is None or row[1] == args.condition)
                and (args.rep is None or row[2] == args.rep)
            ]
            if not cells:
                cli.error("no matching frozen trial")
            for row in cells:
                print(*row)
            return 0
        commands = []
        for studies, script, flag in (
            (MAIN, "p7.py", "--experiment"),
            (SUPPLEMENT, "p7_supplementary.py", "--study"),
        ):
            if args.experiment and args.experiment not in studies:
                continue
            cmd = ["scripts/" + script, args.command]
            if args.experiment:
                cmd += [flag, studies[args.experiment]]
            if args.condition is not None:
                cmd += ["--condition", args.condition]
            if args.rep is not None:
                cmd += ["--rep", str(args.rep)]
            commands.append(cmd)
    elif args.command == "formal-check":
        commands = [
            [
                "formal/lease-fencing/check.py",
                "--jar",
                str(args.jar.resolve()),
                "--output",
                str(args.output.resolve()),
            ]
        ]
    elif args.command == "verify":
        with tempfile.TemporaryDirectory() as tmp:
            public_tables(Path(tmp))
        return 0
    else:
        public_tables(OUTPUT)
        if args.command == "summarize":
            print(OUTPUT)
            return 0
        extra = OUTPUT / "supplementary"
        # The legacy table/figure writers read and write beside their input CSVs.
        for source in (SPEC / "results").glob("*.csv"):
            if source.name != "summary.csv":
                shutil.copyfile(source, extra / source.name)
        commands = [
            ["scripts/p7_publish.py", "redraw", "--output", str(OUTPUT / "primary")],
            ["scripts/p7_supplementary.py", "redraw"],
            ["scripts/p71_pg_report.py", "--from-public"],
            ["scripts/p71_fault_tables.py", "--from-public"],
            ["scripts/p71_ttl.py", "--from-public"],
        ]
    env = os.environ.copy()
    if args.command == "redraw":
        env["EC_SUPPLEMENTARY_RESULTS"] = str(extra)
    for cmd in commands:
        result = subprocess.run([sys.executable, *cmd], cwd=ROOT, env=env)
        if result.returncode:
            return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
