"""Run the bounded TLC checks and retain the unabridged output of every case."""

import argparse
import hashlib
import json
import re
import subprocess
import tempfile
from pathlib import Path

RELEASE = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar"
SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
CASES = {
    "Safety": None,
    "TwoTasks": None,
    "BrokenLease": "AuthorizedPublications",
    "BrokenBinding": "OriginalResponse",
    "RecoveryWitness": "NoRecoveredFinish",
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    args = parser.parse_args()
    jar = args.jar.resolve()
    if hashlib.sha256(jar.read_bytes()).hexdigest() != SHA256:
        parser.error(f"expected the v1.7.4 JAR from {RELEASE}")
    args.output.mkdir(parents=True, exist_ok=False)
    summary = {"jar": RELEASE, "sha256": SHA256, "cases": []}
    spec_dir = Path(__file__).resolve().parent
    for name, expected in CASES.items():
        with tempfile.TemporaryDirectory() as states:
            cmd = [
                "java",
                "-Xmx512m",
                "-XX:+UseSerialGC",
                "-cp",
                str(jar),
                "tlc2.TLC",
                "-workers",
                "1",
                "-fp",
                "0",
                "-seed",
                "71001",
                "-metadir",
                states,
                "-config",
                f"{name}.cfg",
                "LeaseFencing.tla",
            ]
            run = subprocess.run(
                cmd, cwd=spec_dir, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False
            )
        (args.output / f"{name}.log").write_bytes(run.stdout)
        output = run.stdout.decode("utf-8", errors="replace")
        counts = re.search(r"(\d+) states generated, (\d+) distinct states found", output)
        violation = re.search(r"Error: Invariant (\w+) is violated", output)
        actual = violation[1] if violation else None
        ok = (
            counts is not None
            and actual == expected
            and run.returncode == (12 if expected else 0)
            and (expected is not None or "0 states left on queue." in output)
        )
        item = {
            "configuration": name,
            "exit_code": run.returncode,
            "generated": int(counts[1]) if counts else None,
            "distinct": int(counts[2]) if counts else None,
            "violated_invariant": actual,
            "witness_steps": re.findall(r"^State \d+: <([A-Za-z]+)", output, re.MULTILINE),
            "expected_outcome_observed": ok,
        }
        summary["cases"].append(item)
        print(name, item["distinct"], actual, flush=True)
    (args.output / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    return int(any(not case["expected_outcome_observed"] for case in summary["cases"]))


if __name__ == "__main__":
    raise SystemExit(main())
