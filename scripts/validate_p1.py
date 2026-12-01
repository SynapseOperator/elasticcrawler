"""Run the medium HTTP acceptance test and isolated SimWeb fault trials locally."""

import argparse
import json
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Thread

from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server


@contextmanager
def site(config):
    with create_server(config, ("127.0.0.1", 0)) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def launch(output: Path, port: int, profile: Path, *args: str, expected: int = 0):
    command = [
        sys.executable,
        "-m",
        "elasticcrawler.cli",
        "crawl",
        "--profile",
        str(profile),
        "--endpoint-port",
        str(port),
        "--output",
        str(output),
        *args,
    ]
    result = subprocess.run(command, check=False)
    if result.returncode != expected:
        raise RuntimeError(f"crawl exited {result.returncode}, expected {expected} in {output}")
    return json.loads((output / "run.json").read_text(encoding="utf-8"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="a new evidence directory")
    parser.add_argument("--trial", choices=["medium", "faults"], required=True)
    args = parser.parse_args()
    root = args.output
    root.mkdir(parents=True, exist_ok=False)
    if args.trial == "medium":
        profile = Path("configs/medium.toml")
        config = Config.from_file(profile)
        with site(config) as port:
            launch(root / "run", port, profile, "--concurrency", "8", "--per-host", "2")
        # The crawler has already exited when the offline oracle is first produced.
        truth = root / "truth.jsonl"
        export_truth(config, truth)
        score = reconcile(root / "run", truth)
        if not score["ok"]:
            raise ValueError(f"medium trial did not reconcile: {root}")
        print(json.dumps(score, indent=2))
        return

    profile = Path("configs/small.toml")
    config = replace(Config.from_file(profile), faults=True, timeout_ms=600)
    base = "http://site-001.sim/fault/"
    with site(config) as port:
        denied = launch(root / "robots", port, profile, "--seed", base + "error", expected=1)
        if denied["status"] != "completed_with_failures":
            raise ValueError("robots trial must finish with a denied task")
        fail = json.loads((root / "robots/failures.jsonl").read_text(encoding="utf-8"))
        if fail["error"] != "robots_denied":
            raise ValueError(f"unexpected robots result: {fail}")
        manifest = launch(
            root / "fixtures",
            port,
            profile,
            "--seed",
            base + "error",
            "--seed",
            base + "timeout",
            "--seed",
            base + "redirect",
            "--seed",
            base + "loop-a",
            "--seed",
            base + "calendar/0",
            "--local-faults",
            "--timeout",
            "0.25",
            "--retries",
            "1",
            "--max-depth",
            "2",
            "--concurrency",
            "3",
            expected=1,
        )
        failures = {
            r["canonical_url"]: r
            for r in (
                json.loads(line)
                for line in (root / "fixtures/failures.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
            )
        }
        for suffix, reason in [("error", "http_5xx"), ("timeout", "timeout")]:
            record = failures[base + suffix]
            if (record["error"], record["attempts"]) != (reason, 2):
                raise ValueError(f"unexpected retry result for {suffix}: {record}")
        pages = {
            r["canonical_url"]: r
            for r in (
                json.loads(line)
                for line in (root / "fixtures/pages.jsonl").read_text(encoding="utf-8").splitlines()
            )
        }
        if pages[base + "redirect"]["effective_url"] != "http://site-001.sim/p/0":
            raise ValueError("unexpected redirect target")
        if not {base + "loop-a", base + "loop-b", base + "calendar/2"} <= pages.keys():
            raise ValueError("missing loop or calendar pages")
        if manifest["status"] != "limited" or manifest["reason_counts"].get("max_depth", 0) < 1:
            raise ValueError("calendar must stop at the configured depth")
        if set(failures) != {base + "error", base + "timeout"}:
            raise ValueError("unexpected additional failures")
        print(
            json.dumps(
                {
                    "robots": fail["error"],
                    "status": manifest["status"],
                    "limits": manifest["reason_counts"],
                    "expected_failures": failures,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
