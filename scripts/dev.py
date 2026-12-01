"""Project commands shared by Make, Windows and CI."""

import argparse
import http.client
import os
import secrets
import subprocess
import sys
import uuid
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
COMPOSE = ["docker", "compose"]


def run(*args: str | Path) -> None:
    subprocess.run(args, check=True)


def run_tests(suite: str = "") -> None:
    directory = Path("artifacts/tests")
    if suite:
        directory /= suite
    directory.mkdir(parents=True, exist_ok=True)
    # The Linux runner must own the reports written into its bind mount.
    user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name == "posix" else []
    run(*COMPOSE, "up", "--detach", "--wait", "redis", "postgres")
    run(*COMPOSE, "build", "integration")
    coverage = [
        *COMPOSE,
        "run",
        "--rm",
        "--no-deps",
        *user,
        "-e",
        f"COVERAGE_FILE=/app/{directory.as_posix()}/.coverage",
        "integration",
        "-m",
        "coverage",
    ]
    run(
        *coverage,
        "run",
        "-m",
        "pytest",
        "-q",
        "-o",
        "cache_dir=/tmp/pytest-cache",
        f"--junitxml={directory.as_posix()}/junit.xml",
        (Path("tests") / suite).as_posix(),
    )
    run(*coverage, "report", "--show-missing")
    run(*coverage, "xml", "-o", f"{directory.as_posix()}/coverage.xml")


def setup() -> None:
    if sys.version_info[:2] != (3, 12):
        raise SystemExit("Run setup with Python 3.12.")
    if not Path(".env").exists():
        template = Path(".env.example").read_text(encoding="utf-8")
        fd = os.open(".env", os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(
                template.replace(
                    "POSTGRES_PASSWORD=\n", f"POSTGRES_PASSWORD={secrets.token_urlsafe(32)}\n"
                )
            )
    if not PYTHON.exists():
        venv.create(".venv", with_pip=True)
    run(PYTHON, "-m", "pip", "install", "--constraint", "requirements-dev.lock", "-e", ".[dev]")


def smoke() -> None:
    published = subprocess.check_output([*COMPOSE, "port", "simweb", "80"], text=True).strip()
    host, port = published.rsplit(":", 1)
    assert host == "127.0.0.1", "SimWeb must only be exposed on loopback"
    conn = http.client.HTTPConnection(host, int(port), timeout=5)
    conn.request("GET", "/p/0", headers={"Host": "site-001.sim"})
    response = conn.getresponse()
    body = response.read()
    conn.close()
    assert response.status == 200 and response.headers.get_content_type() == "text/html"
    assert b"<title>Page 0" in body and b'href="' in body
    print(f"Host-routed seed returned HTTP 200, {len(body)} bytes at {published}", flush=True)
    probe = """
import socket
from http.client import HTTPConnection

target = socket.gethostbyname('simweb')
for site in range(1, 201):
    assert socket.gethostbyname(f'site-{site:03}.sim') == target
conn = HTTPConnection('site-001.sim', timeout=5)
conn.request('GET', '/p/0')
response = conn.getresponse()
assert response.status == 200 and b'href="' in response.read()
print('Verified 200 Docker DNS aliases and HTTP via the virtual hostname')
"""
    run(*COMPOSE, "exec", "-T", "simweb", "python", "-c", probe)
    for command in ("XADD", "BF.ADD"):
        result = subprocess.check_output(
            [*COMPOSE, "exec", "-T", "redis", "redis-cli", "--raw", "COMMAND", "INFO", command],
            text=True,
        )
        assert result.splitlines()[0].lower() == command.lower(), f"Missing Redis {command}"
    value = subprocess.check_output(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres",
            "sh",
            "-c",
            'PGPASSWORD="$POSTGRES_PASSWORD" exec psql -h 127.0.0.1 -U elasticcrawler -Atc "SELECT 1"',
        ],
        text=True,
    )
    assert value.strip() == "1"
    print("Redis Streams, Bloom commands and PostgreSQL SELECT 1 verified")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=(
            "setup up down logs test test-p2 test-p3 lint format truth smoke crawl crawl-p3 "
            "reconcile bench-parser hash-study observe-up observe-down observe-smoke"
        ).split(),
    )
    parser.add_argument("--parser-mode", choices=("thread", "process"), default="thread")
    parser.add_argument(
        "--output", type=Path, help="crawl directory under artifacts/runs, or benchmark JSON"
    )
    parser.add_argument("--profile", type=Path, default=Path("configs/small.toml"))
    args = parser.parse_args()
    command = args.command
    os.chdir(ROOT)
    match command:
        case "setup":
            setup()
        case "observe-up" | "observe-down" | "observe-smoke":
            run(PYTHON, "scripts/observe.py", command.removeprefix("observe-"))
        case "up":
            run(*COMPOSE, "up", "--build", "--detach", "--wait", "--wait-timeout", "120")
        case "down":
            run(*COMPOSE, "down")
        case "logs":
            run(*COMPOSE, "logs", "--no-color", "--tail", "50")
        case "smoke":
            smoke()
        case "lint":
            run(PYTHON, "-m", "ruff", "check", ".")
            run(PYTHON, "-m", "ruff", "format", "--check", ".")
        case "format":
            run(PYTHON, "-m", "ruff", "format", ".")
        case "test" | "test-p2" | "test-p3":
            run_tests(command.partition("-")[2])
        case "crawl-p3":
            run(
                PYTHON,
                "scripts/p3.py",
                "--profile",
                args.profile,
                "--parser-mode",
                args.parser_mode,
            )
        case "hash-study":
            run(PYTHON, "scripts/p3.py", "hash-study")
        case "crawl":
            root = Path("artifacts/runs")
            target = args.output or root / uuid.uuid4().hex
            relative = target.resolve().relative_to(root.resolve())
            target.mkdir(parents=True, exist_ok=True)
            user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name == "posix" else []
            run(
                *COMPOSE,
                "run",
                "--build",
                "--rm",
                "--no-deps",
                *user,
                "crawler",
                "crawl",
                "--compose",
                "--profile",
                args.profile.as_posix(),
                "--parser-mode",
                args.parser_mode,
                "--output",
                (Path("artifacts/runs") / relative).as_posix(),
            )
            (root / "last-run.txt").write_text(str(relative.as_posix()), encoding="utf-8")
            print(f"Saved crawl in {target}")
        case "reconcile":
            root = Path("artifacts/runs")
            target = args.output or root / (root / "last-run.txt").read_text(encoding="utf-8")
            truth = target / "oracle" / "truth.jsonl"
            run(
                PYTHON,
                "-m",
                "elasticcrawler.simweb",
                "truth",
                "--config",
                args.profile,
                "--output",
                truth,
            )
            run(PYTHON, "-m", "elasticcrawler.cli", "reconcile", "--run", target, "--truth", truth)
        case "bench-parser":
            published = subprocess.check_output([*COMPOSE, "port", "simweb", "80"], text=True)
            port = published.strip().rsplit(":", 1)[1]
            run(
                PYTHON,
                "-m",
                "elasticcrawler.bench",
                "--port",
                port,
                "--output",
                args.output or Path("artifacts/p1/bench.json"),
            )
        case "truth":
            target = Path("artifacts/small/truth.jsonl")
            target.parent.mkdir(parents=True, exist_ok=True)
            cli = [PYTHON, "-m", "elasticcrawler.simweb"]
            run(*cli, "truth", "--config", "configs/small.toml", "--output", target)
            run(*cli, "verify", "--config", "configs/small.toml", "--input", target)


if __name__ == "__main__":
    main()
