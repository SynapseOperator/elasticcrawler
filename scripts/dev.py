"""Local P0 commands, shared by Make, Windows and CI."""

import argparse
import http.client
import os
import secrets
import subprocess
import sys
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
COMPOSE = ["docker", "compose"]


def run(*args: str | Path) -> None:
    subprocess.run(args, check=True)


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
        "command", choices="setup up down logs test lint format truth smoke".split()
    )
    command = parser.parse_args().command
    os.chdir(ROOT)
    match command:
        case "setup":
            setup()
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
        case "test":
            Path("artifacts/tests").mkdir(parents=True, exist_ok=True)
            run(
                PYTHON,
                "-m",
                "coverage",
                "run",
                "-m",
                "pytest",
                "-q",
                "--junitxml=artifacts/tests/junit.xml",
            )
            run(PYTHON, "-m", "coverage", "report", "--show-missing")
            run(PYTHON, "-m", "coverage", "xml", "-o", "artifacts/tests/coverage.xml")
        case "truth":
            target = Path("artifacts/small/truth.jsonl")
            target.parent.mkdir(parents=True, exist_ok=True)
            cli = [PYTHON, "-m", "elasticcrawler.simweb"]
            run(*cli, "truth", "--config", "configs/small.toml", "--output", target)
            run(*cli, "verify", "--config", "configs/small.toml", "--input", target)


if __name__ == "__main__":
    main()
