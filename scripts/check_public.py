"""Check names and staged contents before publication. Print paths only on failure."""

import re
import subprocess
from pathlib import PurePosixPath

BLOCKED_SUFFIXES = {
    ".doc",
    ".docx",
    ".pptx",
    ".pdf",
    ".pem",
    ".key",
    ".pfx",
    ".p12",
    ".log",
    ".jsonl",
    ".ndjson",
}
BLOCKED_DIRS = {"artifacts", ".venv", "__pycache__", ".pytest_cache", ".ruff_cache"}
CREDENTIALS = re.compile(
    rb"-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----"
    rb"|\bgh[pousr]_[A-Za-z0-9]{32,}\b|\bgithub_pat_[A-Za-z0-9_]{30,}\b"
    rb"|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|\bxox[baprs]-[A-Za-z0-9-]{20,}"
    rb"|\bsk-(?:proj-)?[A-Za-z0-9_-]{32,}"
)


def main() -> None:
    paths = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")
    failures = []
    for filename in filter(None, paths):
        path = PurePosixPath(filename)
        if (
            path.suffix.lower() in BLOCKED_SUFFIXES
            or BLOCKED_DIRS.intersection(path.parts)
            or path.name in {".env", "id_rsa", "id_ed25519", ".netrc", ".npmrc", ".pypirc"}
            or (path.name.startswith(".env.") and path.name != ".env.example")
            or path.parts[:2] == ("experiments", "output")
        ):
            failures.append(f"restricted file: {path}")
            continue
        data = subprocess.check_output(["git", "show", f":{filename}"])
        if CREDENTIALS.search(data):
            failures.append(f"credential pattern: {path}")
    if failures:
        raise SystemExit("\n".join(failures))
    print(f"Checked {len(paths) - 1} staged paths and blobs for restricted files and credentials.")


if __name__ == "__main__":
    main()
