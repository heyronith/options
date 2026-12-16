"""Local pre-publication checks. Scan the index and every reachable historical blob."""

import re
import subprocess


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args])


# Value side requires quotes so Python identifier echoes like
# ``"account_id": account_id`` do not false-positive; .env paths are
# already blocked via ``artifact``.
secret = re.compile(
    rb"-----BEGIN [^-]*PRIVATE KEY|(?:AKIA|ASIA)[A-Z0-9]{16}|gh[pousr]_[\w]{30,}"
    rb"|github_pat_[\w]{35,}|sk-[\w-]{30,}|https?://[^/\s]+:[^/\s]+@"
    rb"|(?:app[_-]?(?:secret|key)|password|account[_-]?(?:id|number)|access_token|api_key)"
    rb"""['"]?\s*[:=]\s*['"][a-z\d_-]{8,}['"]\s*[,}\n]""",
    re.I,
)
artifact = re.compile(
    r"(^|/)(\.env(?!\.example$)|\.aws/|credentials/|secrets/|datasets?/|logs/)"
    r"|\.(pem|key|p12|pfx|log|csv|parquet|feather|arrow|db|duckdb|sqlite3?|pyc)$",
    re.I,
)
objects = {}
for line in git("rev-list", "--objects", "--all", "--reflog").decode().splitlines():
    sha, _, path = line.partition(" ")
    if path:
        objects[sha] = path
for line in git("ls-files", "-s").decode().splitlines():
    meta, path = line.split("\t", 1)
    objects[meta.split()[1]] = path
for sha, path in objects.items():
    if git("cat-file", "-t", sha) != b"blob\n":
        continue
    data = git("cat-file", "blob", sha)
    if artifact.search(path) or b"\0" in data or secret.search(data):
        raise SystemExit(f"review flagged object {sha[:8]} ({path})")
    if "fixtures/" in path and b"synthetic" not in data:
        raise SystemExit("unmarked fixture")
if secret.search(git("log", "--all", "--reflog", "--format=%B")):
    raise SystemExit("review flagged commit text")
print("index and reachable history scan passed")
