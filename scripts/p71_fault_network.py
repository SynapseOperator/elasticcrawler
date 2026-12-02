"""Network apparatus restricted to private endpoints of one fresh P7.1 trial."""

import ipaddress
import json
import re
import subprocess

IMAGE = "ghcr.io/nicolaka/netshoot:v0.16@sha256:b09d9b21381f47a79b3cbcb30da25266dc17186ea00ae65e99fdc51396f48e70"
PARTITION_URL = "redis://redis:6379/0?socket_timeout=45&socket_connect_timeout=45"

# A connected diagnostic client uses PID 1's URL and exactly the Worker's installed factory.
CLIENT = """
import json
import redis
from pathlib import Path
args = Path('/proc/1/environ').read_bytes().split(b'\\0')
url = next(x.partition(b'=')[2].decode() for x in args if x.startswith(b'EC_REDIS_URL='))
with redis.Redis.from_url(url, protocol=2) as client:
    conn = client.connection_pool.get_connection()
    try:
        print(json.dumps(dict(redis_py=redis.__version__, read_s=conn.socket_timeout,
            connect_s=conn.socket_connect_timeout, connected_socket_s=conn._sock.gettimeout(),
            retries=conn.retry.get_retries())))
    finally:
        client.connection_pool.release(conn)
"""


def service(trial, role, cid):
    info = json.loads(trial.docker("inspect", cid))[0]
    project = "elasticcrawler-p7-" + trial.run_id
    config = info["Config"]
    labels = config["Labels"]
    network = project + "_default"
    if not (
        re.fullmatch(r"s71-[a-z0-9-]+", trial.run_id)
        and trial.project == project
        and labels.get("com.docker.compose.project") == project
        and labels.get("com.docker.compose.service") == role
        and not info["HostConfig"]["NetworkMode"].startswith(("host", "container:"))
        and set(info["NetworkSettings"]["Networks"]) == {network}
        and info["State"]["Running"]
    ):
        raise ValueError(f"refused target outside dedicated {role} namespace")
    if (
        role in {"fetcher", "parser", "controller"}
        and "EC_RUN_ID=" + trial.run_id not in config["Env"]
    ):
        raise ValueError("worker run identity mismatch")
    if role in {"fetcher", "parser"} and info["HostConfig"]["RestartPolicy"]["Name"] not in (
        "",
        "no",
    ):
        raise ValueError("fault trials require non-restarting workers")
    ip = info["NetworkSettings"]["Networks"][network]["IPAddress"]
    if not ipaddress.ip_address(ip).is_private:
        raise ValueError("experiment endpoints must use private bridge addresses")
    return dict(
        id=info["Id"],
        hostname=config["Hostname"],
        address=ip,
        pid=info["State"]["Pid"],
        running=info["State"]["Running"],
        paused=info["State"]["Paused"],
    )


def helper(trial, cid):
    # No host mounts, no published ports, no host namespace or Docker API access.
    return trial.docker(
        "run",
        "-d",
        "--rm",
        "--read-only",
        "--tmpfs",
        "/run:rw,nosuid,nodev,noexec,size=1m",
        "--cap-drop",
        "ALL",
        "--cap-add",
        "NET_ADMIN",
        "--network",
        "container:" + cid,
        "--label",
        "elasticcrawler.p71.run=" + trial.run_id,
        "--entrypoint",
        "sleep",
        IMAGE,
        "1800",
    )


def ping(trial):
    command = (
        "run",
        "--rm",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--cap-add",
        "NET_RAW",
        "--network",
        trial.project + "_default",
        "--label",
        "elasticcrawler.p71.run=" + trial.run_id,
        "--entrypoint",
        "ping",
        IMAGE,
        "-n",
        "-q",
        "-W",
        "2",
        "-c",
        "100",
        "-i",
        "0.025",
        "simweb",
    )
    try:
        raw = trial.docker(*command, timeout=16)
    except subprocess.CalledProcessError as exc:
        (trial.output / "icmp.txt").write_text(exc.output or "", encoding="utf-8")
        raise
    (trial.output / "icmp.txt").write_text(raw + "\n", encoding="utf-8")
    count = re.search(r"(\d+) packets transmitted, (\d+) received", raw)
    latency = re.search(r"min/avg/max/mdev = ([\d./]+) ms", raw)
    if not count or not latency:
        raise ValueError("no usable private ICMP observation: " + raw)
    sent, received = map(int, count.groups())
    if sent != 100:
        raise ValueError("incomplete ICMP measurement")
    return dict(
        output=raw,
        sent=sent,
        received=received,
        loss_fraction=(sent - received) / sent,
        mean_rtt_ms=float(latency[1].split("/")[1]),
    )


def admin(trial, cid, *args):
    return trial.docker("exec", cid, *args, timeout=10)


def redis_rule(trial, cid, action, address):
    # Only outbound TCP to this trial's inspected Redis endpoint is dropped.
    admin(
        trial,
        cid,
        "iptables",
        "-w",
        action,
        "OUTPUT",
        "-p",
        "tcp",
        "-d",
        address,
        "--dport",
        "6379",
        "-j",
        "DROP",
    )


CONNECT = """
import json, socket
def ping():
    with socket.create_connection(('redis',6379), timeout=0.7) as conn:
        conn.sendall(b'PING\\r\\n')
        return conn.recv(64).strip()==b'+PONG'
try:
    ok=ping()
    reason=None
except OSError as exc:
    ok=False
    reason=type(exc).__name__
with socket.create_connection(('simweb',80), timeout=1.5) as web:
    web.sendall(b'GET /healthz HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n')
    healthy=b' 200 ' in web.recv(512).split(b'\\r\\n')[0]
print(json.dumps(dict(redis_pong=ok, redis_error=reason, simweb_http_ok=healthy)))
"""


def connectivity(trial, cid):
    return json.loads(trial.docker("exec", cid, "python", "-c", CONNECT))
