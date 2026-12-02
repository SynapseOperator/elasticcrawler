"""Validate P7.1 fault and network observations, then render public per-trial tables."""

import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from statistics import fmean, stdev

from p71_analysis import OUT, PUBLIC, read, validate, write_csv

EXPECTED = {
    "fetcher-pause": 3,
    "fetcher-kill": 6,
    "parser-kill": 6,
    "redis-partition": 3,
    "net-baseline": 3,
    "net-delay": 3,
    "net-loss": 3,
}


def csv_rows(name):
    with (PUBLIC / name).open(encoding="utf-8", newline="") as src:
        return list(csv.DictReader(src))


def check_close(actual, expected):
    if not math.isclose(float(actual), float(expected), rel_tol=1e-10, abs_tol=1e-8):
        raise ValueError(f"observation mismatch: {actual} vs {expected}")


def recovery(folder, row, entries):
    (f,) = read(folder / "faults.json")
    rec = read(folder / "recovery.json")
    state = read(folder / "storage/export/distributed-state.json")
    role = f["role"]
    original = {(e["stream"], e["mid"], e["task_id"]): e for e in f["held"]}
    published = {(e["stream"], e["entry_id"], e["task_id"]): e for e in entries}
    if original.keys() != published.keys() or len(original) != len(f["held"]):
        raise ValueError("missing or duplicate original delivery")
    observed_events = {e["event_id"]: e for e in state["ownership"]["events"]}
    auth, claim, done = [], [], []
    for k, src in original.items():
        e = published[k]
        if e["original_session"] != f["session"] or e["successor"] == f["session"]:
            raise ValueError("missing transfer between distinct sessions")
        if role == "fetcher":
            lease = f["leases"][str(src["partition"])]
            if (
                lease["session"] != e["original_session"]
                or src["binding"] != f"{lease['token']}:{f['session']}"
                or int(e["original_token"]) != lease["token"]
                or int(e["successor_token"]) <= lease["token"]
            ):
                raise ValueError("source token or successor grant did not match the original")
        elif (
            int(e["delivery_epoch"]) != src["deliveries"] + 1
            or src["binding"] != f"{f['session']}|{src['deliveries']}"
        ):
            raise ValueError("original Parser binding or new delivery epoch mismatched")
        grant, received, finished = (
            int(e[key]) for key in ("grant_ms", "claim_ms", "recovered_ms")
        )
        if not grant <= received <= finished:
            raise ValueError("recovery timestamps out of order")
        auth.append(grant)
        claim.append(received)
        done.append(finished)
    for metric, value in (
        ("recoveries", len(done)),
        ("original_pel", len(original)),
        ("takeover_ms", min(auth)),
        ("first_claim_ms", min(claim)),
        ("first_recovery_ms", min(done)),
        ("drain_ms", max(done)),
    ):
        check_close(row[metric], value)
    output = dict(
        original_node=f["node"],
        progress_pages=f["succeeded_before"],
        confirmed_ms=f["freeze_confirmed_ms"] - f["at_ms"],
        kill_confirmed_ms=(
            f["kill_confirmed_ms"] - f["at_ms"] if "kill_confirmed_ms" in f else None
        ),
        restored_ms=(
            f["restored_confirmed_ms"] - f["at_ms"] if "restored_confirmed_ms" in f else None
        ),
        successor_nodes=",".join(sorted({c["node"] for c in rec["claims"]})),
        last_worker_status=rec["last_worker_sample"].get("status"),
    )
    if (
        f["run_id"] != row["run_id"]
        or not 0.2 <= f["succeeded_before"] / int(row["target_pages"]) <= 0.4
    ):
        raise ValueError("injection outside its run or progress window")
    natural = rec["natural_denials"]
    if len({e["event_id"] for e in natural}) != len(natural) or any(
        observed_events[e["event_id"]] != e or e["session"] != f["session"] for e in natural
    ):
        raise ValueError("ambiguous natural server refusal")
    check_close(len(natural), row["natural_denials"])
    if row["condition"] in {"fetcher-pause", "redis-partition"}:
        before = read(folder / "fencing-probe.json")
        with (folder / "storage/export/pages.jsonl").open(encoding="utf-8") as source:
            page = next(p for p in map(json.loads, source) if p["task_id"] == f["gate"]["task_id"])
        probe_ids = set()
        for phase in ("before_restore", "after_restore"):
            p = before[phase]
            ref = (p["stream"], p["mid"], p["task_id"])
            if not (
                ref in original
                and p["task_id"] == f["gate"]["task_id"]
                and p["mid"] == f["gate"]["mid"]
                and p["session"] == f["session"]
                and p["original_token"] == int(published[ref]["original_token"])
                and p["body_bytes"] == page["body_bytes"] > 0
                and p["body_sha256"] == page["body_sha256"]
                and page["fetcher"] == published[ref]["successor"]
                and [e["operation"] for e in p["denied"]] == ["read", "renew", "publish"]
                and all(observed_events[e["event_id"]] == e for e in p["denied"])
                and "STALE_LEASE" in p["refused"]
            ):
                raise ValueError(
                    "stale probe no longer binds to the captured response and refusals"
                )
            probe_ids.update(e["event_id"] for e in p["denied"])
        if probe_ids & {e["event_id"] for e in natural} or len(probe_ids) != 6:
            raise ValueError("natural and controlled refusal sets overlap or are incomplete")
        output.update(
            natural_operations=",".join(
                f"{k}={v}" for k, v in sorted(Counter(e["operation"] for e in natural).items())
            )
            or "none",
            probe_before="read,renew,publish",
            probe_after="read,renew,publish",
            gate_bytes=p["body_bytes"],
            gate_token=p["original_token"],
            gate_successor_token=published[ref]["successor_token"],
        )
    if row["condition"] == "redis-partition":
        net = read(folder / "network.json")
        pid = net["process_before_restore"]
        clients = read(folder / "partition-client-settings.json")
        if not (
            net["target_before"]["redis_pong"]
            and not net["target_during"]["redis_pong"]
            and net["target_during"]["simweb_http_ok"]
            and net["peer_during"]["redis_pong"]
            and net["coordinator_during"]["redis_pong"]
            and net["restored_pong"]
            and pid["Running"]
            and not pid["Paused"]
            and pid["Pid"] == f["original_pid"]
            and len(clients) == 4
            and all(
                (s["connect_s"], s["read_s"], s["connected_socket_s"]) == (45, 45, 45)
                for s in clients.values()
            )
        ):
            raise ValueError("partition scope, live process or transport setting mismatch")
        output.update(
            target_error=net["target_during"]["redis_error"],
            same_live_pid=pid["Pid"],
            target_simweb_healthy=net["target_during"]["simweb_http_ok"],
            peer_redis_healthy=net["peer_during"]["redis_pong"],
            coordinator_redis_healthy=net["coordinator_during"]["redis_pong"],
            restored_redis_healthy=net["restored_pong"],
        )
    return output


def network(folder, row):
    net = read(folder / "network.json")
    ping = net["ping"]
    if net["direction"] != "SimWeb eth0 egress" or ping["sent"] != 100:
        raise ValueError("unexpected network direction or probe count")
    check_close(row["probe_loss_fraction"], (ping["sent"] - ping["received"]) / ping["sent"])
    check_close(row["probe_mean_rtt_ms"], ping["mean_rtt_ms"])
    out = dict(ping_sent=ping["sent"], ping_received=ping["received"])

    def rules(phase):
        return [r for r in net[phase] if r["kind"] == "netem"]

    if row["condition"] == "net-baseline":
        if rules("business_start") or rules("end"):
            raise ValueError("baseline unexpectedly had a netem treatment")
    else:
        (start,) = rules("business_start")
        (end,) = rules("end")
        for k, col in (("drops", "qdisc_drops"), ("packets", "qdisc_sent")):
            check_close(row[col], end[k] - start[k])
        check_close(
            row["qdisc_drop_fraction"],
            float(row["qdisc_drops"]) / (float(row["qdisc_sent"]) + float(row["qdisc_drops"])),
        )
    return out


def collect(rows, failed):
    deliveries = defaultdict(list)
    for e in csv_rows("fault-deliveries.csv"):
        deliveries[e["run_id"]].append(e)
    details = []
    for r in rows:
        f = OUT / "runs" / r["study"] / r["condition"] / f"r{r['replicate']}" / r["run_id"]
        valid = validate(f, read(f / "trial.json"))
        for k in (
            "pages_per_second",
            "duplicate_page_requests",
            "frontier_pending",
            "pages_pending",
            "outbox_pending",
        ):
            check_close(r[k], valid[k])
        http = read(f / "http.json")
        if r["run_id"] != http["run_id"]:
            raise ValueError("physical HTTP metrics belong to another run")
        for k in ("retry_requests", "duplicate_page_requests", "page_requests"):
            check_close(r[k], http[k])
        extra = network(f, r) if r["study"] == "Net" else recovery(f, r, deliveries[r["run_id"]])
        details.append(dict(run_id=r["run_id"], **extra))
    for r in failed:
        f = OUT / "runs" / r["study"] / r["condition"] / f"r{r['replicate']}" / r["run_id"]
        log = (f / "runner.log").read_text(encoding="utf-8", errors="replace")
        diagnosis = "Unaccepted attempt; inspect retained journal and experiment log"
        if "study.ready(self)" in log and "ValueError: incomplete ICMP measurement" in log:
            diagnosis = "Pre-activation ICMP transmission count differed from 100; original count unavailable"
        details.append(dict(run_id=r["run_id"], failure_observation=diagnosis))
    write_csv(PUBLIC / "fault-observations.csv", details)


def table(columns, rows):
    return "\n".join(
        "| " + " | ".join("NA" if cell is None or cell == "" else str(cell) for cell in line) + " |"
        for line in (columns, ["---"] * len(columns), *rows)
    )


def seconds(row, key):
    return f"{float(row[key]) / 1000:.3f}" if row.get(key) else "NA"


def render(rows, failed):
    details = {r["run_id"]: r for r in csv_rows("fault-observations.csv")}
    if details.keys() != {r["run_id"] for r in rows + failed}:
        raise ValueError("run identities in the public tables do not match")
    data = [{**r, **details[r["run_id"]]} for r in rows]
    fault = [r for r in data if r["study"] != "Net"]
    net = [r for r in data if r["study"] == "Net"]
    text = [
        "# Worker faults and network treatments by trial",
        "",
        "Rows represent independent P7.1 crawls. Times in the recovery table are seconds from the last pre-injection Redis TIME observation. The confirmation interval includes the apparatus delay. A Parser obtains authority when it claims the delivery. A Fetcher receives a new lease first. The final latency ends at the last original delivery’s authorized completion. All accepted runs independently matched every body length, SHA-256 and directed edge, with zero outstanding work, PEL, delivery bindings and unpublished Outbox at closure.",
        "",
        f"Validated {len(rows)} independent runs from {len(rows) + len(failed)} finished attempts. The table below retains unsuccessful attempts outside the performance means.",
        "",
        table(
            ["Failed condition", "Replicate", "Run ID", "Observation"],
            [
                [
                    r["condition"],
                    r["replicate"],
                    r["run_id"],
                    details[r["run_id"]]["failure_observation"],
                ]
                for r in failed
            ],
        )
        if failed
        else "There were no failed formal attempts in these conditions.",
        "",
        "## Original deliveries and successors",
        "",
        table(
            [
                "Condition / trial",
                "Pages before fault",
                "Original node",
                "Successor node(s)",
                "Original PEL",
                "Recovered",
                "Duplicate HTTP",
            ],
            [
                [
                    f"{r['condition']} / {r['replicate']}",
                    r["progress_pages"],
                    r["original_node"],
                    r["successor_nodes"],
                    r["original_pel"],
                    r["recoveries"],
                    r["duplicate_page_requests"],
                ]
                for r in fault
            ],
        ),
        "",
        "## Recovery timing on the Redis clock",
        "",
        table(
            [
                "Condition / trial",
                "Confirmed by (s)",
                "Kill confirmed (s)",
                "Expiry observed (s)",
                "First grant (s)",
                "First claim (s)",
                "First finish (s)",
                "Last finish (s)",
                "Restored (s)",
            ],
            [
                [
                    f"{r['condition']} / {r['replicate']}",
                    *[
                        seconds(r, k)
                        for k in (
                            "confirmed_ms",
                            "kill_confirmed_ms",
                            "detection_ms",
                            "takeover_ms",
                            "first_claim_ms",
                            "first_recovery_ms",
                            "drain_ms",
                            "restored_ms",
                        )
                    ],
                ]
                for r in fault
            ],
        ),
        "",
        "A nonempty original batch smaller than the preregistered target of four remains in the denominator. Each original is linked by run, stream, entry, task, old and new session, and original and successor grant or delivery epoch. For a Fetcher, completion is authorized publication plus Frontier ACK. Terminal SQL results are checked separately. [Delivery-level evidence](fault-deliveries.csv)",
        "",
        "## Suspended or isolated Fetcher",
        "",
        table(
            [
                "Condition / trial",
                "Fetched body (bytes)",
                "Delivery → successor token",
                "Natural server refusals",
                "Controlled before restoration",
                "Controlled after restoration",
                "Old Worker’s last sampled status",
            ],
            [
                [
                    f"{r['condition']} / {r['replicate']}",
                    r["gate_bytes"],
                    f"{r['gate_token']} → {r['gate_successor_token']}",
                    r["natural_operations"],
                    r["probe_before"],
                    r["probe_after"],
                    r["last_worker_status"],
                ]
                for r in fault
                if r.get("gate_bytes")
            ],
        ),
        "",
        "The retained HTTP response was captured at the Fetcher’s post-fetch synchronization point. The two probes used its original identity. All three operations returned a refusal through the normal authority entry points. The refused publication includes ACK. Natural counts exclude the Redis event IDs of these probes. A stopped Worker sample describes its local final state. A natural release or validate refusal does not establish a natural attempt to publish the fetched response.",
        "",
        "## Isolated Fetcher reachability",
        "",
        table(
            [
                "Trial",
                "Same live PID before restore",
                "Target Redis PING during cut",
                "Target SimWeb HTTP",
                "Peer Redis PONG",
                "Coordinator Redis PONG",
                "Restored target namespace PONG",
            ],
            [
                [
                    r["replicate"],
                    r["same_live_pid"],
                    r["target_error"],
                    r["target_simweb_healthy"],
                    r["peer_redis_healthy"],
                    r["coordinator_redis_healthy"],
                    r["restored_redis_healthy"],
                ]
                for r in fault
                if r["study"] == "Partition"
            ],
        ),
        "",
        "The amended partition condition gave all four experimental Fetchers 45 s connection and socket timeouts. A 5 s default-timeout pilot exited before restoration. It is excluded from these live-process trials. [Recorded apparatus amendment](../partition-amendment.md)",
        "",
        "## SimWeb response-path impairment",
        "",
        table(
            [
                "Condition / trial",
                "ICMP received / sent",
                "RTT (ms)",
                "qdisc sent / dropped",
                "Effective drop %",
                "Pages/s",
                "Peak backlog",
                "Client HTTP errors / retries",
                "Server retry / duplicate requests",
                "Uncertain Fetcher Redis replies",
                "Uninjected expirations / claims",
            ],
            [
                [
                    f"{r['condition']} / {r['replicate']}",
                    f"{r['ping_received']}/{r['ping_sent']}",
                    f"{float(r['probe_mean_rtt_ms']):.3f}",
                    (f"{r['qdisc_sent']}/{r['qdisc_drops']}" if r.get("qdisc_sent") else None),
                    (
                        f"{float(r['qdisc_drop_fraction']) * 100:.3f}"
                        if r.get("qdisc_drop_fraction")
                        else None
                    ),
                    f"{float(r['pages_per_second']):.2f}",
                    r["pages_backlog_peak"],
                    f"{r['fetcher_failed_requests'] or 'NA'} / {r['fetcher_retries'] or 'NA'}",
                    f"{r['retry_requests']} / {r['duplicate_page_requests']}",
                    r["fetcher_uncertain_replies"],
                    f"{r['uninjected_session_expirations']} / {r['auto_claims']}",
                ]
                for r in net
            ],
        ),
        "",
        "ICMP precedes activation. Kernel sent and dropped packet deltas cover the subsequent workload in the SimWeb egress namespace. Drop fraction uses dropped / (sent + dropped). The baseline has no netem rule. The three loss trials reuse netem seed 731, so they measure separate crawls under one loss generator seed. Client errors combine request exceptions. A missing client counter stays NA. Receiver retries and duplicate arrivals are counted independently at SimWeb. Uncertain Fetcher replies cover the instrumented Redis delivery operations. Complete Redis packet-level error counts were unavailable.",
        "",
        "## By-condition comparisons",
        "",
    ]
    comparisons = []
    for cond in EXPECTED:
        group = [r for r in data if r["condition"] == cond]
        if not group:
            continue
        cells = []
        for k, div in (
            ("business_seconds", 1),
            ("pages_per_second", 1),
            ("detection_ms", 1000),
            ("drain_ms", 1000),
            ("probe_mean_rtt_ms", 1),
            ("duplicate_page_requests", 1),
        ):
            vals = [float(r[k]) / div for r in group if r.get(k)]
            cells.append(
                f"{fmean(vals):.3f} ± {stdev(vals):.3f}"
                if len(vals) > 1
                else (f"{vals[0]:.3f}" if vals else "NA")
            )
        comparisons.append([cond, len(group), *cells])
    text.extend(
        [
            table(
                [
                    "Condition",
                    "Independent runs",
                    "Crawl (s)",
                    "Pages/s",
                    "Detection (s)",
                    "Last finish (s)",
                    "Probe RTT (ms)",
                    "Duplicate HTTP per run",
                ],
                comparisons,
            ),
            "",
            "Summaries are means ± sample SD across independent runs. The prior P7 E4 samples and all apparatus pilots are outside these estimates. [Trial metrics and run IDs](trials.csv) · [Additional audited observations](fault-observations.csv) · [Study controls](../protocol.md) · [Fault instrument](../faults.md)",
            "",
        ]
    )
    (PUBLIC / "fault-tables.md").write_text("\n".join(text), encoding="utf-8")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--from-public", action="store_true", help="render Markdown from published CSVs only"
    )
    cli.add_argument(
        "--partial", action="store_true", help="include the completed subset during acquisition"
    )
    args = cli.parse_args()
    attempts = [r for r in csv_rows("trials.csv") if r["condition"] in EXPECTED]
    rows = [r for r in attempts if r["status"] == "valid"]
    failed = [r for r in attempts if r["status"] == "failed"]
    identities = {(r["condition"], int(r["replicate"])) for r in rows}
    expected = {(c, i) for c, count in EXPECTED.items() for i in range(1, count + 1)}
    if (
        not rows
        or len(identities) != len(rows)
        or not identities <= expected
        or (not args.partial and identities != expected)
    ):
        raise ValueError("run summarize first; expected distinct frozen fault/network replicates")
    if not args.from_public:
        collect(rows, failed)
    render(rows, failed)


if __name__ == "__main__":
    main()
