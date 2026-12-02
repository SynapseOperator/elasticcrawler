"""Plot supplementary fault and network trials from their compact public observations."""

import csv
import statistics

from p7 import read
from p71_analysis import PUBLIC, normalize_svg, write_csv


def delivery_rows(folder):
    (f,) = read(folder / "faults.json")
    result = read(folder / "recovery.json")
    ownership = read(folder / "storage/export/distributed-state.json")["ownership"]["events"]
    claims = {(c["stream"], c["mid"], c["task_id"]): c for c in result["claims"]}
    completions = {(c["stream"], c["mid"], c["task_id"]): c for c in result["completions"]}
    rows = []
    for item in f["held"]:
        key = item["stream"], item["mid"], item["task_id"]
        claim, done = claims[key], completions[key]
        if not (
            claim["from_session"] == f["session"] != claim["session"] == done["session"]
            and done["at_ms"] >= claim["at_ms"]
        ):
            raise ValueError(f"incorrect recovery lineage in {folder}")
        grant_at = claim["at_ms"]
        lease_end = token = None
        if f["role"] == "fetcher":
            lease = f["leases"][str(item["partition"])]
            token = lease["token"]
            lease_end = lease["expires_ms"]
            if not token == claim["old_token"] < claim["token"] == done["token"]:
                raise ValueError(f"stale grant recovered a delivery in {folder}")
            grant_at = next(
                e["at_ms"]
                for e in ownership
                if e["kind"] == "acquired"
                and e["session"] == claim["session"]
                and e["partition"] == item["partition"]
                and e["token"] == claim["token"]
            )
        start = f["at_ms"]
        rows.append(
            dict(
                run_id=f["run_id"],
                role=f["role"],
                stream=key[0],
                entry_id=key[1],
                task_id=key[2],
                original_session=f["session"],
                successor=claim["session"],
                partition=item["partition"],
                original_token=token,
                successor_token=claim.get("token"),
                delivery_epoch=claim.get("epoch"),
                injection_lower_redis_ms=start,
                injection_upper_ms=f["freeze_confirmed_ms"] - start,
                kill_confirmed_ms=(
                    f["kill_confirmed_ms"] - start if "kill_confirmed_ms" in f else None
                ),
                gate_task=int(key[2] == f["gate"]["task_id"] and key[1] == f["gate"]["mid"]),
                last_heartbeat_ms=f["member"]["heartbeat_ms"] - start,
                member_deadline_ms=f["member"]["expires_ms"] - start,
                detection_ms=result["detection_ms"],
                frozen_lease_deadline_ms=lease_end - start if lease_end is not None else None,
                grant_ms=grant_at - start,
                claim_ms=claim["at_ms"] - start,
                recovered_ms=done["at_ms"] - start,
                restored_ms=(
                    f["restored_confirmed_ms"] - start if "restored_confirmed_ms" in f else None
                ),
            )
        )
    if (
        len(rows) != result["recoveries"]
        or len(claims) != len(rows)
        or len(completions) != len(rows)
    ):
        raise ValueError(f"original deliveries omitted or counted twice in {folder}")
    return rows


def plot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "font.size": 9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "svg.fonttype": "none",
            "svg.hashsalt": "elasticcrawler-p71",
        }
    )
    with (PUBLIC / "trials.csv").open(encoding="utf-8", newline="") as stream:
        valid = [r for r in csv.DictReader(stream) if r["status"] == "valid"]
    chartdir = PUBLIC / "figures"
    chartdir.mkdir(exist_ok=True)
    colors = ["#0072B2", "#D55E00", "#009E73", "#7A5195"]

    def export(fig, name):
        fig.tight_layout()
        fig.savefig(chartdir / f"{name}.png", dpi=300, bbox_inches="tight")
        fig.savefig(chartdir / f"{name}.svg", metadata={"Date": None}, bbox_inches="tight")
        normalize_svg(chartdir / f"{name}.svg")
        plt.close(fig)

    def comparison(data, conditions, fields, labels, units, name):
        fig, axes = plt.subplots(1, len(fields), figsize=(3.0 * len(fields), 3.1), squeeze=False)
        for ax, field, unit in zip(axes[0], fields, units, strict=True):
            for i, c in enumerate(conditions):
                values = [float(r[field]) for r in data if r["condition"] == c and r.get(field)]
                if not values:
                    continue
                xs = [i + 0.035 * (j - (len(values) - 1) / 2) for j in range(len(values))]
                ax.scatter(xs, values, s=21, facecolors="none", edgecolors=colors[i], alpha=0.8)
                ax.errorbar(
                    i,
                    statistics.fmean(values),
                    yerr=statistics.stdev(values) if len(values) > 1 else None,
                    fmt="D",
                    color=colors[i],
                    markersize=4,
                    capsize=4,
                )
            ax.set_xticks(range(len(conditions)), labels, rotation=18, ha="right")
            ax.set_ylim(bottom=0)
            ax.set_ylabel(unit)
            ax.grid(axis="y", alpha=0.2)
        export(fig, name)

    kills = [r for r in valid if r["study"] == "S4Kill"]
    if kills:
        comparison(
            kills,
            ["fetcher-kill", "parser-kill"],
            ["detection_ms", "drain_ms", "original_pel"],
            ["Fetcher", "Parser"],
            ["Observed expiry (ms)", "Last recovery (ms)", "Original PEL entries"],
            "kill-recovery",
        )
    net = [r for r in valid if r["study"] == "Net"]
    if net:
        comparison(
            net,
            ["net-baseline", "net-delay", "net-loss"],
            ["probe_mean_rtt_ms", "pages_per_second", "pages_backlog_peak"],
            ["Baseline", "+50 ms", "+50 ms / loss"],
            ["Probe RTT (ms)", "Throughput (pages/s)", "Sampled peak Pages backlog (entries)"],
            "network-impairment",
        )
    evidence = PUBLIC / "fault-deliveries.csv"
    if evidence.exists():
        with evidence.open(encoding="utf-8", newline="") as fh:
            origins = {r["run_id"]: r for r in csv.DictReader(fh) if r["gate_task"] == "1"}
        fields = [
            "injection_upper_ms",
            "member_deadline_ms",
            "detection_ms",
            "grant_ms",
            "claim_ms",
            "recovered_ms",
            "restored_ms",
        ]
        names = [
            "Pause confirmed",
            "Member deadline",
            "Expiry observed",
            "Successor grant",
            "Original claim",
            "Original completed",
            "Resume confirmed",
        ]
        pauses = [(r, origins[r["run_id"]]) for r in valid if r["study"] == "S4Pause"]
        if pauses:
            fig, ax = plt.subplots(figsize=(7.2, 3.6))
            for i, (r, o) in enumerate(pauses):
                ax.plot(
                    [float(o[k]) / 1000 for k in fields],
                    [j + i * 0.1 for j in range(len(fields))],
                    marker=["o", "s", "^"][i % 3],
                    ls="none",
                    color=colors[i % 4],
                    label=f"Trial {r['replicate']}",
                )
            ax.set_yticks(range(len(fields)), names)
            ax.invert_yaxis()
            ax.set_xlabel("Seconds from pre-injection Redis observation")
            ax.grid(axis="x", alpha=0.25)
            ax.legend(loc="upper right")
            export(fig, "paused-fetcher-timeline")


def publish_deliveries(folders):
    rows = [row for folder in folders for row in delivery_rows(folder)]
    if rows:
        write_csv(PUBLIC / "fault-deliveries.csv", rows)
