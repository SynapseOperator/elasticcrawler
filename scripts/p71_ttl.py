"""Reconstruct P7 Fetcher TTL timing from the original nine evidence directories."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from statistics import mean, stdev

from p4_evidence import recovery_report, save
from p71_analysis import normalize_svg

ROOT = Path(__file__).resolve().parents[1]
P7 = ROOT / "artifacts/p7"
OUT = ROOT / "experiments/supplementary/results"


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def csv_write(path, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def reconstruct(folder, regime, rep):
    (f,) = read(folder / "faults.json")
    z = f["at_ms"]
    ownership = read(folder / "storage/export/distributed-state.json")
    config = read(folder / "storage/export/run.json")["config"]
    state = ownership["ownership"]
    events = state["events"]
    (rc,) = recovery_report([f], ownership["recovery_events"], events, [])
    saved = read(folder / "recovery.json")
    for key in (
        "claims",
        "completions",
        "recoveries",
        "drain_ms",
        "first_recovery_ms",
        "takeover_ms",
        "detection_ms",
    ):
        if rc[key] != saved[key]:
            raise ValueError(f"{folder.name} disagrees with original recovery field {key}")
    if not read(folder / "storage/export/reconciliation.json")["ok"]:
        raise ValueError("original reconciliation failed")
    (member,) = [m for m in state["members"].values() if m["session"] == f["session"]]
    if (
        member["status"] != "EXPIRED"
        or member["expires_ms"] - member["heartbeat_ms"] != config["member_ttl_ms"]
    ):
        raise ValueError("final heartbeat/deadline mismatch")
    label = f"{regime}-{rep}"
    row = dict(
        trial=label,
        regime=regime,
        rep=rep,
        heartbeat_interval_ms=config["heartbeat_ms"],
        renewal_interval_ms=config["renew_ms"],
        member_ttl_ms=config["member_ttl_ms"],
        lease_ttl_ms=config["lease_ttl_ms"],
        drain_cap_ms=config["drain_ms"],
        held=len(f["held"]),
        last_heartbeat_ms=member["heartbeat_ms"] - z,
        freeze_confirmed_ms=f["freeze_confirmed_ms"] - z,
        kill_confirmed_ms=f["kill_confirmed_ms"] - z,
        member_expires_ms=member["expires_ms"] - z,
        expire_observed_ms=rc["detection_ms"],
    )
    parts, raw = [], []
    for n, (held, claim, done) in enumerate(
        zip(f["held"], rc["claims"], rc["completions"], strict=True), 1
    ):
        p = held["partition"]
        lease = f["leases"][str(p)]
        (old,) = [
            e
            for e in events
            if e["kind"] == "acquired"
            and e["partition"] == p
            and e["session"] == f["session"]
            and e["token"] == lease["token"]
        ]
        (new,) = [
            e
            for e in events
            if e["kind"] == "acquired"
            and e["partition"] == p
            and e["session"] == claim["session"]
            and e["token"] == claim["token"]
        ]
        (plan,) = [
            e
            for e in events
            if e["kind"] == "plan"
            and e["partition"] == p
            and e["from_node"] == member["node"]
            and e["to_node"] == new["node"]
            and e["generation"] == new["generation"]
        ]
        (assign,) = [
            e for e in events if e["kind"] == "assignment" and e["generation"] == plan["generation"]
        ]
        if (
            lease.get("drain_until_ms") is not None
            or any(
                e["kind"] == "released" and e["partition"] == p and e["token"] == lease["token"]
                for e in events
            )
            or plan["at_ms"] != assign["at_ms"]
        ):
            raise ValueError("assumed frozen unlimited lease and fail-stop handoff do not apply")
        nominal = lease["expires_ms"]
        refreshed = nominal - config["lease_ttl_ms"]
        expiry = min(nominal, assign["at_ms"] + config["drain_ms"])
        if not (
            old["at_ms"] <= refreshed <= f["freeze_confirmed_ms"]
            and max(member["expires_ms"], expiry, assign["at_ms"])
            <= new["at_ms"]
            <= claim["at_ms"]
            <= done["at_ms"]
        ):
            raise ValueError(f"{label}-{p}: reconstructed deadline contradicts actual grant")
        parts.append(
            dict(
                trial=label,
                delivery=n,
                partition=p,
                old_token=lease["token"],
                new_token=new["token"],
                old_acquired_ms=old["at_ms"] - z,
                last_lease_refresh_ms=refreshed - z,
                refresh_kind="acquire" if refreshed == old["at_ms"] else "renew",
                assignment_ms=assign["at_ms"] - z,
                nominal_lease_end_ms=nominal - z,
                effective_lease_end_ms=expiry - z,
                drain_cap_shortened_ms=nominal - expiry,
                new_grant_ms=new["at_ms"] - z,
                claim_ms=claim["at_ms"] - z,
                recovered_publish_ack_ms=done["at_ms"] - z,
            )
        )
        raw.append(
            dict(
                held=held,
                old_lease=lease,
                claim=claim,
                published=done,
                assignment=assign,
                successor_grant=new,
            )
        )
    first = min(parts, key=lambda r: (r["new_grant_ms"], r["partition"]))
    row.update(
        first_granted_partition=first["partition"],
        last_lease_refresh_ms=first["last_lease_refresh_ms"],
        assignment_ms=first["assignment_ms"],
        nominal_lease_end_ms=first["nominal_lease_end_ms"],
        effective_lease_end_ms=first["effective_lease_end_ms"],
        first_grant_ms=first["new_grant_ms"],
        first_claim_ms=min(p["claim_ms"] for p in parts),
        first_publish_ack_ms=rc["first_recovery_ms"],
        all_publish_ack_ms=rc["drain_ms"],
        expiry_poll_delay_ms=rc["detection_ms"] - row["member_expires_ms"],
        grant_after_lease_end_ms=first["new_grant_ms"] - first["effective_lease_end_ms"],
        capped_partitions=len({p["partition"] for p in parts if p["drain_cap_shortened_ms"] > 0}),
    )
    return (
        row,
        parts,
        dict(
            folder=folder.relative_to(ROOT).as_posix(),
            origin_redis_ms=z,
            member=member,
            deliveries=raw,
        ),
    )


def plot(rows):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with plt.rc_context(
        {
            "font.size": 9,
            "svg.fonttype": "none",
            "svg.hashsalt": "ec-ttl",
            "axes.spines.right": False,
            "axes.spines.top": False,
            "axes.spines.left": False,
        }
    ):
        fig, ax = plt.subplots(figsize=(8.1, 4.5), layout="constrained")
        phases = [
            ("expire_observed_ms", "Membership detection", "#4477AA", "s"),
            ("first_grant_ms", "Successor grant", "#228833", "v"),
            ("all_publish_ack_ms", "Last recovered publication", "#AA3377", "D"),
        ]
        y = list(range(len(rows)))
        ax.axvline(0, color="#555555", lw=0.9)
        ax.hlines(
            y,
            [r["last_heartbeat_ms"] / 1000 for r in rows],
            [r["all_publish_ack_ms"] / 1000 for r in rows],
            color="#c4c4c4",
            lw=1.3,
            zorder=1,
        )
        ax.scatter(
            [r["last_heartbeat_ms"] / 1000 for r in rows],
            y,
            label="Last heartbeat",
            marker="|",
            color="#222222",
            s=90,
            zorder=3,
        )
        for k, label, color, marker in phases:
            ax.scatter(
                [r[k] / 1000 for r in rows],
                [v - 0.15 for v in y] if k == "first_grant_ms" else y,
                label=label,
                marker=marker,
                color=color,
                s=35,
                edgecolors="white",
                linewidths=0.6,
                zorder=4,
            )
        ax.scatter(
            [r["effective_lease_end_ms"] / 1000 for r in rows],
            [v + 0.16 for v in y],
            label="Lease deadline¹",
            color="#884400",
            marker="^",
            s=29,
            zorder=3,
        )
        ax.set_yticks(y, [r["trial"].capitalize() for r in rows])
        ax.invert_yaxis()
        ax.set_xlabel("Seconds from the Redis sample immediately before Docker pause")
        ax.grid(axis="x", alpha=0.18)
        ax.tick_params(axis="y", length=0)
        ax.legend(loc="upper left", bbox_to_anchor=(0, 1.24), ncol=3, frameon=False)
        fig.text(
            0.01,
            -0.045,
            "¹ Effective lease deadline of the first granted tracked partition. "
            "Each row is one independent Fetcher kill.",
            fontsize=8,
        )
        fig.savefig(OUT / "ttl-timeline.png", dpi=300, bbox_inches="tight")
        fig.savefig(OUT / "ttl-timeline.svg", bbox_inches="tight", metadata={"Date": None})
        normalize_svg(OUT / "ttl-timeline.svg")
        plt.close(fig)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--from-public", action="store_true", help="redraw from the published per-trial timestamps"
    )
    args = cli.parse_args()
    if args.from_public:
        with (OUT / "ttl-trials.csv").open(encoding="utf-8") as f:
            rows = [
                {k: v if k in {"trial", "regime"} else int(v) for k, v in row.items()}
                for row in csv.DictReader(f)
            ]
        if Counter((r["regime"], r["rep"]) for r in rows) != {
            (g, i): 1 for g in ("short", "default", "long") for i in (1, 2, 3)
        }:
            raise ValueError("incomplete historical TTL matrix")
        plot(rows)
        return
    OUT.mkdir(parents=True, exist_ok=True)
    (ROOT / "artifacts/p7-1").mkdir(parents=True, exist_ok=True)
    timeline = []
    deliveries = []
    evidence = {}
    with (P7 / "supplement/e4-ttl-trials.csv").open(encoding="utf-8") as f:
        index = list(csv.DictReader(f))
    for x in sorted(
        index,
        key=lambda r: (("short", "default", "long").index(r["condition"]), int(r["replicate"])),
    ):
        regime, rep = x["condition"], int(x["replicate"])
        base = P7 / "E4/fetcher" if regime == "default" else P7 / "supplement/e4-ttl" / regime
        folder = base / f"r{rep}" / x["run_id"]
        if x["status"] != "valid" or read(folder / "trial.json")["run_id"] != x["run_id"]:
            raise ValueError("missing or invalid P7 source trial")
        row, parts, raw = reconstruct(folder, regime, rep)
        timeline.append(row)
        deliveries.extend(parts)
        evidence[row["trial"]] = raw
    if Counter(r["regime"] for r in timeline) != {"short": 3, "default": 3, "long": 3}:
        raise ValueError("expected the original three independent kills per regime")
    csv_write(OUT / "ttl-trials.csv", timeline)
    csv_write(OUT / "ttl-deliveries.csv", deliveries)
    summary = []
    for regime in ("short", "default", "long"):
        group = [r for r in timeline if r["regime"] == regime]
        for key in timeline[0]:
            if key.endswith("_ms") and key not in (
                "heartbeat_interval_ms",
                "renewal_interval_ms",
                "member_ttl_ms",
                "lease_ttl_ms",
                "drain_cap_ms",
            ):
                values = [r[key] for r in group]
                summary.append(
                    dict(
                        regime=regime,
                        metric=key,
                        n=len(values),
                        mean=mean(values),
                        sample_sd=stdev(values),
                        minimum=min(values),
                        maximum=max(values),
                    )
                )
    csv_write(OUT / "ttl-summary.csv", summary)
    save(ROOT / "artifacts/p7-1/ttl-evidence.json", evidence)
    plot(timeline)


if __name__ == "__main__":
    main()
