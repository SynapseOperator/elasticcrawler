"""Audit the PostgreSQL factorial and draw its figure from compact public data."""

import argparse
import csv
import json
from collections import Counter
from statistics import fmean, stdev

from p71_analysis import OUT, PUBLIC, normalize_svg, read, validate, write_csv

CONDITIONS = ("baseline", "async_commit", "batch_commit", "combined")
COSTS = (
    "pages_per_second",
    "business_seconds",
    "pg_observation_seconds",
    "pg_mean_batch",
    "pg_persist_transactions",
    "pg_xact_commit",
    "pg_xact_rollback",
    "pg_commits_per_second",
    "pg_wal_bytes",
    "pg_wal_writes",
    "pg_wal_syncs",
    "pg_wal_write_ms",
    "pg_wal_sync_ms",
    "pg_pool_wait_ms_per_page",
    "pg_pool_queued",
    "pg_deadlocks",
    "pg_activity_samples",
    "stage_persist_tx_ms_per_page",
    "stage_mark_published_ms_per_page",
    "stage_lookup_ms_per_page",
    "stage_admit_ms_per_page",
    "stage_finish_ms_per_page",
    "pages_backlog_peak",
    "postgres_cpu_cores_sample_mean",
    "postgres_memory_bytes_sample_mean",
    "redis_cpu_cores_sample_mean",
    "redis_commands_per_second",
    "simweb_cpu_cores_sample_mean",
    "fetcher_cpu_cores_sample_mean",
    "parser_cpu_cores_sample_mean",
)
WRITES = {
    "INSERT INTO ec.edges(": "edge insertion",
    "INSERT INTO ec.outbox(": "outbox insertion",
    "INSERT INTO ec.pages(": "page insertion",
    "UPDATE ec.outbox SET published_at=": "publication mark",
}
PLOT_PANELS = (
    ("pages_per_second", "Crawl throughput", "Pages/s"),
    ("pg_wal_syncs_per_page", "WAL synchronization", "Sync calls / successful page"),
    ("stage_persist_tx_ms_per_page", "Persist transaction work", "Elapsed ms / successful page"),
    (
        "stage_mark_published_ms_per_page",
        "Outbox publication marking",
        "Elapsed ms / successful page",
    ),
)


def collect():
    costs = []
    sql = []
    batches = []
    waits = []
    identities = set()
    for condition in CONDITIONS:
        for rep in range(1, 4):
            valid = [
                p
                for p in (OUT / "runs" / "S3" / condition / f"r{rep}").glob("*/trial.json")
                if read(p)["status"] == "valid"
            ]
            if len(valid) != 1:
                raise ValueError(
                    f"{condition} replicate {rep}: expected exactly one valid nonpilot trial"
                )
            (journal,) = valid
            r = read(journal)
            f = journal.parent
            m = validate(f, r)
            if (r["condition"], r["replicate"], r["pairs"], r["profile"], r["pilot"]) != (
                condition,
                rep,
                8,
                "configs/p7-scale.toml",
                False,
            ):
                raise ValueError("trial settings changed")
            ident = {"condition": condition, "replicate": rep}
            t = read(f / "storage/export/distributed-state.json")
            d = read(f / "postgres-summary.json")
            a = read(f / "postgres-before.json")
            b = read(f / "postgres-after.json")
            identities.add(json.dumps(read(f / "images.json"), sort_keys=True))
            row = {**ident, **{k: m[k] for k in COSTS}}
            n = t["postgres"]["pages"]
            if n != 20000 or t["postgres"]["edges"] != 400235 or len(d["parser_sessions"]) != 8:
                raise ValueError("unexpected corpus or parser count")
            for sessions in d["parser_sessions"].values():
                expected = "off" if condition in {"async_commit", "combined"} else "on"
                if len({s["pid"] for s in sessions}) != 4 or any(
                    s["commit"] != expected for s in sessions
                ):
                    raise ValueError("Parser session commit treatment missing")
            if (
                a["settings"] != b["settings"]
                or a["settings"]["wal_sync_method"] != "fdatasync"
                or b["wal"]["wal_sync"] - a["wal"]["wal_sync"] != m["pg_wal_syncs"]
            ):
                raise ValueError("WAL measurement interrupted or mismatched")
            row["pg_wal_syncs_per_page"] = m["pg_wal_syncs"] / n
            row["pg_wal_ms_per_sync"] = (
                m["pg_wal_sync_ms"] / m["pg_wal_syncs"] if m["pg_wal_syncs"] else None
            )
            row["active_parser_samples"] = sum(d["active_parser_backend_samples"].values())
            row["parser_wal_sync_samples"] = d["active_parser_backend_samples"].get("WalSync", 0)
            for name, value in d["active_parser_backend_samples"].items():
                waits.append({**ident, "active_wait": name, "parser_backend_samples": value})
            for service in ("fetcher", "parser"):
                counts = t["postgres"][service + "_tasks"].values()
                if len(counts) != 8 or sum(counts) != n:
                    raise ValueError("incomplete SQL participation record")
                row[service + "_tasks_cv"] = stdev(counts) / fmean(counts)
            for table in ("pages", "outbox", "edges"):
                row[table + "_index_bytes"] = d["relation_bytes"][table]["index_bytes"]
                row[table + "_heap_bytes"] = d["relation_bytes"][table]["heap_bytes"]
            for key in ("read_time", "write_time", "extend_time", "fsync_time"):
                row["pg_relation_io_" + key + "_ms"] = sum(
                    i[key] for i in d["io"] if i["object"] == "relation" and i[key] is not None
                )
            h = {int(k): v for k, v in d["transaction_sizes"].items()}
            if (
                sum(k * v for k, v in h.items()) != n
                or sum(h.values()) != m["pg_persist_transactions"]
            ):
                raise ValueError("batch histogram inconsistent with database or persist stage")
            batches.extend(
                [
                    {**ident, "pages_in_transaction": k, "transactions": h.get(k, 0)}
                    for k in range(1, 9)
                ]
            )
            found = Counter()
            for statement in d["statement_deltas"]:
                label = next((v for k, v in WRITES.items() if statement["sql"].startswith(k)), None)
                if label:
                    found[label] += statement["calls"]
                    sql.append(
                        {
                            **ident,
                            "statement": label,
                            **{
                                k: statement[k]
                                for k in (
                                    "calls",
                                    "rows",
                                    "total_exec_time",
                                    "wal_bytes",
                                    "shared_blks_read",
                                    "shared_blks_hit",
                                    "shared_blks_written",
                                )
                            },
                        }
                    )
            if found != {k: n for k in WRITES.values()}:
                raise ValueError("statement-level writes disagree with successful pages")
            costs.append(row)
    if len(identities) != 1:
        raise ValueError("S3 image identity changed across the twelve runs")
    for file, rows in (
        ("costs", costs),
        ("statements", sql),
        ("batches", batches),
        ("waits", waits),
    ):
        write_csv(PUBLIC / f"pg-{file}.csv", rows)
    return costs


def effects(rows):
    actual = Counter((r["condition"], int(r["replicate"])) for r in rows)
    if actual != {(c, i): 1 for c in CONDITIONS for i in range(1, 4)}:
        raise ValueError("expected exactly three complete paired factorial blocks")
    contrasts = []
    for metric in ("pages_per_second", "business_seconds"):
        for rep in range(1, 4):
            cells = {r["condition"]: float(r[metric]) for r in rows if int(r["replicate"]) == rep}
            a, b, c, d = (cells[k] for k in CONDITIONS)
            differences = dict(
                off_at_single=b - a,
                off_at_batch=d - c,
                batch_at_on=c - a,
                batch_at_off=d - b,
                commit_main=((b - a) + (d - c)) / 2,
                batch_main=((c - a) + (d - b)) / 2,
                interaction=(d - c) - (b - a),
            )
            for name, value in differences.items():
                contrasts.append(dict(metric=metric, replicate=rep, contrast=name, value=value))
    return contrasts


def tables(rows, contrasts):
    """Render the trial-weighted descriptions used by the public report."""
    text = [
        "# PostgreSQL factorial measurements",
        "",
        "Each condition contains three independent 20,000-page, 400,235-edge trials. "
        "Entries are arithmetic means ± sample standard deviation. The unit of replication is a crawl. "
        "The matched contrasts below use the three randomized four-condition blocks.",
        "",
    ]
    panels = (
        (
            "Business window and database observations",
            (
                ("pages_per_second", "Pages/s", 1),
                ("business_seconds", "Crawl (s)", 2),
                ("pg_mean_batch", "Pages/persist", 2),
                ("pg_persist_transactions", "Persist commits", 0),
                ("pg_commits_per_second", "DB commits/s", 0),
                ("pg_wal_syncs", "WAL syncs", 0),
                ("pg_wal_sync_ms", "WAL sync time (ms)", 0),
                ("pg_wal_write_ms", "WAL write time (ms)", 0),
            ),
        ),
        (
            "Overlapping stage times per successful page",
            (
                ("stage_lookup_ms_per_page", "SQL lookup (ms)", 2),
                ("stage_persist_tx_ms_per_page", "Persist (ms)", 2),
                ("stage_admit_ms_per_page", "Redis admit (ms)", 2),
                ("stage_mark_published_ms_per_page", "Outbox mark (ms)", 2),
                ("stage_finish_ms_per_page", "Redis finish (ms)", 2),
                ("pg_pool_wait_ms_per_page", "Pool wait (ms)", 2),
            ),
        ),
        (
            "Other load and observed task distribution",
            (
                ("postgres_cpu_cores_sample_mean", "Postgres cores", 2),
                ("redis_cpu_cores_sample_mean", "Redis cores", 2),
                ("redis_commands_per_second", "Redis commands/s", 0),
                ("simweb_cpu_cores_sample_mean", "SimWeb cores", 2),
                ("pages_backlog_peak", "Peak backlog (sampled)", 0),
                ("fetcher_tasks_cv", "Fetcher task-count CV", 2),
            ),
        ),
    )
    for title, fields in panels:
        text.extend(
            [
                "## " + title,
                "",
                "| Condition | " + " | ".join(x[1] for x in fields) + " |",
                "| --- | " + " | ".join("---:" for _ in fields) + " |",
            ]
        )
        for c in CONDITIONS:
            group = [r for r in rows if r["condition"] == c]
            cells = []
            for k, _, precision in fields:
                v = [float(r[k]) for r in group]
                cells.append(f"{fmean(v):,.{precision}f} ± {stdev(v):,.{precision}f}")
            text.append(f"| {c} | " + " | ".join(cells) + " |")
        text.append("")
    text.extend(
        [
            "## Contrasts within each randomized block",
            "",
            "All values below use pages/s. Positive values mean the named treatment improved "
            "throughput in that comparison. Interaction subtracts the off–on difference at "
            "single-page granularity from the off–on difference with batching.",
            "",
            "| Contrast | Block 1 | Block 2 | Block 3 | Mean ± SD |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
    )
    for name in (
        "off_at_single",
        "off_at_batch",
        "batch_at_on",
        "batch_at_off",
        "commit_main",
        "batch_main",
        "interaction",
    ):
        v = [
            r["value"]
            for r in contrasts
            if r["metric"] == "pages_per_second" and r["contrast"] == name
        ]
        text.append(
            "| "
            + name
            + " | "
            + " | ".join(f"{x:+.2f}" for x in v)
            + f" | {fmean(v):+.2f} ± {stdev(v):.2f} |"
        )
    text += [
        "",
        "[Per-trial costs](pg-costs.csv) · [Statement deltas](pg-statements.csv) · "
        "[Realized transaction sizes](pg-batches.csv) · [Sampled active Parser waits](pg-waits.csv) · "
        "[Paired differences](pg-contrasts.csv) · [Measurement definitions](../postgresql.md)",
        "",
    ]
    (PUBLIC / "pg-tables.md").write_text("\n".join(text), encoding="utf-8")


def draw(rows):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with plt.rc_context(
        {
            "font.size": 9,
            "svg.fonttype": "none",
            "svg.hashsalt": "ec-s3",
            "axes.spines.right": False,
            "axes.spines.top": False,
        }
    ):
        fig, ax = plt.subplots(2, 2, figsize=(8, 5.7), layout="constrained")
        marks = ("o", "s", "^")
        for panel, (metric, title, unit) in zip(ax.flat, PLOT_PANELS, strict=True):
            for i, condition in enumerate(CONDITIONS):
                group = sorted(
                    (r for r in rows if r["condition"] == condition),
                    key=lambda r: int(r["replicate"]),
                )
                values = [float(r[metric]) for r in group]
                for j, v in enumerate(values):
                    panel.scatter(
                        i - 0.13 + 0.13 * j,
                        v,
                        marker=marks[j],
                        s=21,
                        facecolors="white",
                        edgecolors="#376898",
                        linewidths=1,
                        zorder=4,
                        label=f"Block {j + 1}" if i == 0 else None,
                    )
                panel.errorbar(
                    i,
                    fmean(values),
                    yerr=stdev(values),
                    fmt="_",
                    ms=11,
                    elinewidth=1.2,
                    capsize=3,
                    color="#833857",
                    label="Mean ± sample SD" if i == 0 else None,
                )
            panel.set_title(title, loc="left", weight="bold", fontsize=10)
            panel.set_ylabel(unit)
            panel.set_ylim(0, max(float(r[metric]) for r in rows) * 1.12)
            panel.grid(axis="y", alpha=0.18)
            panel.set_xticks(range(4), ["Single\non", "Single\noff", "Batch\non", "Batch\noff"])
            panel.set_xlim(-0.45, 3.45)
        handles, labels = ax.flat[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="outside upper center", ncol=4, frameon=False)
        for suffix in ("png", "svg"):
            fig.savefig(
                PUBLIC / f"pg-factorial.{suffix}",
                dpi=300,
                metadata={"Date": None} if suffix == "svg" else None,
                bbox_inches="tight",
            )
        normalize_svg(PUBLIC / "pg-factorial.svg")
        plt.close(fig)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--from-public",
        action="store_true",
        help="redraw and recompute contrasts from published trial costs",
    )
    args = cli.parse_args()
    if args.from_public:
        with (PUBLIC / "pg-costs.csv").open(encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    else:
        rows = collect()
    contrasts = effects(rows)
    write_csv(PUBLIC / "pg-contrasts.csv", contrasts)
    tables(rows, contrasts)
    draw(rows)


if __name__ == "__main__":
    main()
