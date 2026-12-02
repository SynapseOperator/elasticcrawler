"""Generate P7 paper figures and their plotted coordinates from validated trial records."""

import csv
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt

COLORS = ("#00628c", "#b34d00", "#077558", "#794f91", "#575757", "#9e384c")
MARKERS = ("o", "s", "^", "D", "v", "P")
STYLE = {
    "font.family": "DejaVu Sans",
    "font.size": 9,
    "axes.titlesize": 10,
    "axes.titleweight": "bold",
    "axes.labelsize": 9,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.edgecolor": "#647277",
    "axes.labelcolor": "#17292f",
    "axes.titlecolor": "#17292f",
    "xtick.color": "#33464e",
    "ytick.color": "#33464e",
    "axes.axisbelow": True,
    "grid.color": "#d9e0e2",
    "grid.linewidth": 0.6,
    "legend.frameon": False,
    "svg.fonttype": "none",
    "savefig.facecolor": "white",
    "svg.hashsalt": "elasticcrawler-p7",
}


def timeline(root, row):
    """Only the counters and relative Redis times required by the public study."""
    folder = (root / row["source"]).parent
    e4 = row["experiment_id"] == "E4"
    origin = (
        json.loads((folder / "faults.json").read_bytes())[0]["at_ms"]
        if e4
        else row["values"]["start_ms"]
    )
    points = []
    with (folder / "samples.jsonl").open(encoding="utf8") as stream:
        for line in stream:
            s = json.loads(line)
            counter = {"at_ms": s["at_ms"] - origin, "succeeded": s["succeeded"]}
            if e4:
                counter.update(pages_backlog=s["pages_backlog"], pages_pel=s["pages_pel"])
            else:
                counter.update(
                    lag=s["lag"],
                    pel=s["pel"],
                    backlog=s["backlog"],
                    desired=s["deployments"]["parser"]["desired"],
                    pods=sum(
                        p["role"] == "parser" and p["phase"] not in ("Succeeded", "Failed")
                        for p in s["pods"].values()
                    ),
                    sessions=len(
                        {node for k, node in s["members"].items() if k.startswith("parser-")}
                    ),
                )
            points.append(counter)
    return points


class Figures:
    def __init__(self, records, root, out, timelines=None):
        self.root, self.out = root, out
        self.timelines = timelines
        self.records = defaultdict(list)
        for row in records:
            if row["status"] == "valid":
                self.records[row["experiment_id"]].append(row)
        self.coords = []
        self.captions = []
        self.annotations = []
        self.out.mkdir(parents=True, exist_ok=True)

    def new(self, n, title, cols=2):
        cols = min(n, cols)
        fig, axes = plt.subplots(
            math.ceil(n / cols),
            cols,
            figsize=(5.0 * cols, 2.9 * math.ceil(n / cols) + 0.4),
            layout="constrained",
            squeeze=False,
        )
        for ax in axes.flat:
            ax.grid(axis="y")
        for ax in list(axes.flat)[n:]:
            ax.remove()
        fig.suptitle(title, fontsize=13, fontweight="bold")
        return fig, list(axes.flat)[:n]

    def save(self, id, fig, title, caption):
        if not self.annotations:
            plt.close(fig)
            return
        fig.savefig(self.out / (id + ".png"), dpi=300)
        vector = self.out / (id + ".svg")
        fig.savefig(vector, metadata={"Date": None})
        # Matplotlib emits spaces at line breaks inside SVG paths. The newline
        # already separates coordinates, so keep the versioned text diff clean.
        lines = vector.read_text(encoding="utf8").splitlines()
        vector.write_text(
            "\n".join(line.rstrip() for line in lines) + "\n", encoding="utf8", newline="\n"
        )
        plt.close(fig)
        indices = {r["run_id"] for r in self.coords if r["figure"] == id}
        self.captions.append(
            f"### {title}\n\n![{title}]({id}.png)\n\n{caption} "
            f"Source sample: {len(indices)} independent runs or predefined member cohorts. "
            + " ".join(self.annotations[:2])
            + f" [Vector figure]({id}.svg) · [Plotted coordinates](figure-data.csv)"
        )
        self.annotations = []

    def panel(self, ax, id, title, ylabel, xlabels, study, series, unit_scale=1):
        """A series is (label, ordered conditions, metric). Dots are raw, bands are sample SD."""
        ax.set_title(title, loc="left")
        ax.set_ylabel(ylabel)
        ax.set_xticks(range(len(xlabels)), xlabels)
        ax.set_xlabel(
            {
                "E2A": "Global request concurrency",
                "E2B": "Parser workers",
                "E3": "Fetcher–Parser pairs",
                "E4": "Terminated worker",
                "E5": "Modulo baseline / virtual nodes per ring member",
                "E5R": "Live membership change",
                "E7A": "SET baseline / target false-positive rate",
                "E7B": "SET baseline / target false-positive rate",
            }.get(study, "")
        )
        ax.set_xlim(-0.5, len(xlabels) - 0.5)
        ax.set_ylim(bottom=0)
        upper = []
        for i, (label, conds, fields) in enumerate(series):
            xs = []
            ys = []
            errors = []
            color = COLORS[i % len(COLORS)]
            marker = MARKERS[i % len(MARKERS)]
            for j, condition in enumerate(conds):
                metric = fields if isinstance(fields, str) else fields[j]
                rows = sorted(
                    (
                        r
                        for r in self.records[study]
                        if r["condition_id"] == condition and r["values"].get(metric) is not None
                    ),
                    key=lambda r: r["replicate"],
                )
                points = [r["values"][metric] * unit_scale for r in rows]
                if not points:
                    continue
                upper.append(max(points))
                if len(points) > 1:
                    upper.append(statistics.mean(points) + statistics.stdev(points))
                center = j + (i - (len(series) - 1) / 2) * min(0.18, 0.40 / len(series))
                for r, x in zip(rows, points, strict=True):
                    d = (r["replicate"] - 2) * 0.028
                    ax.scatter(
                        center + d,
                        x,
                        s=13,
                        marker=marker,
                        facecolor="white",
                        edgecolor=color,
                        linewidth=0.85,
                        zorder=4,
                    )
                    self.coords.append(
                        dict(
                            figure=id,
                            panel=title,
                            series=label,
                            category=xlabels[j],
                            metric=metric,
                            run_id=r["run_id"],
                            replicate=r["replicate"],
                            x=j,
                            y=x,
                            units=ylabel,
                            transform=unit_scale,
                        )
                    )
                xs.append(center)
                ys.append(statistics.mean(points))
                errors.append(statistics.stdev(points) if len(points) > 1 else float("nan"))
            if xs:
                ax.errorbar(
                    xs,
                    ys,
                    yerr=errors,
                    label=label,
                    color=color,
                    fmt=marker,
                    linestyle="-" if len(xs) >= 2 and study in ("E2A", "E2B", "E3") else "none",
                    markersize=4,
                    capsize=3,
                    elinewidth=1.0,
                    linewidth=1.15,
                    zorder=3,
                )
                if len(xs) > 1 and len(self.annotations) < 2:
                    self.annotations.append(
                        f"{title}, {label}: observed condition means span {min(ys):.3g}–{max(ys):.3g} {ylabel}."
                    )
        if upper:
            if len(series) > 1:
                ax.legend(fontsize=8)
            if not self.annotations:
                self.annotations.append(
                    f"{title} uses observations available for the labelled conditions."
                )
            top = max(upper)
            ax.set_ylim(0, top * 1.15 if top > 0 else 1)
        else:
            ax.text(
                0.5, 0.5, "No measured values", ha="center", va="center", transform=ax.transAxes
            )

    def standard(self, id, title, study, panels, caption):
        if not self.records[study]:
            return
        fig, axes = self.new(len(panels), title)
        for ax, (pt, ylabel, cats, series, scale) in zip(axes, panels, strict=True):
            self.panel(ax, id, pt, ylabel, cats, study, series, scale)
        self.save(
            id,
            fig,
            title,
            caption
            + " Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1).",
        )

    def series(self, study, id, title, conds, panels):
        """Draw every trial against its own Redis timestamp. Large inter-sample gaps break lines."""
        if not self.records[study]:
            return
        fig, axes = plt.subplots(
            len(panels),
            len(conds),
            squeeze=False,
            layout="constrained",
            figsize=(3.6 * len(conds), 2.2 * len(panels) + 0.6),
            sharex="col",
        )
        fig.suptitle(title, fontsize=13, fontweight="bold")
        used = False
        for col, cond in enumerate(conds):
            for row in sorted(self.records[study], key=lambda r: r["replicate"]):
                if row["condition_id"] != cond:
                    continue
                samples = (
                    self.timelines[row["run_id"]]
                    if self.timelines is not None
                    else timeline(self.root, row)
                )
                if len(samples) < 2:
                    continue
                dt = [
                    (b["at_ms"] - a["at_ms"]) / 1000
                    for a, b in zip(samples, samples[1:])
                    if b["at_ms"] > a["at_ms"]
                ]
                if not dt:
                    continue
                max_gap = max(5, statistics.median(dt) * 3)
                for line, (panel, ylabel, key) in enumerate(panels):
                    ax = axes[line, col]
                    x = []
                    y = []
                    prev = None
                    for s in samples:
                        t = s["at_ms"] / 1000
                        if key == "rate":
                            v = (
                                None
                                if prev is None or s["at_ms"] <= prev["at_ms"]
                                else (s["succeeded"] - prev["succeeded"])
                                / ((s["at_ms"] - prev["at_ms"]) / 1000)
                            )
                        else:
                            v = s.get(key)
                        if prev and (s["at_ms"] - prev["at_ms"]) / 1000 > max_gap:
                            x.append(t)
                            y.append(float("nan"))
                            if key == "rate":
                                v = None
                        prev = s
                        x.append(t)
                        y.append(v if v is not None else float("nan"))
                        self.coords.append(
                            dict(
                                figure=id,
                                panel=panel,
                                series=cond,
                                category="",
                                metric=key,
                                run_id=row["run_id"],
                                replicate=row["replicate"],
                                x=t,
                                y=v,
                                units=ylabel,
                            )
                        )
                    rep = row["replicate"] - 1
                    ax.plot(
                        x,
                        y,
                        color=COLORS[rep],
                        linestyle=("-", "--", ":")[rep],
                        linewidth=1,
                        label=f"Run {rep + 1}",
                        drawstyle="steps-post" if key == "pods" else "default",
                    )
                    used = True
            for line, (panel, ylabel, _) in enumerate(panels):
                ax = axes[line, col]
                ax.set_title(f"{cond} · {panel}", fontsize=9, loc="left")
                ax.set_ylabel(ylabel)
                ax.grid(axis="y")
                ax.set_ylim(bottom=0)
                if study == "E4":
                    ax.axvline(0, color="#222", lw=0.8)
                if line == 0 and ax.lines:
                    ax.legend(fontsize=7, ncol=3, loc="upper right")
                if line == len(panels) - 1:
                    ax.set_xlabel(
                        "Time since pre-kill sample (s)"
                        if study == "E4"
                        else "Time since activation (s)"
                    )
        if used:
            self.annotations.append("Traces retain each run's own time axis and sample gaps.")
        self.save(
            id,
            fig,
            title,
            "Unsmoothed Redis-time observations. Throughput is the difference between adjacent successful-page counters divided by elapsed seconds. Gaps longer than three nominal sample intervals (at least five seconds) are left open.",
        )

    def tradeoff(self):
        if not self.records["E6"]:
            return
        id = "fig12-elastic-tradeoff"
        title = "Parser capacity and crawl completion time"
        fig, axes = self.new(2, title)
        for ax, (field, label) in zip(
            axes,
            [
                ("desired_business_seconds", "Business window"),
                ("desired_observation_seconds", "Business + 90 s"),
            ],
            strict=True,
        ):
            for i, cond in enumerate(("fixed-1", "fixed-4", "elastic")):
                rows = [r for r in self.records["E6"] if r["condition_id"] == cond]
                if not rows:
                    continue
                x = [r["values"]["business_seconds"] for r in rows]
                y = [r["values"][field] for r in rows]
                ax.scatter(
                    x, y, marker=MARKERS[i], facecolors="white", edgecolors=COLORS[i], label=cond
                )
                ax.errorbar(
                    statistics.mean(x),
                    statistics.mean(y),
                    xerr=statistics.stdev(x) if len(x) > 1 else None,
                    yerr=statistics.stdev(y) if len(y) > 1 else None,
                    fmt=MARKERS[i],
                    color=COLORS[i],
                    capsize=3,
                    markersize=4,
                )
                for r, xv, yv in zip(rows, x, y, strict=True):
                    self.coords.append(
                        dict(
                            figure=id,
                            panel=label,
                            series=cond,
                            category="",
                            metric=field,
                            run_id=r["run_id"],
                            replicate=r["replicate"],
                            x=xv,
                            y=yv,
                            units="desired replica s",
                            transform=1,
                        )
                    )
            ax.set_title(label, loc="left")
            ax.set_xlabel("Business duration (s)")
            ax.set_ylabel("Desired replica-seconds")
            ax.set_xlim(left=0)
            ax.set_ylim(bottom=0)
            ax.legend(fontsize=8)
        self.annotations.append(
            "The two panels use the same business durations and different integration boundaries."
        )
        self.save(
            id,
            fig,
            title,
            "Each open symbol is one independently scored crawl. Whiskers are one sample SD in each dimension. Capacity is the integral of desired Parser replicas.",
        )

    def write(self):
        with (self.out / "figure-data.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=[
                    "figure",
                    "panel",
                    "series",
                    "category",
                    "metric",
                    "run_id",
                    "replicate",
                    "x",
                    "y",
                    "units",
                    "transform",
                ],
            )
            writer.writeheader()
            writer.writerows(self.coords)
        (self.out / "README.md").write_text(
            "# Experimental figures\n\nRebuild with the P7 analysis command. Each chart uses the underlying trials listed in the coordinate table. Samples within one time series represent one run.\n\n"
            + "\n\n".join(self.captions)
            + "\n",
            encoding="utf-8",
        )


def render(records, root: Path, out: Path, timelines=None):
    book = Figures(records, root, out, timelines)
    with plt.rc_context(STYLE):

        def keyed(names, metric):
            return [(label, conditions, metric) for label, conditions in names]

        def common(title, unit, cats, series, metric, factor=1):
            return title, unit, cats, keyed(series, metric), factor

        counts = ["10", "50", "200", "500"]
        io = [(m, [f"io-{m}-{c}" for c in counts]) for m in ("async", "thread")]
        book.standard(
            "fig01-correctness",
            "Repeated full-corpus correctness",
            "E1",
            [
                common(
                    "Coverage",
                    "Matched (%)",
                    ["Pages", "Lengths", "SHA-256", "Edge P", "Edge R"],
                    [("Independent score", ["formal"] * 5)],
                    [
                        "coverage",
                        "size_match_rate",
                        "sha256_match_rate",
                        "edge_precision",
                        "edge_recall",
                    ],
                    100,
                ),
                common(
                    "Throughput",
                    "Pages/s",
                    ["Formal"],
                    [("4+4 workers", ["formal"])],
                    "pages_per_second",
                ),
            ],
            "Complete post-crawl SQL reconciliation, 160,000 pages and all directed edges. Edge P and R denote precision and recall.",
        )
        book.standard(
            "fig02-io",
            "Fixed HTTP request workload",
            "E2A",
            [
                common("Successful throughput", "Requests/s", counts, io, "throughput_per_second"),
                common(
                    "Client peak process-tree RSS",
                    "MiB",
                    counts,
                    io,
                    "client_peak_rss_bytes",
                    1 / 2**20,
                ),
                common("Successful-request P95", "ms", counts, io, "p95_seconds", 1000),
                common("Request success", "Success (%)", counts, io, "success_fraction", 100),
            ],
            "X-axis is the global concurrency budget. Each run uses the same 2,048 real requests and 25 ms server delay. Latency excludes requests that failed.",
        )
        pr = []
        for load in ("small", "large"):
            modes = [
                (m, [f"parse-{load}-{m}-{n}" for n in [1, 2, 4, 8]]) for m in ("thread", "process")
            ]
            modes.append(("sync", [f"parse-{load}-sync-1"]))
            for window in ("cold", "steady"):
                pr.append(
                    common(
                        f"{load.title()} · {window}",
                        "Documents/s",
                        ["1", "2", "4", "8"],
                        modes,
                        window + "_documents_per_second",
                    )
                )
        book.standard(
            "fig04-parser",
            "Parser throughput by workload and worker count",
            "E2B",
            pr,
            "The same 256 items are parsed in every run. Cold includes pool startup/transfer/shutdown; steady is a separate timed batch after one warmup. The synchronous baseline has one worker.",
        )
        resources = []
        for load in ("small", "large"):
            workers = ["1", "2", "4", "8"]
            modes = [(m, [f"parse-{load}-{m}-{n}" for n in workers]) for m in ("thread", "process")]
            modes.append(("sync", [f"parse-{load}-sync-1"]))
            resources.extend(
                [
                    common(
                        f"{load.title()} · steady speedup",
                        "Relative to mean sync",
                        workers,
                        modes,
                        "steady_speedup",
                    ),
                    common(
                        f"{load.title()} · tree working set",
                        "Peak RSS (MiB)",
                        workers,
                        modes,
                        "steady_client_peak_rss_bytes",
                        1 / 2**20,
                    ),
                ]
            )
        book.standard(
            "fig04b-parser-resources",
            "Parallel parser speedup and memory footprint",
            "E2B",
            resources,
            "Speedup uses the mean synchronous rate for each workload. The process-pool RSS includes child processes and may double-count shared pages.",
        )
        node = ["1", "2", "4", "8"]
        paired = [("Paired workers", ["n" + n for n in node])]
        if book.records["E3"]:
            id = "fig05-scale"
            fig, axes = book.new(4, "Scaling paired Fetcher and Parser workers")
            for ax, (title, unit, metric) in zip(
                axes,
                [
                    ("Throughput", "Pages/s", "pages_per_second"),
                    ("Speedup", "Relative to mean Q₁", "scaling_speedup"),
                    ("Parallel efficiency", "Speedup / pairs", "parallel_efficiency"),
                    ("Delivery backlog", "Messages", "pages_backlog_peak"),
                ],
                strict=True,
            ):
                book.panel(ax, id, title, unit, node, "E3", keyed(paired, metric))
                if metric == "scaling_speedup":
                    ax.plot(range(4), [1, 2, 4, 8], "--", color="#333", lw=1, label="Ideal linear")
                    ax.legend()
                    ax.set_ylim(top=max(8.5, ax.get_ylim()[1]))
            book.save(
                id,
                fig,
                "Horizontal scaling on one physical host",
                "X-axis shows worker pairs. White symbols are trials; whiskers are sample SD. Normalization uses mean one-pair throughput.",
            )
        roles = ["redis", "postgres", "simweb", "fetcher", "parser"]
        book.standard(
            "fig06-resources",
            "Resource use across worker counts",
            "E3",
            [
                (
                    "Mean sampled CPU",
                    "Cores",
                    node,
                    [(role, paired[0][1], role + "_cpu_cores_sample_mean") for role in roles],
                    1,
                ),
                (
                    "Peak sampled memory",
                    "MiB",
                    node,
                    [(role, paired[0][1], role + "_memory_bytes_sample_peak") for role in roles],
                    1 / 2**20,
                ),
            ],
            "Docker samples aggregate containers by role at each timestamp; the plotted statistics use one mean or peak per trial.",
        )
        faults = ["control", "fetcher", "parser"]
        ft = [("Fault condition", faults)]
        recovery = [
            (s, ["fetcher", "parser"], metric)
            for s, metric in [
                ("Detected", "detection_ms"),
                ("Claim", "first_claim_ms"),
                ("First completion", "first_recovery_ms"),
                ("Drain", "drain_ms"),
            ]
        ]
        book.standard(
            "fig07-fault",
            "Worker loss and application-layer recovery",
            "E4",
            [
                ("Cumulative time from fault sample", "Seconds", faults[1:], recovery, 0.001),
                common("Business duration", "Seconds", faults, ft, "business_seconds"),
                common(
                    "Duplicate received pages", "Requests", faults, ft, "duplicate_page_requests"
                ),
                common("Duplicate committed pages", "Pages", faults, ft, "duplicate_successes"),
            ],
            "First and final recovery marks refer to the delivery held by the terminated session. Uptake times use Redis as the common time source.",
        )
        book.series(
            "E4",
            "fig08-fault-timeline",
            "Fault-aligned throughput and queue measurements",
            ["fetcher", "parser"],
            [
                ("Throughput", "Pages/s", "rate"),
                ("Pages backlog", "Messages", "pages_backlog"),
                ("Pages PEL", "Messages", "pages_pel"),
            ],
        )
        vnodes = ["modulo", "ring-1", "ring-8", "ring-32", "ring-128", "ring-256"]
        groups = [
            (t.replace("-", "→"), [t + "-" + a for a in vnodes]) for t in ("2-3", "4-5", "5-4")
        ]
        cats = ["Mod", "1", "8", "32", "128", "256"]
        book.standard(
            "fig09-hashing",
            "Migration and ownership balance across member changes",
            "E5",
            [
                common(
                    "Ownership migrated", "Partitions (%)", cats, groups, "migration_fraction", 100
                ),
                common(
                    "Partition imbalance", "Coefficient of variation", cats, groups, "partition_cv"
                ),
                common("Host imbalance", "Coefficient of variation", cats, groups, "host_cv"),
                common("Page imbalance", "Coefficient of variation", cats, groups, "page_cv"),
            ],
            "Mod is modulo allocation. Remaining categories are ring virtual-node counts. The three observations are independent, predeclared member cohorts; hashes are deterministic. Uniform 4→5 allocation predicts approximately 20% ring and 80% modulo movement.",
        )
        book.standard(
            "fig10-handoffs",
            "Observed handoffs during live resizing",
            "E5R",
            [
                (
                    "Settlement after assignment",
                    "Seconds",
                    ["4→5→4"],
                    [(n, ["resize"], n + "_settlement_ms") for n in ("growth", "shrink")],
                    0.001,
                ),
                (
                    "Actual transfers",
                    "Partitions",
                    ["4→5→4"],
                    [(n, ["resize"], n + "_moved_partitions") for n in ("growth", "shrink")],
                    1,
                ),
            ],
            "Each run grows and shrinks while the workload is active. Durations start at assignment generation rather than at container launch.",
        )
        book.series(
            "E6",
            "fig11-autoscaling",
            "Elastic and fixed Parser workloads",
            ["fixed-1", "fixed-4", "elastic"],
            [
                ("Backlog", "Messages", "backlog"),
                ("Parser Pods", "Pods", "pods"),
                ("Throughput", "Pages/s", "rate"),
            ],
        )
        book.tradeoff()
        opts = ["exact", "p01", "p001", "p0001"]
        labs = ["SET", "1%", "0.1%", "0.01%"]
        bloom = [("Admission policy", opts)]
        book.standard(
            "fig13-membership",
            "Redis membership memory and measured false positives",
            "E7A",
            [
                common("Key memory", "MiB", labs, bloom, "key_memory_bytes", 1 / 2**20),
                common(
                    "Bloom memory per attempted URL",
                    "Bytes/URL",
                    labs[1:],
                    [("Bloom", opts[1:])],
                    "bytes_per_attempted_url",
                ),
                common(
                    "False-positive queries",
                    "False positives (%)",
                    labs,
                    bloom,
                    "measured_fpr",
                    100,
                ),
                common("Negative probes", "Queries/s", labs, bloom, "negative_queries_per_second"),
            ],
            "Each cohort inserts 160,000 distinct URLs and probes 1,000,000 disjoint negatives. X-axis gives exact SET or nominal Bloom FPR. Memory is Redis key memory, independent of whole-instance growth.",
        )
        book.standard(
            "fig15-bloom-coverage",
            "Discovery loss with probabilistic admission",
            "E7B",
            [
                common("Actual page coverage", "Coverage (%)", labs, bloom, "coverage", 100),
                (
                    "Direct and downstream misses",
                    "Pages",
                    labs,
                    [
                        (label, opts, m)
                        for label, m in [
                            ("Rejected first discovery", "direct_false_positive_urls"),
                            ("Never discovered", "indirect_missing_urls"),
                            ("All missing", "missing_pages"),
                        ]
                    ],
                    1,
                ),
            ],
            "Observed first-discovery false positives are counted by an independent audit. Final misses come from post-crawl truth reconciliation on the same 20,000-page corpus.",
        )
    book.write()
