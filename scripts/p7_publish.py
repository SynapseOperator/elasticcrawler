"""Package validated measurements for publication and reproduce them offline."""

import argparse
import json
import tomllib
from collections import Counter, defaultdict
from pathlib import Path

from p7_analysis import ROOT, aggregate, load_trials, verify_figure_data
from p7_public_tables import COUNTERS, check_supplements, pack_supplements, read_table, table

META = (
    "experiment_id",
    "condition_id",
    "replicate",
    "run_id",
    "status",
    "start_utc",
    "end_utc",
    "code_revision",
    "application_revision",
    "profile",
    "profile_sha256",
    "matrix_sha256",
    "seed",
)


def compact_trials(records):
    attempts = Counter()
    metrics = sorted({key for r in records for key in r["values"]})
    rows = []
    aliases = {}
    for r in sorted(records, key=lambda r: (r["start_utc"], r["run_id"])):
        slot = f"{r['experiment_id']}-{r['condition_id']}-r{r['replicate']}"
        attempts[slot] += 1
        alias = f"{slot}-a{attempts[slot]}"
        aliases[r["run_id"]] = alias
        row = {k: r.get(k) for k in META}
        missing = [k for k, value in r["values"].items() if value is None]
        rows.append(
            {**row, "run_id": alias, "unavailable": " ".join(sorted(missing)), **r["values"]}
        )
    return table(rows, [*META, "unavailable", *metrics]), aliases


def read_trials(folder):
    records = []
    for row in read_table(folder / "trials.csv"):
        meta = {k: row.pop(k) for k in META}
        meta["replicate"] = int(meta["replicate"])
        unavailable = row.pop("unavailable").split()
        values = {k: json.loads(v) for k, v in row.items() if v != ""}
        records.append({**meta, "values": dict.fromkeys(unavailable) | values})
    return records


def stats_tables(records, matrix):
    summary, counts = aggregate(records, matrix)
    return {
        "summary.csv": table(
            summary,
            (
                "experiment_id",
                "condition_id",
                "metric",
                "unit",
                "valid",
                "failed",
                "missing_values",
                "n",
                "mean",
                "sd",
                "median",
                "min",
                "max",
            ),
        ),
        "conditions.csv": table(counts, counts[0].keys()),
    }


def figures(folder, destination, records):
    from p7_figures import render

    timelines = defaultdict(list)
    for row in read_table(folder / "timelines.csv"):
        alias = row.pop("run_id")
        timelines[alias].append({k: int(v) if v else None for k, v in row.items()})
    render(records, folder, destination, timelines=timelines)
    verify_figure_data(records, destination / "figure-data.csv")


def pack(root, out, matrix, allow_partial):
    from p7_figures import timeline

    records = load_trials(root, matrix)
    # Derive relative efficiency from all valid baseline replicates before export.
    _, counts = aggregate(records, matrix)
    planned = sum(c["planned"] for c in counts)
    valid = sum(c["valid"] for c in counts)
    if not allow_partial and (valid != planned or any(c["running"] for c in counts)):
        raise ValueError(f"formal schedule unfinished ({valid}/{planned} valid)")
    out.mkdir(parents=True, exist_ok=True)
    trials, aliases = compact_trials(records)
    (out / "trials.csv").write_text(trials, encoding="utf8", newline="")
    points = []
    for row in records:
        if row["status"] != "valid":
            continue
        study = row["experiment_id"]
        if study == "E6" or (study == "E4" and row["condition_id"] != "control"):
            points.extend(
                {"run_id": aliases[row["run_id"]], **point} for point in timeline(root, row)
            )
    (out / "timelines.csv").write_text(
        table(points, ("run_id", *COUNTERS)), encoding="utf8", newline=""
    )
    public_rows = read_trials(out)
    for name, data in stats_tables(public_rows, matrix).items():
        (out / name).write_text(data, encoding="utf8", newline="")
    ttl, natural = pack_supplements(root, out, aliases)
    supplementary = (
        "The supplementary studies use a separate denominator from the primary matrix.\n\n"
    )
    if ttl:
        supplementary += (
            "- [TTL attempts](e4-ttl-trials.csv) and [summary](e4-ttl-summary.csv) compare "
            "three session/lease lifetime regimes. Default rows reuse the original E4 Fetcher "
            "observations with matching aliases. Short and long rows are separate trials.\n"
        )
    if natural:
        supplementary += (
            f"- [Natural-load measurements](e6-natural.csv) and [time series](e6-natural-timeline.csv) "
            f"contain {natural} exploratory KEDA observation(s) with zero artificial parser delay. "
            "Recalculate desired replica-, Pod- and session-seconds in both windows from the samples.\n"
        )
    figures(out, out / "figures", public_rows)
    (out / "README.md").write_text(
        f"# P7 public research data\n\n{valid} of {planned} planned replicates or member cohorts "
        f"have independently validated results. The table contains {len(records)} total attempts.\n\n"
        "The pack command checks the local experiment records, reconciliation evidence and "
        "condition invariants before exporting numeric measurements. Trial aliases identify "
        "a study, condition, replicate and attempt. The UTC start order and code revisions "
        "are preserved. The schedule and condition profiles are in [the matrix](../matrix.toml). "
        "Full corpus exports, private process identities and local filesystem paths stay in the "
        "experimenter's artifact directory.\n\n"
        "- `trials.csv` has one row per attempt. Blank metric cells named in `unavailable` "
        "were explicitly unavailable. Other blank metric cells have no reported observation.\n"
        "- `conditions.csv` includes failures and interruptions in the finalized-attempt "
        "success fraction. Running attempts are reported separately.\n"
        "- `summary.csv` uses valid independent observations with available values. The "
        "standard deviation uses n−1 and is blank when n < 2.\n"
        "- `timelines.csv` contains the observed E4 and E6 samples used for plots. Time is "
        "Redis milliseconds relative to the fault sample (E4) or business start (E6). "
        "Unknown measurements are empty. Parser Pods count nonterminal Pods.\n"
        "- [Figures and source coordinates](figures/README.md) include PNG and SVG.\n\n"
        + (supplementary + "\n" if ttl or natural else "")
        + "From the repository root, install the pinned analysis dependency and reproduce "
        "the tables and figures using only these CSVs and the committed matrix. The command "
        "also compares the recalculated statistics and coordinates with the published tables.\n\n"
        "```shell\npython -m pip install -r experiments/requirements-analysis.txt\n"
        "python scripts/p7_publish.py redraw\n```\n\n"
        "To create this directory again from the retained complete private evidence, run "
        "`python scripts/p7_publish.py pack`.\n",
        encoding="utf8",
    )
    return valid, planned


def redraw(source, out, matrix):
    if out.resolve() == source.resolve():
        raise ValueError("select a separate output directory for verification")
    out.mkdir(parents=True, exist_ok=True)
    records = read_trials(source)
    for name, data in stats_tables(records, matrix).items():
        if (source / name).read_text(encoding="utf8") != data:
            raise ValueError(f"published {name} differs from independent trial reduction")
        (out / name).write_text(data, encoding="utf8", newline="")
    check_supplements(source, out)
    figures(source, out / "figures", records)
    if read_table(out / "figures/figure-data.csv") != read_table(
        source / "figures/figure-data.csv"
    ):
        raise ValueError("published figure coordinates differ from trial and timeline data")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    export = commands.add_parser("pack", help="reduce private evidence into public research data")
    export.add_argument("--root", type=Path, default=ROOT / "artifacts/p7")
    export.add_argument("--output", type=Path, default=ROOT / "experiments/results")
    export.add_argument("--allow-partial", action="store_true", help="label an incomplete snapshot")
    draw = commands.add_parser("redraw", help="verify the public tables and reproduce the figures")
    draw.add_argument("--input", type=Path, default=ROOT / "experiments/results")
    draw.add_argument("--output", type=Path, default=ROOT / "artifacts/p7/public-redraw")
    args = cli.parse_args()
    with (ROOT / "experiments/matrix.toml").open("rb") as stream:
        matrix = tomllib.load(stream)
    if args.command == "pack":
        valid, planned = pack(args.root, args.output, matrix, args.allow_partial)
        print(f"Published data for {valid}/{planned} valid planned observations to {args.output}")
    else:
        redraw(args.input, args.output, matrix)
        print(f"Public statistics and plotted coordinates verified against {args.input}")


if __name__ == "__main__":
    main()
