"""Portable CSV reductions for the primary and supplementary P7 datasets."""

import csv
import io
import json
import math
import statistics
from collections import Counter, defaultdict

from p7_analysis import read, verify_metrics

OUTCOMES = (
    "detection_ms",
    "takeover_ms",
    "first_recovery_ms",
    "drain_ms",
    "recoveries",
    "other_expired_sessions",
    "heartbeats_per_second",
    "renewals_per_second",
    "redis_commands_per_second",
    "duplicate_page_requests",
    "business_seconds",
    "coverage",
    "missing_pages",
    "duplicate_edge_records",
)
COUNTERS = (
    "at_ms",
    "succeeded",
    "pages_backlog",
    "pages_pel",
    "lag",
    "pel",
    "backlog",
    "desired",
    "pods",
    "sessions",
)
CAPACITY = {"desired": "desired", "pod": "pods", "session": "sessions"}
NATURAL = (
    "business_seconds",
    "full_observation_seconds",
    "pages_per_second",
    "target_pages",
    "successful_pages",
    "observed_edges",
    "coverage",
    "size_match_rate",
    "sha256_match_rate",
    "edge_precision",
    "edge_recall",
    "duplicate_page_requests",
    "max_ready",
    "max_pods",
    "max_desired",
    "peak_pel",
    "peak_lag",
    "peak_delivery_work",
    "decision_seconds",
    "pod_ready_seconds",
    "capacity_seconds",
    "scale_down_seconds",
    *(f"{unit}_{window}_seconds" for unit in CAPACITY for window in ("business", "observation")),
)


def table(rows, columns):
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def read_table(path):
    with path.open(encoding="utf8", newline="") as stream:
        return list(csv.DictReader(stream))


def ttl_summary(rows):
    summary = []
    for regime in ("short", "default", "long"):
        group = [row for row in rows if row["condition"] == regime]
        valid = [r for r in group if r["status"] == "valid"]
        if len({r["replicate"] for r in valid}) != len(valid):
            raise ValueError("duplicate valid TTL replicate")
        for k in OUTCOMES:
            values = [r[k] for r in valid if r[k] is not None]
            summary.append(
                dict(
                    condition=regime,
                    metric=k,
                    n=len(values),
                    mean=statistics.mean(values) if values else None,
                    sample_sd=statistics.stdev(values) if len(values) > 1 else None,
                    median=statistics.median(values) if values else None,
                    min=min(values, default=None),
                    max=max(values, default=None),
                    failed=sum(r["status"] in {"failed", "interrupted"} for r in group),
                )
            )
    return summary


def ttl_rows(rows):
    converted = []
    for r in rows:
        if r["condition"] not in ("short", "default", "long") or r["status"] not in (
            "valid",
            "failed",
            "interrupted",
            "running",
        ):
            raise ValueError("unknown TTL treatment or status")
        values = {k: json.loads(r[k]) if r[k] else None for k in OUTCOMES}
        if any(
            v is not None and (type(v) not in (int, float) or not math.isfinite(v))
            for v in values.values()
        ):
            raise ValueError("TTL public outcomes must be finite numbers or empty")
        converted.append(
            {
                "condition": r["condition"],
                "replicate": int(r["replicate"]),
                "run_id": r["run_id"],
                "status": r["status"],
                "member_ttl_ms": int(r["member_ttl_ms"]),
                "lease_ttl_ms": int(r["lease_ttl_ms"]),
                **values,
            }
        )
    return converted


def pack_supplements(root, out, aliases):
    directory = root / "supplement"
    trials = directory / "e4-ttl-trials.csv"
    ttl = trials.exists()
    if ttl:
        rows = ttl_rows(read_table(trials))
        attempts = Counter()
        for r in rows:
            slot = f"E4TTL-{r['condition']}-r{r['replicate']}"
            attempts[slot] += 1
            r["run_id"] = (
                aliases[r["run_id"]] if r["condition"] == "default" else f"{slot}-a{attempts[slot]}"
            )
        reduced = ttl_summary(rows)
        summary = table(reduced, reduced[0])
        if (directory / "e4-ttl-summary.csv").read_text(encoding="utf8") != summary:
            raise ValueError("private TTL summary disagrees with per-attempt measurements")
        (out / trials.name).write_text(table(rows, rows[0]), encoding="utf8", newline="")
        (out / "e4-ttl-summary.csv").write_text(summary, encoding="utf8", newline="")

    rows, points = [], []
    for evidence in sorted(directory.glob("*/metrics.json")):
        config = read(evidence.with_name("inputs.json"))
        args = config["create_args"]
        if args[args.index("--demo-parser-delay-ms") + 1] != "0":
            continue
        from p7_figures import timeline

        result = read(evidence)
        score = read(evidence.parent / "export/reconciliation.json")
        if not (result["run_id"] == config["run_id"] == score["run_id"]):
            raise ValueError("different run identities in the natural-load export")
        controller = read(evidence.with_name("scaling-authority.json"))
        if (
            controller["scaledobject_uid"]
            not in {o["uid"] for o in controller["owners"] if o["kind"] == "ScaledObject"}
            or (controller["target"]["kind"], controller["target"]["name"])
            != ("Deployment", "parser")
            or (controller["minimum"], controller["maximum"]) != (1, 4)
            or sorted(controller["trigger_types"])
            != ["prometheus", "redis-streams", "redis-streams"]
        ):
            raise ValueError(
                "natural-load HPA lacks the expected KEDA owner, deployment or triggers"
            )
        metrics = verify_metrics(evidence.parent, "E6", "natural", result)
        scaling = read(evidence.with_name("autoscale.json"))
        alias = f"E6-natural-o{len(rows) + 1}"
        rows.append(
            {
                "run_id": alias,
                "parser_delay_ms": 0,
                "hpa_min": int(controller["minimum"]),
                "hpa_max": int(controller["maximum"]),
                "new_processing_parsers": len(scaling["added_processing_nodes"]),
                "final_desired": int(scaling["final"]["desired"]),
                **{k: metrics[k] for k in NATURAL},
            }
        )
        origin = {"experiment_id": "E6", "source": evidence.relative_to(root), "values": metrics}
        points.extend({"run_id": alias, **point} for point in timeline(root, origin))
    if rows:
        (out / "e6-natural.csv").write_text(table(rows, rows[0]), encoding="utf8", newline="")
        (out / "e6-natural-timeline.csv").write_text(
            table(points, ("run_id", *COUNTERS)), encoding="utf8", newline=""
        )
    return ttl, len(rows)


def check_supplements(source, out):
    ttl = source / "e4-ttl-trials.csv"
    if ttl.exists():
        rows = ttl_summary(ttl_rows(read_table(ttl)))
        rebuilt = table(rows, rows[0])
        if (source / "e4-ttl-summary.csv").read_text(encoding="utf8") != rebuilt:
            raise ValueError("published TTL summary differs from its observations")
        (out / "e4-ttl-summary.csv").write_text(rebuilt, encoding="utf8", newline="")
    natural = source / "e6-natural.csv"
    if natural.exists():
        sequences = defaultdict(list)
        for s in read_table(source / "e6-natural-timeline.csv"):
            sequences[s.pop("run_id")].append({k: int(v) if v else None for k, v in s.items()})
        verified = []
        for r in read_table(natural):
            points = sequences.pop(r["run_id"])
            if int(r["parser_delay_ms"]) != 0:
                raise ValueError("natural observation has artificial parser delay")
            for window, duration in [
                ("business", "business_seconds"),
                ("observation", "full_observation_seconds"),
            ]:
                stop = round(float(r[duration]) * 1000)
                if points[0]["at_ms"] > 0 or points[-1]["at_ms"] < stop:
                    raise ValueError("truncated natural-load timeline")
                for unit, series in CAPACITY.items():
                    seconds = (
                        sum(
                            max(0, min(stop, b["at_ms"]) - max(0, a["at_ms"])) * a[series]
                            for a, b in zip(points, points[1:])
                        )
                        / 1000
                    )
                    field = f"{unit}_{window}_seconds"
                    if not math.isclose(seconds, float(r[field]), abs_tol=1e-6):
                        raise ValueError(f"natural-load timeline disagrees with {field}")
                    verified.append(dict(observation=r["run_id"], metric=field, value=seconds))
        if sequences:
            raise ValueError("natural-load timeline has no corresponding observation")
        (out / "e6-natural-capacity-check.csv").write_text(
            table(verified, ("observation", "metric", "value")), encoding="utf8", newline=""
        )
