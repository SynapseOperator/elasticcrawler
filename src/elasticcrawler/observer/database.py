"""Bounded, parameterized PostgreSQL reads and whitelisted local reconciliation evidence."""

import json
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from elasticcrawler.distributed.storage import TERMINAL

RUN_COLUMNS = "run_id,status,started_at,finished_at,config,code_revision"
CONFIG_FIELDS = (
    "partition_count",
    "automatic_recovery",
    "parser_mode",
    "parser_workers",
    "prefetch",
    "low_water",
    "high_water",
    "virtual_nodes",
    "member_ttl_ms",
    "lease_ttl_ms",
)
PROFILE_FIELDS = ("seed", "sites", "pages", "delay_ms", "min_links", "max_links", "faults")


def public_run(row: dict) -> dict:
    config = row["config"]
    profile = config.get("profile") or {}
    safe = {k: config[k] for k in CONFIG_FIELDS if k in config}
    safe["host_count"] = len(config.get("hosts", []))
    safe["profile"] = {k: profile[k] for k in PROFILE_FIELDS if k in profile}
    return {
        **row,
        "config": safe,
        "started_at": row["started_at"].isoformat(),
        "finished_at": row["finished_at"].isoformat() if row["finished_at"] else None,
    }


class DatabaseSource:
    def __init__(self, run_id: str, conninfo: str = ""):
        self.run_id = run_id
        self.conninfo = conninfo
        self.final_stats = None

    def connection(self):
        return psycopg.connect(
            self.conninfo,
            connect_timeout=3,
            row_factory=dict_row,
            options="-c default_transaction_read_only=on -c statement_timeout=8000",
            application_name="elasticcrawler-observer",
        )

    def history(self, offset: int, limit: int) -> list[dict]:
        with self.connection() as conn:
            rows = conn.execute(
                f"SELECT {RUN_COLUMNS} FROM ec.runs ORDER BY started_at DESC, run_id DESC LIMIT %s OFFSET %s",
                (limit, offset),
            )
            return [public_run(row) for row in rows]

    def read(self) -> dict:
        with self.connection() as conn:
            # One snapshot for status and the indexed pending intents. Heavy scans run once after closure.
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            infra = conn.execute("""SELECT pg_database_size(current_database()) AS database_bytes,
                numbackends AS connections,xact_commit,xact_rollback FROM pg_stat_database
                WHERE datname=current_database()""").fetchone()
            run = conn.execute(
                f"SELECT {RUN_COLUMNS} FROM ec.runs WHERE run_id=%s", (self.run_id,)
            ).fetchone()
            if not run:
                return {"postgres": infra, "run": None}
            result = conn.execute(
                """SELECT count(*) AS outbox_pending,
                extract(epoch FROM (transaction_timestamp()-min(created_at)))::float8 AS oldest_outbox_seconds
                FROM ec.outbox WHERE run_id=%s AND published_at IS NULL""",
                (self.run_id,),
            ).fetchone()
            if run["status"] in TERMINAL and self.final_stats is None:
                # Each count is scoped to the selected run. Never scan all runs' pages or edges.
                params = (self.run_id,)
                stats = conn.execute(
                    """SELECT count(*) AS pages,avg(fetch_seconds) AS mean_fetch_seconds,
                    avg(parse_seconds) AS mean_parse_seconds FROM ec.pages WHERE run_id=%s""",
                    params,
                ).fetchone()
                stats.update(
                    conn.execute(
                        "SELECT count(*) AS edges FROM ec.edges WHERE run_id=%s", params
                    ).fetchone()
                )
                stats.update(
                    conn.execute(
                        """SELECT count(*) AS outbox_published FROM ec.outbox
                    WHERE run_id=%s AND published_at IS NOT NULL""",
                        params,
                    ).fetchone()
                )
                failures = conn.execute(
                    """SELECT error,count(*) AS total FROM ec.failures WHERE run_id=%s
                    GROUP BY error ORDER BY total DESC,error LIMIT 20""",
                    params,
                ).fetchall()
                stats["failures"] = conn.execute(
                    "SELECT count(*) AS n FROM ec.failures WHERE run_id=%s", params
                ).fetchone()["n"]
                stats["failure_summary"] = failures
                self.final_stats = stats
            return {
                "postgres": {**infra, **result, **(self.final_stats or {})},
                "run": public_run(run),
            }


def reconciliation(root: Path, run_id: str) -> dict | None:
    # The caller validates the run slug and checks its SQL identity. A fixed file is the only capability.
    path = (root / run_id / "reconciliation.json").resolve()
    if (
        path.parent.parent != root.resolve()
        or path.parent.name != run_id
        or path.name != "reconciliation.json"
    ):
        return None
    try:
        with path.open("rb") as handle:
            raw = handle.read(262145)
    except FileNotFoundError:
        return None
    if len(raw) > 262144:
        return None
    try:
        record = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    if (
        not isinstance(record, dict)
        or record.get("run_id") != run_id
        or type(record.get("ok")) is not bool
    ):
        return None
    return {
        k: record[k]
        for k in (
            "ok",
            "target_pages",
            "successful_pages",
            "coverage",
            "missing_pages",
            "extra_pages",
            "duplicate_successes",
            "wrong_body_bytes",
            "wrong_sha256",
            "size_match_rate",
            "sha256_match_rate",
            "expected_edges",
            "observed_edges",
            "missing_edges",
            "extra_edges",
            "duplicate_edge_records",
            "edge_precision",
            "edge_recall",
            "unsuccessful_tasks",
        )
        if type(record.get(k)) in (bool, int, float)
    }
