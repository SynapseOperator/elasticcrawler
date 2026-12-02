"""Run-scoped PostgreSQL results and the transactional discovery outbox."""

import json
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

if TYPE_CHECKING:
    from elasticcrawler.distributed.contracts import Page
    from elasticcrawler.parser import ParsedPage


TERMINAL = {"completed", "completed_with_failures", "limited", "error", "cancelled"}


@dataclass(frozen=True, slots=True)
class Committed:
    run_id: str
    task_id: str
    canonical_url: str
    depth: int
    failed: bool
    published: bool
    links: tuple[str, ...]


class Storage:
    def __init__(self, conninfo: str = "", max_size: int = 4):
        self.pool = ConnectionPool(
            conninfo, min_size=1, max_size=max_size, kwargs={"row_factory": dict_row}, open=True
        )

    def close(self) -> None:
        self.pool.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def migrate(self) -> None:
        migrations = sorted(Path(__file__).with_name("migrations").glob("*.sql"))
        if not migrations:
            raise RuntimeError("no PostgreSQL migrations installed")
        with self.pool.connection() as conn:
            # Concurrent initializers serialize schema DDL; the lock ends with this transaction.
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended('elasticcrawler.ddl', 0))")
            conn.execute("CREATE SCHEMA IF NOT EXISTS ec")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ec.schema_versions (
                    version integer PRIMARY KEY, installed_at timestamptz NOT NULL DEFAULT now()
                )
            """)
            installed = {
                row["version"] for row in conn.execute("SELECT version FROM ec.schema_versions")
            }
            versions = {int(file.name.split("_")[0]) for file in migrations}
            if installed - versions:
                raise RuntimeError("database schema is newer than the installed migrations")
            for migration in migrations:
                version = int(migration.name.split("_")[0])
                if version not in installed:
                    conn.execute(migration.read_text(encoding="utf-8"), prepare=False)
                    conn.execute("INSERT INTO ec.schema_versions(version) VALUES (%s)", (version,))

    def create_run(
        self, run_id: str, seeds: list[str], config: dict, config_digest: str, code_revision: str
    ) -> dict:
        with self.pool.connection() as conn:
            conn.execute(
                """
                INSERT INTO ec.runs(run_id, schema_version, seed_urls, config, config_digest, code_revision, status)
                VALUES (%s,1,%s,%s,%s,%s,'initializing') ON CONFLICT (run_id) DO NOTHING
            """,
                (run_id, Jsonb(seeds), Jsonb(config), config_digest, code_revision),
            )
            record = conn.execute("SELECT * FROM ec.runs WHERE run_id=%s", (run_id,)).fetchone()
            identity = (
                record["seed_urls"],
                record["config"],
                record["config_digest"],
                record["code_revision"],
            )
            if identity != (seeds, config, config_digest, code_revision):
                raise ValueError("run ID already belongs to another configuration or revision")
            return record

    def get_run(self, run_id: str) -> dict | None:
        with self.pool.connection() as conn:
            return conn.execute("SELECT * FROM ec.runs WHERE run_id=%s", (run_id,)).fetchone()

    def set_status(self, run_id: str, status: str) -> None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT status FROM ec.runs WHERE run_id=%s FOR UPDATE", (run_id,)
            ).fetchone()
            if row is None:
                raise KeyError(run_id)
            current = row["status"]
            if current == status:
                return
            permitted = {"running", "cancelled", "error"} if current == "initializing" else TERMINAL
            if current in TERMINAL or status not in permitted:
                raise ValueError(f"invalid database run transition {current} -> {status}")
            conn.execute(
                """
                UPDATE ec.runs SET status=%s, finished_at=CASE WHEN %s THEN clock_timestamp() END
                WHERE run_id=%s
            """,
                (status, status in TERMINAL, run_id),
            )

    def _lookup(self, conn, run_id: str, task_id: str) -> Committed | None:
        row = conn.execute(
            """
            SELECT run_id, task_id, canonical_url, depth, failed, published_at IS NOT NULL AS published
            FROM ec.outbox WHERE run_id=%s AND task_id=%s
        """,
            (run_id, task_id),
        ).fetchone()
        if row is None:
            return None
        links = ()
        if not row["published"]:
            links = tuple(
                r["destination_url"]
                for r in conn.execute(
                    """
                SELECT destination_url FROM ec.edges WHERE run_id=%s AND source_url=%s
                ORDER BY destination_url
            """,
                    (run_id, row["canonical_url"]),
                )
            )
        return Committed(**row, links=links)

    def lookup(self, run_id: str, task_id: str) -> Committed | None:
        with self.pool.connection() as conn:
            return self._lookup(conn, run_id, task_id)

    def _insert_page(
        self, conn, page: "Page", parsed: "ParsedPage | None", parser: str
    ) -> Committed:
        failed = bool(page.error or (parsed is not None and parsed.error))
        if not failed and parsed is None:
            raise ValueError("a successful fetch requires a parsed page")
        inserted = conn.execute(
            """
            INSERT INTO ec.outbox(run_id,task_id,canonical_url,depth,failed,published_at)
            VALUES (%s,%s,%s,%s,%s,CASE WHEN %s THEN clock_timestamp() END)
            ON CONFLICT DO NOTHING RETURNING task_id
        """,
            (page.run_id, page.task_id, page.canonical_url, page.depth, failed, failed),
        ).fetchone()
        if inserted is None:
            # A concurrent winner may have different observations. Keep its page and edges.
            committed = self._lookup(conn, page.run_id, page.task_id)
            if committed is None or committed.canonical_url != page.canonical_url:
                raise ValueError("outbox task ID and canonical URL identify different tasks")
            return committed
        common = (
            page.run_id,
            page.canonical_url,
            page.task_id,
            page.requested_url,
            page.effective_url,
            page.status,
            page.depth,
            page.fetch_attempts,
            page.fetch_seconds,
            page.fetcher,
            parser,
        )
        links = ()
        if failed:
            conn.execute(
                """
                INSERT INTO ec.failures(run_id,canonical_url,task_id,requested_url,effective_url,
                    status,depth,fetch_attempts,fetch_seconds,fetcher,parser,error,detail)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
                (*common, page.error or "parse_error", parsed.error if parsed else None),
            )
        else:
            links = parsed.links
            conn.execute(
                """
                INSERT INTO ec.pages(run_id,canonical_url,task_id,requested_url,effective_url,
                    status,depth,fetch_attempts,fetch_seconds,fetcher,parser,content_type,
                    body_bytes,body_sha256,parse_seconds,parse_status)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
                (
                    *common,
                    page.content_type,
                    parsed.body_bytes,
                    parsed.body_sha256,
                    parsed.parse_seconds,
                    parsed.parse_status,
                ),
            )
            if links:
                conn.execute(
                    """
                    INSERT INTO ec.edges(run_id,source_url,destination_url)
                    SELECT %s,%s,unnest(%s::text[])
                """,
                    (page.run_id, page.canonical_url, list(links)),
                )
        return Committed(
            page.run_id, page.task_id, page.canonical_url, page.depth, failed, failed, links
        )

    def persist(self, page: "Page", parsed: "ParsedPage | None", parser: str) -> Committed:
        """Commit an immutable outcome, its edges and its intent before returning discoveries."""
        try:
            with self.pool.connection() as conn:
                return self._insert_page(conn, page, parsed, parser)
        except psycopg.OperationalError:
            # COMMIT may have succeeded before the client lost its connection.
            committed = self.lookup(page.run_id, page.task_id)
            if committed is None:
                raise
            return committed

    def persist_batch(
        self, items: list[tuple["Page", "ParsedPage | None"]], parser: str
    ) -> list[Committed]:
        """P7.1 experiment. Commit a bounded group in stable lock order, returning input order."""
        order = sorted(range(len(items)), key=lambda i: (items[i][0].run_id, items[i][0].task_id))
        try:
            with self.pool.connection() as conn:
                written = {i: self._insert_page(conn, *items[i], parser) for i in order}
            return [written[i] for i in range(len(items))]
        except psycopg.OperationalError:
            # A competitor may already have committed a subset before a rolled-back attempt.
            # Only report success when the whole requested group is independently confirmed.
            with self.pool.connection() as conn:
                recovered = [self._lookup(conn, page.run_id, page.task_id) for page, _ in items]
            if any(r is None for r in recovered):
                raise
            if any(
                r.canonical_url != page.canonical_url
                for (page, _), r in zip(items, recovered, strict=True)
            ):
                raise ValueError("outbox task ID and canonical URL identify different tasks")
            return recovered

    def mark_published(self, run_id: str, task_id: str) -> None:
        with self.pool.connection() as conn:
            changed = conn.execute(
                """
                UPDATE ec.outbox SET published_at=clock_timestamp()
                WHERE run_id=%s AND task_id=%s AND published_at IS NULL
            """,
                (run_id, task_id),
            )
            if (
                not changed.rowcount
                and not conn.execute(
                    "SELECT 1 FROM ec.outbox WHERE run_id=%s AND task_id=%s", (run_id, task_id)
                ).fetchone()
            ):
                raise KeyError(task_id)

    def pending_count(self, run_id: str) -> int:
        with self.pool.connection() as conn:
            return conn.execute(
                """
                SELECT count(*) AS n FROM ec.outbox WHERE run_id=%s AND published_at IS NULL
            """,
                (run_id,),
            ).fetchone()["n"]

    def stale_outbox(self, run_id: str, after: str, age_ms: int) -> list[str]:
        with self.pool.connection() as conn:
            return [
                row["task_id"]
                for row in conn.execute(
                    """SELECT task_id FROM ec.outbox
                    WHERE run_id=%s AND published_at IS NULL AND task_id > %s
                      AND created_at < clock_timestamp() - %s * interval '1 millisecond'
                    ORDER BY task_id LIMIT 32""",
                    (run_id, after, age_ms),
                )
            ]

    def stats(self, run_id: str) -> dict:
        """Exact per-run row counts, plus separately labelled shared on-disk footprints."""
        stats = {}
        row_sizes = {}
        with self.pool.connection() as conn:
            for table in ("pages", "edges", "failures", "outbox"):
                row = conn.execute(
                    sql.SQL("""
                    SELECT count(*) AS n, coalesce(sum(pg_column_size(r)),0)::bigint AS bytes
                    FROM ec.{} r WHERE run_id=%s
                """).format(sql.Identifier(table)),
                    (run_id,),
                ).fetchone()
                stats[table] = row["n"]
                row_sizes[table] = row["bytes"]
            stats["run_row_bytes"] = row_sizes
            stats["outbox_pending"] = conn.execute(
                "SELECT count(*) AS n FROM ec.outbox WHERE run_id=%s AND published_at IS NULL",
                (run_id,),
            ).fetchone()["n"]
            for worker in ("fetcher", "parser"):
                rows = conn.execute(
                    sql.SQL("""
                    SELECT node, sum(n)::bigint AS n FROM (
                        SELECT {worker} AS node, count(*) n FROM ec.pages WHERE run_id=%s GROUP BY 1
                        UNION ALL
                        SELECT {worker} AS node, count(*) n FROM ec.failures WHERE run_id=%s GROUP BY 1
                    ) t GROUP BY node
                """).format(worker=sql.Identifier(worker)),
                    (run_id, run_id),
                )
                stats[f"{worker}_tasks"] = {r["node"]: r["n"] for r in rows}
            stats["relation_bytes"] = {
                r["relname"]: dict(
                    total_bytes=r["total_bytes"],
                    heap_bytes=r["heap_bytes"],
                    index_bytes=r["index_bytes"],
                )
                for r in conn.execute("""
                SELECT relname, pg_total_relation_size(oid) AS total_bytes,
                       pg_table_size(oid) AS heap_bytes, pg_indexes_size(oid) AS index_bytes
                FROM pg_class WHERE relnamespace='ec'::regnamespace AND relkind='r'
            """)
            }
            stats["database_bytes"] = conn.execute(
                "SELECT pg_database_size(current_database()) AS bytes"
            ).fetchone()["bytes"]
        return stats

    def export(self, run_id: str, path: Path) -> None:
        """Use a single database snapshot and stream the JSONL without loading the run into RAM."""
        selects = {
            "pages": """SELECT canonical_url,task_id,requested_url,effective_url,status,content_type,
                 body_bytes,body_sha256,parse_status,depth,fetch_attempts AS attempts,fetch_seconds,
                 parse_seconds,fetcher,parser FROM ec.pages WHERE run_id=%s ORDER BY canonical_url""",
            "edges": """SELECT source_url,destination_url FROM ec.edges WHERE run_id=%s
                 ORDER BY source_url,destination_url""",
            "failures": """SELECT canonical_url,task_id,requested_url,effective_url,status,error,detail,
                 depth,fetch_attempts AS attempts,fetch_seconds,fetcher,parser FROM ec.failures
                 WHERE run_id=%s ORDER BY canonical_url""",
        }
        path = Path(path)
        path.mkdir(parents=True, exist_ok=True)
        names = [f"{table}.jsonl" for table in selects] + ["run.json"]
        if any((path / name).exists() for name in names):
            raise FileExistsError(f"refusing to overwrite a prior export in {path}")
        with TemporaryDirectory(dir=path) as temp, self.pool.connection() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            run = conn.execute("SELECT * FROM ec.runs WHERE run_id=%s", (run_id,)).fetchone()
            if run is None:
                raise KeyError(run_id)
            for table, query in selects.items():
                with (
                    conn.cursor(name=f"export_{table}") as cur,
                    (Path(temp) / f"{table}.jsonl").open(
                        "w", encoding="utf-8", newline="\n"
                    ) as out,
                ):
                    cur.itersize = 4096
                    cur.execute(
                        "SELECT row_to_json(r)::text AS record FROM (" + query + ") r", (run_id,)
                    )
                    out.writelines(row["record"] + "\n" for row in cur)
            (Path(temp) / "run.json").write_text(
                json.dumps(run, indent=2, default=str) + "\n", encoding="utf-8"
            )
            for name in names:
                (Path(temp) / name).replace(path / name)
