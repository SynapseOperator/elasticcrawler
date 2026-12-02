"""PostgreSQL 17 observations for a fresh, isolated P7.1 trial.

Times in pg_stat_* and pg_stat_statements are milliseconds. Backend CPU/RSS and Redis
are collected by the original Compose resource sampler. No server statistics are reset.
"""

import json
import time
from collections import Counter

from p4_evidence import save

SETTINGS = """
 SELECT jsonb_object_agg(name,setting) FROM pg_settings WHERE name IN
 ('server_version','shared_preload_libraries','track_activities','track_counts','track_io_timing',
  'track_wal_io_timing','fsync','full_page_writes','synchronous_commit','wal_sync_method',
  'compute_query_id','pg_stat_statements.track','stats_fetch_consistency')
"""
SNAPSHOT = f"""
 SELECT jsonb_build_object(
 'at_pg_epoch',extract(epoch FROM clock_timestamp()),
 'settings',({SETTINGS}),
 'database',(SELECT to_jsonb(d) FROM pg_stat_database d WHERE datname=current_database()),
 'wal',(SELECT to_jsonb(w) FROM pg_stat_wal w),
 'io',(SELECT jsonb_agg(to_jsonb(i) ORDER BY backend_type,object,context) FROM pg_stat_io i),
 'relations',(SELECT jsonb_object_agg(relname,jsonb_build_object('heap_bytes',pg_table_size(oid),
   'index_bytes',pg_indexes_size(oid),'total_bytes',pg_total_relation_size(oid)))
   FROM pg_class WHERE relnamespace='ec'::regnamespace AND relkind='r'),
 'indexes',(SELECT jsonb_object_agg(relname,pg_relation_size(oid))
   FROM pg_class WHERE relnamespace='ec'::regnamespace AND relkind='i'),
 'statements_info',(SELECT to_jsonb(info) FROM pg_stat_statements_info info),
 'statements',(SELECT coalesce(jsonb_agg(to_jsonb(q)),'[]'::jsonb) FROM (
   SELECT userid::text,queryid::text db_queryid,toplevel,
     left(regexp_replace(trim(query),'[[:space:]]+',' ','g'),450) sql,
     calls,total_exec_time,rows,wal_records,wal_fpi,wal_bytes,
     shared_blks_read,shared_blks_hit,shared_blks_written,shared_blk_read_time,shared_blk_write_time
   FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
     AND (trim(query) ILIKE 'INSERT INTO ec.%' OR trim(query) ILIKE 'UPDATE ec.%'
       OR (trim(query) ILIKE 'SELECT %' AND query ILIKE '%FROM ec.outbox%')
       OR trim(query) IN ('COMMIT','BEGIN','ROLLBACK'))
   ) q))
"""
ACTIVITY = """
 SELECT jsonb_build_object('at_pg_epoch', extract(epoch FROM clock_timestamp()),
   'groups', (SELECT coalesce(jsonb_agg(to_jsonb(a)),'[]'::jsonb) FROM (
     SELECT CASE WHEN application_name='ec-p71-parser' THEN 'parser' ELSE 'other' END AS role,
       state,wait_event_type,wait_event,count(*) AS n
     FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()
     GROUP BY 1,2,3,4 ORDER BY 1,2,3,4) a))
"""


def query(trial, sql):
    return trial.docker(
        "exec",
        trial.pg_id,
        "psql",
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "elasticcrawler",
        "-d",
        "elasticcrawler",
        "-At",
        "-c",
        sql,
    )


def delta(before, after, keys):
    return {k: after[k] - before[k] for k in keys}


class PgStudy:
    def __init__(self, condition, batch_size=8, wait_ms=4):
        if condition not in {"baseline", "async_commit", "batch_commit", "combined"}:
            raise ValueError(f"unknown PostgreSQL condition {condition!r}")
        self.commit = "off" if condition in {"async_commit", "combined"} else "on"
        self.cap = batch_size if condition in {"batch_commit", "combined"} else 1
        self.wait = wait_ms
        self.last_activity = float("-inf")
        self.waits = Counter()
        self.samples = 0

    def services(self):
        return {
            "postgres": {
                "command": [
                    "postgres",
                    "-c",
                    "elasticcrawler.p71_study=on",
                    "-c",
                    "shared_preload_libraries=pg_stat_statements",
                    "-c",
                    "track_io_timing=on",
                    "-c",
                    "track_wal_io_timing=on",
                ]
            },
            "parser": {
                "environment": {
                    "EC_P71_PARSER_COMMIT": self.commit,
                    "EC_P71_PERSIST_PAGES": str(self.cap),
                    "EC_P71_PERSIST_WAIT_MS": str(self.wait),
                    "PGAPPNAME": "ec-p71-parser",
                    "PGOPTIONS": f"-c synchronous_commit={self.commit}",
                }
            },
        }

    def ready(self, trial):
        if query(trial, "SELECT current_setting('elasticcrawler.p71_study',true)") != "on":
            raise ValueError("experiment server marker missing")
        query(trial, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        self.before = json.loads(query(trial, SNAPSHOT))
        s = self.before["settings"]
        if (
            not s["server_version"].startswith("17.")
            or any(
                s[k] != "on"
                for k in (
                    "fsync",
                    "full_page_writes",
                    "synchronous_commit",
                    "track_counts",
                    "track_activities",
                    "track_io_timing",
                    "track_wal_io_timing",
                )
            )
            or "pg_stat_statements" not in s["shared_preload_libraries"]
        ):
            raise ValueError("unverified PostgreSQL version, timing or durability configuration")
        save(trial.output / "postgres-before.json", self.before)

    def tick(self, trial, state):
        if time.monotonic() - self.last_activity < 2:
            return
        self.last_activity = time.monotonic()
        data = json.loads(query(trial, ACTIVITY))
        self.samples += 1
        for row in data["groups"]:
            if row["role"] == "parser" and row["state"] == "active":
                self.waits[row["wait_event"] or "active_without_wait"] += row["n"]
        with (trial.output / "postgres-activity.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(data) + "\n")

    def closed(self, trial):
        self.after = json.loads(query(trial, SNAPSHOT))
        save(trial.output / "postgres-after.json", self.after)

    def finish(self, trial, terminal, samplings):
        a, b = self.before, self.after
        for key in ("wal", "database", "statements_info"):
            if a[key]["stats_reset"] != b[key]["stats_reset"]:
                raise ValueError(f"statistics reset during {key} observation")
        if b["statements_info"]["dealloc"] != a["statements_info"]["dealloc"]:
            raise ValueError("SQL statement statistics evicted between snapshots")
        measured = b["at_pg_epoch"] - a["at_pg_epoch"]
        wal = delta(
            a["wal"],
            b["wal"],
            (
                "wal_records",
                "wal_fpi",
                "wal_bytes",
                "wal_write",
                "wal_sync",
                "wal_write_time",
                "wal_sync_time",
            ),
        )
        db = delta(
            a["database"],
            b["database"],
            (
                "xact_commit",
                "xact_rollback",
                "blks_read",
                "blks_hit",
                "blk_read_time",
                "blk_write_time",
                "active_time",
                "deadlocks",
            ),
        )
        numeric = dict(
            pg_observation_seconds=measured,
            pg_xact_commit=db["xact_commit"],
            pg_xact_rollback=db["xact_rollback"],
            pg_commits_per_second=db["xact_commit"] / measured,
            pg_wal_bytes=wal["wal_bytes"],
            pg_wal_writes=wal["wal_write"],
            pg_wal_syncs=wal["wal_sync"],
            pg_wal_write_ms=wal["wal_write_time"],
            pg_wal_sync_ms=wal["wal_sync_time"],
            pg_deadlocks=db["deadlocks"],
            pg_activity_samples=self.samples,
        )
        stages, times, sizes, pool = (Counter() for _ in range(4))
        parsers = [w for w in terminal["workers"].values() if w["role"] == "parser"]
        checks = {}
        for w in parsers:
            m = w["p71"]
            if (
                w["status"] != "stopped"
                or not m["sessions"]
                or any(
                    s["commit"] != self.commit
                    or (s["fsync"], s["fpw"], s["isolated"]) != ("on", "on", "on")
                    for s in m["sessions"]
                )
            ):
                raise ValueError("missing stopped Parser or mismatched backend durability setting")
            checks[w["consumer"]] = m["sessions"]
            stages.update(m["stage_calls"])
            times.update(m["stage_seconds"])
            sizes.update({int(k): v for k, v in m["transaction_sizes"].items()})
            pool.update(m["pool"])
        pages = sum(k * n for k, n in sizes.items())
        if (
            not sizes
            or max(sizes) > self.cap
            or pages != terminal["postgres"]["pages"]
            or stages["persist_tx"] != sizes.total()
            or any(stages[k] != pages for k in ("lookup", "mark_published", "finish", "admit"))
        ):
            raise ValueError("Parser transaction sizes or stage sample counts incomplete")
        for stage in stages:
            numeric["stage_" + stage + "_mean_ms"] = 1000 * times[stage] / stages[stage]
            numeric["stage_" + stage + "_ms_per_page"] = 1000 * times[stage] / pages
        numeric.update(
            pg_persist_transactions=sizes.total(),
            pg_mean_batch=pages / sizes.total(),
            pg_pool_wait_ms=pool["requests_wait_ms"],
            pg_pool_wait_ms_per_page=pool["requests_wait_ms"] / pages,
            pg_pool_requests=pool["requests_num"],
            pg_pool_queued=pool["requests_queued"],
        )
        prior = {(s["userid"], s["db_queryid"], s["toplevel"]): s for s in a["statements"]}
        stmts = []
        keys = (
            "calls",
            "total_exec_time",
            "wal_records",
            "wal_fpi",
            "wal_bytes",
            "rows",
            "shared_blks_read",
            "shared_blks_hit",
            "shared_blks_written",
            "shared_blk_read_time",
            "shared_blk_write_time",
        )
        for s in b["statements"]:
            before = prior.get(
                (s["userid"], s["db_queryid"], s["toplevel"]), dict.fromkeys(keys, 0)
            )
            row = delta(before, s, keys)
            if row["calls"]:
                stmts.append(dict(sql=s["sql"], queryid=s["db_queryid"], **row))
        stmts.sort(key=lambda s: s["total_exec_time"], reverse=True)
        io = []
        old_io = {(r["backend_type"], r["object"], r["context"]): r for r in a["io"]}
        for row in b["io"]:
            identity = (row["backend_type"], row["object"], row["context"])
            before = old_io[identity]
            if before["stats_reset"] != row["stats_reset"]:
                raise ValueError("pg_stat_io reset during trial")
            keys = (
                "reads",
                "read_time",
                "writes",
                "write_time",
                "extends",
                "extend_time",
                "fsyncs",
                "fsync_time",
            )
            io.append(
                {
                    "backend_type": identity[0],
                    "object": identity[1],
                    "context": identity[2],
                    **{k: row[k] - before[k] if row[k] is not None else None for k in keys},
                }
            )
        save(
            trial.output / "postgres-summary.json",
            dict(
                metrics=numeric,
                database=db,
                wal=wal,
                io=io,
                statement_deltas=stmts,
                relation_bytes=b["relations"],
                index_bytes=b["indexes"],
                parser_sessions=checks,
                active_parser_backend_samples=dict(self.waits),
                stage_calls=stages,
                stage_seconds=times,
                transaction_sizes=sizes,
                parser_pool=pool,
            ),
        )
        return numeric
