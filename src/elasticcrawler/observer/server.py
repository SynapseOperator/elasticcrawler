"""Cached read-only HTTP API, Prometheus exposition and the operations console."""

import asyncio
import os
from collections import OrderedDict
from pathlib import Path
from time import monotonic, time

import psycopg
from aiohttp import web

from .database import DatabaseSource, reconciliation
from .sampling import RUN_ID, Sampler

STATIC = Path(__file__).with_name("static")
SECTIONS = {"summary", "workers", "partitions", "leases", "queues", "events", "results"}


def number(query, key, default, low, high):
    text = query.get(key, str(default))
    if not text.isascii() or not text.isdecimal() or len(text) > 15 or not low <= int(text) <= high:
        raise web.HTTPBadRequest(text=f"invalid {key}")
    return int(text)


def event_key(row):
    stamp, seq = map(int, row["event_id"].split("-"))
    role = {"postgres": 0, "ownership_events": 1, "recovery_events": 2}[row["stream_source"]]
    return row["at_ms"], role, stamp, seq


def events_page(snapshot, query):
    allowed = {"limit", "cursor", "kind", "worker", "partition", "from_ms", "to_ms"}
    if set(query) - allowed:
        raise web.HTTPBadRequest(text="unknown event filter")
    limit = number(query, "limit", 50, 1, 100)
    lower = number(query, "from_ms", 0, 0, 10**14)
    upper = number(query, "to_ms", 10**14, 0, 10**14)
    if lower > upper:
        raise web.HTTPBadRequest(text="invalid time range")
    p = number(query, "partition", 0, 0, 2047) if "partition" in query else None
    if any(len(query.get(k, "")) > 160 for k in ("worker", "kind")):
        raise web.HTTPBadRequest(text="invalid event filter")
    cursor = None
    if "cursor" in query:
        parts = query["cursor"].split(".")
        if len(parts) != 4 or any(
            not x.isascii() or not x.isdecimal() or len(x) > 16 for x in parts
        ):
            raise web.HTTPBadRequest(text="invalid event cursor")
        cursor = tuple(map(int, parts))
    worker = query.get("worker")
    rows = [
        e
        for e in snapshot.get("events", [])
        if lower <= e["at_ms"] <= upper
        and (p is None or p == e.get("partition"))
        and (not query.get("kind") or e["kind"] == query["kind"])
        and (
            not worker
            or worker
            in (
                e.get("node"),
                e.get("session"),
                e.get("from_session"),
                e.get("from_node"),
                e.get("to_node"),
            )
        )
        and (not cursor or event_key(e) < cursor)
    ]
    rows.sort(key=event_key, reverse=True)
    return {
        "run_id": snapshot["run_id"],
        "sources": snapshot["sources"],
        "items": rows[:limit],
        "next_cursor": ".".join(map(str, event_key(rows[limit - 1])))
        if len(rows) > limit
        else None,
        "window_limit": 512,
    }


def application(sampler: Sampler | None = None):
    from .metrics import render

    sampler = sampler or Sampler.environment()
    app = web.Application()

    async def collect(_app):
        await sampler.start()
        yield
        await sampler.close()

    app.cleanup_ctx.append(collect)
    history_cache = OrderedDict()
    slots = asyncio.Semaphore(3)
    grafana_url = os.getenv("EC_GRAFANA_URL", "http://127.0.0.1:3000")

    async def sql(fn, *args):
        try:
            async with asyncio.timeout(12), slots:
                return await asyncio.to_thread(fn, *args)
        except (psycopg.Error, TimeoutError) as exc:
            raise web.HTTPServiceUnavailable(text="PostgreSQL query unavailable") from exc

    async def health(request):
        sources = sampler.sources()
        ready = all(sources[name]["state"] in {"ok", "absent"} for name in ("redis", "postgres"))
        return web.json_response(
            {"alive": True, "ready": ready, "sources": sources},
            status=503 if request.path == "/readyz" and not ready else 200,
        )

    async def metrics(request):
        return web.Response(
            body=render(sampler.snapshot()),
            headers={"Content-Type": "text/plain;version=0.0.4; charset=utf-8"},
        )

    async def runs(request):
        if set(request.query) - {"offset", "limit"}:
            raise web.HTTPBadRequest(text="unknown history parameter")
        offset = number(request.query, "offset", 0, 0, 100000)
        limit = number(request.query, "limit", 50, 1, 100)
        if offset + limit <= 100 and "postgres" in sampler.data:
            rows = sampler.history[offset : offset + limit + 1]
        else:
            rows = await sql(sampler.db.history, offset, limit + 1)
        return web.json_response(
            {
                "active_run_id": sampler.run_id,
                "items": rows[:limit],
                "next_offset": offset + limit if len(rows) > limit else None,
                "sources": sampler.sources(),
                "grafana_url": grafana_url,
            }
        )

    async def detail(request):
        run_id = request.match_info["run_id"]
        section = request.match_info.get("section")
        if not RUN_ID.fullmatch(run_id):
            raise web.HTTPBadRequest(text="invalid run ID")
        if section and section not in SECTIONS:
            raise web.HTTPNotFound()
        if section != "events" and request.query:
            raise web.HTTPBadRequest(text="unknown parameter")
        if run_id == sampler.run_id:
            snap = sampler.snapshot()
            if not snap.get("run") and not snap.get("summary"):
                if (
                    snap["sources"]["postgres"]["state"] == "absent"
                    and snap["sources"]["redis"]["state"] == "absent"
                ):
                    raise web.HTTPNotFound(text="unknown run")
                raise web.HTTPServiceUnavailable(text="awaiting authoritative run data")
        else:
            saved = history_cache.get(run_id)
            if saved is None or monotonic() - saved[0] > 60:

                def load():
                    historically = DatabaseSource(run_id, sampler.db.conninfo).read()
                    row = historically["run"]
                    if not row:
                        return None
                    return {
                        "run_id": run_id,
                        "run": row,
                        "summary": {
                            "status": row["status"],
                            "target_pages": row["config"]["profile"].get("pages"),
                        },
                        "sources": {
                            "postgres": {"state": "ok", "sampled_at": time()},
                            "redis": {"state": "unavailable", "sampled_at": None},
                            "simweb": {"state": "unavailable", "sampled_at": None},
                        },
                        "postgres": historically["postgres"],
                        "results": {"reconciliation": reconciliation(sampler.root, run_id)},
                        "events": [],
                        "workers": [],
                        "partitions": [],
                    }

                snap = await sql(load)
                if snap is None:
                    raise web.HTTPNotFound(text="unknown run")
                history_cache[run_id] = monotonic(), snap
                history_cache.move_to_end(run_id)
                if len(history_cache) > 32:
                    history_cache.popitem(last=False)
            else:
                snap = saved[1]
        if section == "events":
            return web.json_response(events_page(snap, request.query))
        if section:
            return web.json_response(
                {
                    "run_id": run_id,
                    "sources": snap["sources"],
                    section: snap.get("partitions" if section == "leases" else section),
                }
            )
        return web.json_response(snap)

    async def asset(request):
        name = request.match_info.get("name", "index.html")
        if name not in {"index.html", "style.css", "app.js"}:
            raise web.HTTPNotFound()
        return web.FileResponse(
            STATIC / name,
            headers={"Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"},
        )

    app.router.add_get("/healthz", health)
    app.router.add_get("/readyz", health)
    app.router.add_get("/metrics", metrics)
    app.router.add_get("/api/runs", runs)
    app.router.add_get("/api/runs/{run_id}", detail)
    app.router.add_get("/api/runs/{run_id}/{section}", detail)
    app.router.add_get("/", asset)
    app.router.add_get("/static/{name}", asset)
    return app
