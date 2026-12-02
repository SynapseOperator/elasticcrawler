"""PostgreSQL integration tests. Connection settings come from standard PG* variables."""

import hashlib
import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace

import psycopg
import pytest

from elasticcrawler.distributed.contracts import Page, task_id
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.parser import ParseInput, parse_page

URL = "http://site-001.sim/p/0"


def new_run(db):
    run_id = "sql-test-" + uuid.uuid4().hex
    db.create_run(run_id, [URL], {"sites": 1}, hashlib.sha256(b"test-config").hexdigest(), "test")
    db.set_status(run_id, "running")
    return run_id


def fetched(run_id, link="other"):
    body = f'<a href="/{link}">next</a>'.encode()
    page = Page(
        run_id,
        task_id(run_id, URL),
        URL,
        "",
        0,
        0,
        URL,
        URL,
        200,
        "text/html",
        body,
        1,
        0.01,
        None,
        "fetch-alpha",
    )
    parsed = parse_page(ParseInput(URL, URL, 200, page.content_type, body))
    return page, parsed


@pytest.fixture
def db():
    with Storage() as storage:
        storage.migrate()
        yield storage


def test_repeatable_migration_run_identity_and_lifecycle(db):
    # Independent pool connections can concurrently initialize the same migration.
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda _: db.migrate(), range(2)))
    run_id = new_run(db)
    data = db.get_run(run_id)
    replay = db.create_run(run_id, data["seed_urls"], data["config"], data["config_digest"], "test")
    assert replay["status"] == "running" and replay["started_at"] == data["started_at"]
    with pytest.raises(ValueError, match="configuration"):
        db.create_run(run_id, [URL + "/other"], data["config"], data["config_digest"], "test")
    db.set_status(run_id, "completed")
    finished = db.get_run(run_id)["finished_at"]
    db.set_status(run_id, "completed")
    assert db.get_run(run_id)["finished_at"] == finished
    with pytest.raises(ValueError, match="transition"):
        db.set_status(run_id, "running")


def test_page_edges_and_intent_rollback_together(db):
    run_id = new_run(db)
    page, parsed = fetched(run_id)
    with pytest.raises(psycopg.errors.NotNullViolation):
        # Real database rejects an invalid edge after the page and intent inserts.
        db.persist(page, replace(parsed, links=(None,)), "parse-alpha")
    assert db.lookup(run_id, page.task_id) is None
    stats = db.stats(run_id)
    assert stats["outbox"] == stats["pages"] == stats["edges"] == 0
    written = db.persist(page, parsed, "parse-alpha")
    assert written.links == parsed.links
    assert db.pending_count(run_id) == 1
    assert db.stats(run_id)["edges"] == 1
    # Destination need not have a corresponding page.
    assert parsed.links != (URL,)
    db.mark_published(run_id, page.task_id)
    db.mark_published(run_id, page.task_id)
    assert db.pending_count(run_id) == 0


def test_concurrent_competing_observations_select_one_immutable_outcome(db, tmp_path):
    run_id = new_run(db)
    contenders = [fetched(run_id, f"destination-{i}") for i in range(4)]
    barrier = threading.Barrier(len(contenders))

    def submit(i):
        barrier.wait(timeout=10)
        return db.persist(*contenders[i], f"parse-{i}")

    with ThreadPoolExecutor(len(contenders)) as pool:
        results = list(pool.map(submit, range(len(contenders))))
    assert len({v.links for v in results}) == 1
    assert all(not r.failed and not r.published for r in results)
    winning_links = results[0].links
    page, _ = contenders[0]
    assert not db.persist(replace(page, error="http_5xx"), None, "late-failure").failed
    db.mark_published(run_id, page.task_id)
    db.set_status(run_id, "completed")
    db.export(run_id, tmp_path)
    row = json.loads((tmp_path / "pages.jsonl").read_text())
    edge = json.loads((tmp_path / "edges.jsonl").read_text())
    assert edge == {"source_url": URL, "destination_url": winning_links[0]}
    winner = next(parsed for _, parsed in contenders if parsed.links == winning_links)
    assert row["body_sha256"] == winner.body_sha256 and row["body_bytes"] == winner.body_bytes
    assert (tmp_path / "failures.jsonl").read_bytes() == b""
    assert json.loads((tmp_path / "run.json").read_text())["status"] == "completed"
    stats = db.stats(run_id)
    assert stats["edges"] == stats["pages"] == stats["outbox"] == 1
    assert stats["outbox_pending"] == stats["failures"] == 0
    assert stats["parser_tasks"] == {row["parser"]: 1}
    with pytest.raises(FileExistsError):
        db.export(run_id, tmp_path)


def test_outbox_conflict_requires_matching_identity(db):
    page, parsed = fetched(new_run(db))
    db.persist(page, parsed, "first")
    other = URL + "/other"
    for conflicting in (
        replace(page, task_id=task_id(page.run_id, other)),
        replace(page, canonical_url=other),
    ):
        with pytest.raises(ValueError, match="identify different tasks"):
            db.persist(conflicting, parsed, "replay")
    stats = db.stats(page.run_id)
    assert stats["outbox"] == stats["pages"] == stats["edges"] == 1
    assert stats["parser_tasks"] == {"first": 1}


def test_failure_success_mutual_exclusion_and_run_isolation(db):
    first, second = new_run(db), new_run(db)
    page, parsed = fetched(first)
    record = db.persist(replace(page, error="timeout", status=None), None, "p")
    assert record.failed and record.published
    assert db.persist(page, parsed, "p").failed
    other, parsed = fetched(second)
    assert not db.persist(other, parsed, "p2").failed
    assert db.stats(first)["failures"] == 1 and db.stats(first)["pages"] == 0
    assert db.stats(second)["pages"] == 1 and db.stats(second)["failures"] == 0
    assert db.pending_count(first) == 0 and db.pending_count(second) == 1


def test_lost_commit_reply_reads_real_committed_transaction(db, monkeypatch):
    run_id = new_run(db)
    page, parsed = fetched(run_id)
    real = db.pool.connection
    lose_reply = True

    @contextmanager
    def connection():
        nonlocal lose_reply
        with real() as conn:
            yield conn
        # The real connection context successfully committed; hide its acknowledgement once.
        if lose_reply:
            lose_reply = False
            raise psycopg.OperationalError("injected lost COMMIT reply")

    monkeypatch.setattr(db.pool, "connection", connection)
    result = db.persist(page, parsed, "p")
    assert result.links == parsed.links and db.pending_count(run_id) == 1
    assert db.stats(run_id)["pages"] == db.stats(run_id)["edges"] == 1


def test_batch_is_atomic_and_reuses_first_commit_under_reverse_order_replays(db):
    run_id = new_run(db)
    page, parsed = fetched(run_id)
    other_url = URL + "/second"
    other = replace(page, canonical_url=other_url, task_id=task_id(run_id, other_url))
    rows = sorted([(page, parsed), (other, parsed)], key=lambda item: item[0].task_id)
    with pytest.raises(psycopg.errors.NotNullViolation):
        db.persist_batch([rows[0], (rows[1][0], replace(parsed, links=(None,)))], "rolled-back")
    assert db.stats(run_id)["outbox"] == db.stats(run_id)["edges"] == db.stats(run_id)["pages"] == 0
    barrier = threading.Barrier(2, timeout=5)

    def submit(i):
        variant = replace(parsed, links=(URL + f"/winner-{i}",))
        sequence = rows if i else list(reversed(rows))
        barrier.wait()
        return db.persist_batch([(p, variant) for p, _ in [*sequence, sequence[0]]], f"p-{i}")

    with ThreadPoolExecutor(2) as pool:
        a, b = list(pool.map(submit, [0, 1]))
    assert a[0].task_id == rows[1][0].task_id and b[0].task_id == rows[0][0].task_id
    assert a[0] == a[-1] == b[1] and a[1] == b[0] == b[-1]
    assert a[0].links == a[1].links
    stats = db.stats(run_id)
    assert stats["outbox_pending"] == stats["outbox"] == stats["edges"] == stats["pages"] == 2
    assert len(stats["parser_tasks"]) == 1


@pytest.mark.parametrize("commit", [True, False], ids=["reply-lost", "rollback-with-prior-winner"])
def test_indeterminate_batch_confirms_every_identity(db, monkeypatch, commit):
    run_id = new_run(db)
    page, parsed = fetched(run_id)
    url = URL + "/second"
    other = replace(page, canonical_url=url, task_id=task_id(run_id, url))
    rows = [(page, parsed), (other, parsed)]
    db.persist(page, parsed, "prior")
    connect = db.pool.connection
    injected = False

    @contextmanager
    def connection():
        nonlocal injected
        first = not injected
        injected = True
        with connect() as conn:
            yield conn
            if first and not commit:
                raise psycopg.OperationalError("interrupted before commit")
        if first:
            raise psycopg.OperationalError("lost commit reply")

    monkeypatch.setattr(db.pool, "connection", connection)
    if commit:
        assert [r.task_id for r in db.persist_batch(rows, "p")] == [page.task_id, other.task_id]
        assert db.stats(run_id)["pages"] == 2
    else:
        with pytest.raises(psycopg.OperationalError, match="interrupted before commit"):
            db.persist_batch(rows, "p")
        assert db.stats(run_id)["pages"] == 1 and db.lookup(run_id, other.task_id) is None
