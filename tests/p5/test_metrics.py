from prometheus_client.parser import text_string_to_metric_families

from elasticcrawler.observer.metrics import render


def scrape(snapshot):
    return [
        sample
        for family in text_string_to_metric_families(render(snapshot).decode())
        for sample in family.samples
    ]


def values(samples, name, **labels):
    return [
        sample.value
        for sample in samples
        if sample.name == "elasticcrawler_" + name
        and all(sample.labels.get(k) == v for k, v in labels.items())
    ]


def test_counters_scope_and_group_semantics():
    snapshot = {
        "run_id": "a",
        "sources": {"redis": {"state": "ok"}},
        "summary": {"succeeded": 17, "outstanding": 5, "status": "running"},
        "queues": {"pages": {"length": 260, "lag": 3, "pending": 2, "backlog": 6}},
    }
    samples = scrape(snapshot)
    assert values(samples, "run_succeeded_tasks_total", run_id="a") == [17]
    assert values(samples, "stream_entries", stage="pages") == [260]
    assert values(samples, "stream_lag", stage="pages") == [3]
    assert values(samples, "stream_pending", stage="pages") == [2]
    assert values(samples, "pages_delivery_work") == [5]
    assert values(samples, "pages_backlog") == [6]
    assert values(samples, "run_status", status="running") == [1]
    snapshot.update(run_id="b", summary={"succeeded": 0, "status": "running"})
    samples = scrape(snapshot)
    assert values(samples, "run_succeeded_tasks_total", run_id="a") == []
    assert values(samples, "run_succeeded_tasks_total", run_id="b") == [0]


def test_unknown_lag_and_lost_source_do_not_become_zero():
    snapshot = {
        "run_id": "a",
        "sources": {"redis": {"state": "ok"}, "postgres": {"state": "stale"}},
        "summary": {"succeeded": 0},
        "queues": {"pages": {"lag": None, "pending": 0}},
        "postgres": {"outbox_pending": 12},
    }
    samples = scrape(snapshot)
    assert values(samples, "stream_pending", stage="pages") == [0]
    assert values(samples, "stream_lag") == values(samples, "pages_delivery_work") == []
    assert values(samples, "outbox_pending") == []
    snapshot["sources"]["redis"].update(state="stale", sampled_at=100, failures=1)
    samples = scrape(snapshot)
    assert values(samples, "run_succeeded_tasks_total") == []
    assert values(samples, "source_last_success_timestamp_seconds", source="redis") == [100]
    assert values(samples, "source_collection_errors_total", source="redis") == [1]
    assert values(samples, "source_state", source="redis", state="stale") == [1]


def test_authority_and_process_checkpoints_stay_separate_and_bounded():
    workers = [
        {
            "role": "fetcher",
            "status": "ACTIVE",
            "node": f"node-{n}",
            "session": f"private-{n}",
            "metrics": {
                "completed": n,
                "peak_parent_rss_bytes": 2000,
                "http_seconds": 2,
                "http_requests": 4,
            },
        }
        for n in range(30)
    ]
    workers.append(
        {"role": "fetcher", "status": "EXPIRED", "node": "dead", "metrics": {"completed": 9999}}
    )
    snap = {
        "run_id": "a",
        "sources": {"redis": {"state": "ok"}},
        "summary": {"succeeded": 8, "partition_count": 64, "automatic_recovery": True},
        "workers": workers,
        "recovery": {"caught_up": False, "counters": {"fetcher": {"claim": 256}}},
    }
    samples = scrape(snap)
    assert values(samples, "worker_members", state="expired", role="fetcher") == [1]
    assert values(samples, "worker_completed_tasks", rank="1") == [29]
    assert len(values(samples, "worker_completed_tasks")) == 16
    assert values(samples, "worker_mean_duration_seconds", rank="1", stage="http") == [0.5]
    assert values(samples, "run_succeeded_tasks_total") == [8]
    assert values(samples, "recovery_events_total") == []
    assert all(
        not set(sample.labels) & {"node", "session", "task_id", "url", "token", "mid"}
        for sample in samples
    )


def test_lease_recovery_and_receiver_scope():
    snap = {
        "run_id": "one",
        "sources": {"simweb": {"state": "ok"}, "redis": {"state": "ok"}},
        "summary": {"partition_count": 64, "automatic_recovery": True},
        "partitions": [
            {
                "partition": 0,
                "desired": "B",
                "owner": "A",
                "valid": True,
                "ttl_seconds": 8,
                "outstanding": 1,
            },
            {
                "partition": 1,
                "desired": "A",
                "owner": None,
                "valid": False,
                "ttl_seconds": None,
                "outstanding": 2,
            },
        ],
        "ownership": {"counters": {"rejected_publish": 3, "rejected_validate": 2}},
        "recovery": {"caught_up": True, "counters": {"fetcher": {"claim": 2, "recovered": 1}}},
        "simweb": {"run_id": "other", "page_requests": 5, "duplicate_page_requests": 1},
    }
    samples = scrape(snap)
    assert values(samples, "valid_leases") == [1]
    assert values(samples, "handoff_partitions") == [2]
    assert values(samples, "lease_ttl_seconds", partition="1") == []
    assert values(samples, "fetcher_denials_total") == [5]
    assert values(samples, "recovery_events_total", role="fetcher", kind="claim") == [2]
    assert values(samples, "simweb_requests_total") == []
    snap["simweb"]["run_id"] = "one"
    assert values(scrape(snap), "simweb_requests_total", kind="page") == [5]


def test_legacy_runs_only_expose_membership_supported_by_their_protocol():
    s = {
        "run_id": "legacy",
        "sources": {"redis": {"state": "ok"}},
        "summary": {"partition_count": 1},
        "recovery": {"caught_up": True},
        "ownership": {"counters": {}},
    }
    assert values(scrape(s), "worker_members") == []
    s["summary"]["partition_count"] = 64
    samples = scrape(s)
    assert values(samples, "worker_members", role="fetcher", state="active") == [0]
    assert values(samples, "worker_members", role="parser") == []
    assert values(samples, "recovery_events_total") == []
    s["summary"]["automatic_recovery"] = True
    samples = scrape(s)
    assert values(samples, "recovery_events_total", role="fetcher", kind="expired") == []
    assert values(samples, "ownership_events_total", kind="expired") == [0]
