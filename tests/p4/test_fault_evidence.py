"""A recovery claim must be linked to the exact authority and completion it proves."""

import pytest

from scripts.p4_evidence import recovery_report


@pytest.mark.parametrize(
    "damage", ["none", "wrong stream", "wrong completer", "missing grant", "wrong token"]
)
def test_recovery_trace_requires_exact_authority(damage):
    source = {"stream": "r:frontier:2:0", "partition": 2, "task_id": "task", "mid": "10-0"}
    fault = dict(
        at_ms=10, role="fetcher", session="lost", held=[source], leases={"2": {"token": 4}}
    )
    event = dict(source, role="fetcher", session="next", node="B", token=5)
    claim = dict(event, kind="claim", from_session="lost", old_token=4, at_ms=30)
    finish = dict(event, kind="recovered", at_ms=40)
    grants = [dict(event, kind="acquired", at_ms=20)]
    if damage == "wrong stream":
        claim["stream"] = "r:frontier:2:1"
    if damage == "wrong completer":
        finish["session"] = "lost"
    if damage == "missing grant":
        grants.clear()
    if damage == "wrong token":
        finish["token"] = 4
    if damage == "none":
        [row] = recovery_report([fault], [claim, finish], grants, [])
        assert row["recoveries"] == 1 and row["takeover_ms"] == 10 and row["drain_ms"] == 30
    else:
        with pytest.raises(ValueError, match="unproven"):
            recovery_report([fault], [claim, finish], grants, [])
