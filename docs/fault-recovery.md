# Automatic Worker recovery

Create a fresh 64-partition run with `run-create --automatic-recovery` to enable recovery. The run digest includes this choice. Existing P2 and P3 runs retain their original delivery protocols and can still be exported. Use P1 for the single-process baseline.

## Failure model

An execution can stop, pause for longer than its authority, lose a reply, or resume late. Redis retains the run and its consumer groups, PostgreSQL retains committed transactions, and the self-hosted SimWeb remains available. Progress requires an eventual healthy Fetcher, Parser and Coordinator and a period long enough to finish work. All Workers of one role may disappear temporarily. A Coordinator can be started again for the same run. These guarantees assume that both shared stores retain their authoritative state.

## Delivery and recovery

```mermaid
sequenceDiagram
    participant O as Original worker
    participant R as Redis
    participant N as Healthy worker
    participant D as PostgreSQL
    O->>R: Read and bind delivery
    Note over O: Stops or pauses
    N->>R: Inspect a bounded page of pending deliveries
    R->>R: Check old grant, new authority, stream and task state
    R-->>N: Claimed entry and replacement delivery binding
    alt Frontier
        N->>N: Issue a fresh HTTP GET
        N->>R: Publish Pages and acknowledge the original Frontier entry
    else Pages
        N->>D: Read the committed decision or parse and commit
        D-->>N: Immutable outcome and discoveries
        N->>R: Admit children under current Pages authority
        N->>D: Mark fully published outbox
        N->>R: Finish once and acknowledge Pages
    end
    O->>R: Submit using the old grant
    R-->>O: Reject stale authority or report a previously completed task
```

A Frontier grant identifies its source stream, entry ID, partition, depth, session and original lease token. The current partition owner looks for obsolete pending deliveries in the active BFS layer. Acquisition uses Redis time and the same authority as normal reads. Reacquiring a partition grants a larger token. Its holder must reclaim the message and obtain a fresh response. An HTTP request already received by SimWeb can be repeated after worker loss.

Each Fetcher scan visits up to four leased partitions and inspects at most 32 pending entries per stream. It continues beyond previously inspected IDs and rotates the first partition. The scheduler excludes its locally in-flight entries, so a lost read reply can be recovered by the same session. After a recovery batch it gives fresh work a turn. The Parser alternates fresh and recovery work and revisits its own pending entries only after settling its local batch. A malformed delivery preserves the pending input and records an error that blocks successful closure.

A Parser uses a fresh session. Its heartbeat remains active during executor work and database I/O. Redis associates each delivered Pages entry with its Parser session and delivery attempt. The shared stream has one consumer group. A long SQL transaction or a slowly parsed page can remain pending on a live session. Elapsed idle time alone does not authorize transfer. Redis supports bounded pending-entry scans with an exclusive lower bound and explicit transfer of selected entries. [XPENDING](https://redis.io/docs/latest/commands/xpending/) · [XCLAIM](https://redis.io/docs/latest/commands/xclaim/)

SQL may receive concurrent work from an old and a new Parser. The first committed outcome owns the page, edges and outbox for the stable task identity. On replay the Parser reads that outcome. Publishing all children may repeat exact admissions; the single atomic finish transition accounts for the parent only once. A paused worker may have completed physical parsing or SQL work. Terminal rows, edges, and logical work counts have independent uniqueness and authorization checks.

The Coordinator inspects bounded batches of aged unpublished outbox rows. A committed pending intent must still have its Pages stream entry, pending entry, delivery binding and corresponding task state. An intent may become published during inspection, so the Coordinator re-reads SQL before recording an orphan diagnostic and closing the run with an error. The healthy Parser that receives the recovered delivery publishes the outbox.

## Backpressure, layers and termination

Normal reads and recovery share the Fetcher's HTTP concurrency and the Parser's prefetch budget. The Pages high-water mark pauses further Fetcher reads. The low-water mark resumes them after Parsers reduce the backlog. Previously issued Fetcher work may still publish. The added backlog during that interval is bounded by outstanding Fetcher slots, including draining owners that can still publish. A transfer or process failure can leave additional pending work for a later owner. Heartbeats and Parser recovery continue during backpressure.

All partitions share an active BFS depth. Redis validates the layer counters, registered streams and consumer groups before advancing. Final closure additionally requires sealed external input, zero outstanding work, empty pending lists, zero undelivered work and Pages backlog, no outstanding or recovering delivery bindings, and agreement with SQL outcomes and published outbox. Idle sessions and leases can remain live at closure. If every Parser disappears while work remains, observers can see the wait and a later Parser can resume it. A restarted Coordinator resumes from Redis and synchronizes a previously committed Redis terminal status into SQL.

## Measurements

The run directory contains PostgreSQL exports and independent page and edge reconciliation. `progress.jsonl` records sampled group lag, PEL, outstanding logical work, Pages backlog, unpublished SQL intents, active members and Redis time. Redis claim and completion events identify individual source entries and work sessions. Compare times from the same Redis server. Record detection, new authorization, first recovered completion and final tracked completion separately.

For fault trials set `EC_OBSERVE_RUN` on a dedicated SimWeb instance before starting Workers. A loopback request to `/__observations` returns the run label, arrival counts, distinct original page targets and duplicate arrivals. The observer counts valid virtual-host GETs before sending a response, including requests whose connections subsequently close. It excludes health checks and its own reads. Request headers distinguish original page, redirect and retry sends in recovery mode. The observer keeps one set entry per distinct page target and takes a short lock per arrival. A fresh SimWeb process starts a new interval. Never infer missing physical requests from the final SQL row count or the last metrics checkpoint of a killed Worker.

## Reproduce a fault trial

Activate the project environment and start Docker. Choose a dedicated Compose project with a name beginning with `elasticcrawler-p4-` and a fresh run ID for each trial. The runner checks project, role, container identity and run environment before signalling a process. It selects a loopback SimWeb port. A killed worker stays stopped. Raw fault data is stored in `artifacts/p4/<run-id>/` and SQL exports in `artifacts/runs/<run-id>/`.

```sh
python scripts/p4.py --project elasticcrawler-p4-demo --scenario fetcher-kill --profile configs/small.toml --fetchers 2 --parsers 2
python scripts/p4.py --project elasticcrawler-p4-demo --scenario outbox --stage partial_admit --profile configs/small.toml
python scripts/p4.py --project elasticcrawler-p4-demo --scenario consecutive --profile configs/rebalance.toml --seed 731 --after 50
python scripts/p4.py --project elasticcrawler-p4-demo --scenario formal --profile configs/formal.toml --fetchers 4 --parsers 4 --after 12000
```

The `parser-kill`, `fetcher-pause`, `parser-pause`, `backpressure` and `coordinator` scenarios use the same interface. Set `--target` for a named Worker in a single-worker fault trial or leave selection to the seeded experiment. The Outbox stages are `before_sql`, `after_sql`, `partial_admit` and `after_mark`. The in-process regression suite also stops independent Parsers immediately after read, after admitting all children and after Redis finish. A one-shot gate synchronizes the fault with the selected operation.

Read `faults.json` for the frozen PEL and session, `recovery.json` for its successor, `physical-http.json` for arrivals, and `result.json` for the final cross-check. A claim matches the role, stream, entry, stable task and old session. A valid recovery also requires a successor's matching completion and grant. A Coordinator restart uses the existing Redis and SQL run. `run-wait` can also be restarted manually with the original run ID.

The runner records pre-fault and post-recovery throughput in five-second windows and a separate rate during the recovery interval. A short or empty sampling window has no measured rate. These are single functional trials; repeated throughput experiments are planned for P7.

## Acceptance observations

On the 2,400-page corpus, a Fetcher kill left eight pending entries. The successors completed the last of these 16.626 seconds after fault injection. The exported 2,400 pages and 48,002 edges matched the independent oracle. In the partial-publication trial, the killed Parser had already committed its page and four edges and admitted one destination. The replacement replayed the stored edges, finished the outbox and produced an exact SQL export. A separate Coordinator replacement resumed with 885 outstanding tasks and preserved assignment generation 1.

The backpressure trial used high and low thresholds of 64 and 32. Redis transition events captured individual Fetchers pausing at backlogs of 66, 67 and 70 while requests were already in flight. The resumed Parsers reduced the backlog and Fetchers resumed reading Frontier entries at or below the low threshold. Periodic backlog samples can miss these brief crossings.

The formal run started four Fetchers and four Parsers across 64 partitions. One Fetcher and one Parser were killed with two Frontier and eight Pages entries pending, respectively. Surviving Workers finished those entries within 15.394 and 10.072 seconds of their respective fault injections. The same run finished in 520.60 seconds (307.34 pages/s). All 160,000 pages, their lengths and SHA-256 digests, and all 3,200,474 directed edges matched the independent oracle. The receiver counted 160,001 page requests and 261 robots requests, including one repeated page request. Both pending lists, all delivery bindings, outstanding tasks and unpublished outbox rows were empty at closure.
