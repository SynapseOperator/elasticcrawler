# Shared stores and the worker-failure boundary

ElasticCrawler recovers computation from the surviving Redis and PostgreSQL state. Losing a Fetcher after its GET leaves a pending Frontier delivery. Losing a Parser after COMMIT leaves a pending Pages delivery and a durable outbox. In both cases the successor can decide what has already happened. Losing part of an acknowledged store history removes the information on which that decision depends. [Implemented failure model](fault-recovery.md) · [Correctness assumptions](correctness.md)

## Why keep one Redis and one PostgreSQL

One Redis authority gives each run a serial order for exact admission, lease epochs, reads, publications, ACKs and outstanding counts. One PostgreSQL primary applies unique keys and foreign keys within a transaction, so independently replaying Parsers converge on a page, its source edges and its publication intent. An operator can inspect both outcomes by stable run and task identities.

This topology keeps the compute-node recovery mechanism small enough to audit in a course project. It also holds storage topology fixed while E3 varies Worker counts and E4 interrupts a Worker. A local durable volume helps preserve history when a container restarts. A failed host, damaged disk or rolled-back primary belongs to a different failure domain. Moving another compute process to a second machine would still leave the stores as shared failure domains.

## Redis Sentinel

Sentinel monitors the primary, distinguishes a local suspicion from agreement that the primary is unavailable, authorizes failover through a majority, promotes a suitable replica and advertises the new primary. Quorum for declaring the primary unavailable and votes authorizing the failover serve different purposes. Clients must discover the new authority and reconnect. Redis replication is asynchronous, and a promoted replica can lack writes that clients already observed as successful. [Redis Sentinel documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)

Consider a Redis primary that granted partition token 42 after token 41, bound a PEL entry, and acknowledged publication to Pages. Promotion of a replica behind those operations could roll the high-water mark back to 41. A subsequent local increment could reissue 42, and previously acknowledged stage or admission changes could be missing. Rollback across a *sequence* of complete Redis operations is sufficient for this problem. The argument does not rely on partially applying a single Lua operation.

Rollback can disagree with SQL in either direction. A durable outbox might already be marked published while a child admission disappears from the promoted Redis history. Conversely, a Frontier or Pages task can reappear after SQL recorded its result. Exact SQL keys allow some repeated writes to converge, but they cannot repair a missing child with no remaining publication path. PEL consumers, group progress, task counters and lease bindings all need a common history.

A future design would have to fence the former primary and all clients using it, preserve an authority epoch across promotions, include that epoch in every protected delivery, and ensure that newly acknowledged writes meet the chosen loss budget. It would also need to pause admission and closure while reconciling Streams, PELs, task states, SQL decisions and published intents. Sentinel's configuration epoch describes Sentinel's failover history. Application Lua scripts do not currently use it as a durable delivery epoch. These are design requirements for a separate failure model.

## PostgreSQL standbys and promotion

An asynchronous streaming standby may be promoted before it has received or persisted a recently acknowledged transaction. Consider a task whose source result, edges and outbox were committed, children admitted in Redis, and Pages ACKed. All three SQL records can disappear together on a lagging promoted primary, leaving a terminal Redis identity with no durable result and no pending Pages delivery. Atomic SQL rollback to an earlier consistent point still breaks the cross-store ordering on which worker recovery depends. [PostgreSQL 17 standby operation](https://www.postgresql.org/docs/17/warm-standby.html)

With an eligible synchronous standby configured, `synchronous_commit=on` can wait for remote WAL flush in addition to local durability. `remote_write` acknowledges the standby operating system write, and `remote_apply` waits for replay. Their latency, durability and read-visibility guarantees differ. Waiting for a sufficient set of standbys can delay or block commits when acknowledgements cannot be obtained. With no configured synchronous standby, local `on` alone provides no remote-copy guarantee. The P7.1 `off` treatment relaxes even local acknowledgment durability for its isolated experiment. It cannot establish equivalence after a storage crash. [PostgreSQL synchronous replication](https://www.postgresql.org/docs/17/warm-standby.html#SYNCHRONOUS-REPLICATION) · [Asynchronous commit](https://www.postgresql.org/docs/17/wal-async-commit.html)

A replication design needs a specified commit quorum, an eligible promotion policy, old-primary fencing, client reconnection and a consistent WAL position for recovery. It must recheck the correspondence between each Redis terminal task and a committed SQL decision, plus the discovery paths represented by SQL edges and outbox marks. Promoting a SQL replica by itself cannot recreate bytes already acknowledged and discarded by another store. Recovery would need durable replay sources or a specified repair procedure with complete independent scoring.

## Other choices that affect the argument

| Implemented choice | Alternative | Effect on evidence or correctness |
| --- | --- | --- |
| Redis exact membership in production | Bloom membership | False positives suppress first admission. E7 measures this separately. Probabilistic membership changes the reachable-graph and accounting argument. |
| Per-page durable result and publication intent | One transaction for several results | Batching can change commit frequency, queueing delay and replay cost. Every member of a batch still needs an immutable identity, complete source edges and committed outbox before its Redis handoff. |
| One fixed Host partition map per run with fenced leases | Shared unconstrained fetching | Scaling changes who holds a partition. Checking the original delivery grant preserves ownership as old HTTP futures return. Load balance depends on the work assigned to each Host. |
| Redis PEL and live grants for recovery | Claiming solely by idle time | Idle time alone cannot distinguish a healthy slow task from a lost Worker. The implemented handoff checks authority and original delivery. |
| Global BFS with sealed seeds | Immediately consuming every newly discovered URL | The layer barrier gives shortest hop depths and a stable quiescence condition. Unrestricted concurrent consumption needs a different depth/termination argument. |

The repository has implemented and tested compute recovery against one Redis history and one PostgreSQL history. Sentinel promotion, SQL promotion and coordinated cross-store repair remain design alternatives without acceptance evidence here.
