# Model-checking the Fetcher handoff

One undecided question after a lease expires is whether an HTTP response already held by the old process can still move a Frontier task to Pages. The model lets the process keep that response across time ticks, pauses, assignment changes, lease releases and reacquisitions. The check concerns the instant Redis commits the publication. Previously authorized Pages stay usable after a later change of owner.

## Reproduce

Use Java 21 and Python 3.12. The driver verifies the JAR's SHA-256, runs a single TLC worker and writes a raw log per configuration. Choose a new output directory for each invocation. The release asset is about 2.2 MiB and stays outside Git. [TLA+ Tools v1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4)

```powershell
New-Item -ItemType Directory -Force artifacts/p7-1/formal | Out-Null
curl.exe --fail --location https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar -o artifacts/p7-1/formal/tla2tools-1.7.4.jar
python formal/lease-fencing/check.py --jar artifacts/p7-1/formal/tla2tools-1.7.4.jar --output artifacts/p7-1/formal/reproduction
```

The equivalent command for one configuration, from this directory, is:

```sh
java -Xmx512m -XX:+UseSerialGC -cp <jar> tlc2.TLC -workers 1 -fp 0 -seed 71001 -metadir <scratch> -config Safety.cfg LeaseFencing.tla
```

## State and boundaries

Two distinct, already registered sessions compete for one partition. Each task represents a fixed run, stream and entry identity. The initial Frontier contains all modeled tasks. Each belongs to one of three stages. An unacknowledged Frontier message has both a PEL consumer and a delivery token. Each session can keep one completed response per task. Receiving bytes does not consume the message. Only an accepted publish changes the stage and drops its pending delivery. An abstract Parser then finishes the task.

One clock tick is one unit of Redis time. Membership lasts two units, leases last one. A member can heartbeat. A valid holder can renew, release, or be paused independently of the clock. Each new grant increments the persistent partition epoch. Other sessions can become the desired owner before the old lease expires. Reads and claims require current, desired ownership. Publication of already-owned work needs a valid lease and matching delivery. The model allows a still-valid undesired owner to renew without the implementation's drain deadline, conservatively expanding the time in which it can try to publish.

Each ordinary publication uses the token captured by its response. A separately modeled protocol probe tries the current token on an old response **before redelivery**. The delivery binding must reject that probe even when the PEL consumer name is unchanged. After redelivery the actual Worker's immutable per-request context prevents retagging. The model trusts this Worker contract. After a valid redelivery, Redis cannot authenticate where a malicious client obtained arbitrary response bytes. [Fetcher implementation](../../src/elasticcrawler/distributed/partition_worker.py) · [Server-side transition](../../src/elasticcrawler/distributed/state.lua)

The maximum epoch is 2. The single-task instance permits clocks 0 through 2. The two-task instance permits clocks 0 through 1 and exercises interleaved finishes under two grants. A bound disables further increments at the maximum. Time only advances. A backward jump of the Redis wall clock across a previously reached deadline could revalidate an unmarked, unreplaced grant in the implementation and lies outside this model. Pausing, recovery, reading, publishing and finishing stay available within the bounds. There is no state constraint filtering invalid outcomes. Each action that publishes saves whether an invalid lease or a retagged response was accepted. Separate action properties check that issued epochs never decrease and that fresh grants increase them. The other invariants cover mutually exclusive unexpired leases, the PEL/binding relationship, exactly one successful finish per terminal task, and conservation of outstanding work.

## Measured checks

The checked artifact used OpenJDK 21.0.13 and TLC 2.19 from the fixed release. The last two columns in the table are TLC counts. Generated states include repeated successors. The first two searches exhausted the queue. The last three stopped at the first witness, so their counts do not describe a complete state space. [Machine-readable output](checked.json)

| Configuration | Outcome | Generated | Distinct |
| --- | --- | ---: | ---: |
| Safety | All properties held, exit 0 | 140,290 | 30,016 |
| TwoTasks | All properties held, exit 0 | 685,162 | 122,168 |
| BrokenLease | Stale authority published, exit 12 | 1,246 | 488 |
| BrokenBinding | Old response relabeled, exit 12 | 2,929 | 1,060 |
| RecoveryWitness | Paused owner's task reached Done on its successor, exit 12 | 46,914 | 12,597 |

**BrokenLease.** A acquired token 1 and read the task. Time reached the lease deadline before the response was processed. With the current-authority check omitted, A could publish and acknowledge using its unchanged PEL ownership and binding. TLC violated `AuthorizedPublications` in state 6.

**BrokenBinding.** A retained the PEL after its token 1 expired. With membership still valid, A acquired token 2. The response corresponded to delivery 1. The challenge supplied 2 before any `XCLAIM`. Keeping the current-lease and PEL-owner checks while removing the original-token check admitted the stale response. TLC violated `OriginalResponse` in state 7.

**Reachability.** The correct model also checks the deliberately false predicate `NoRecoveredFinish` in a separate invocation. A had a response and was paused when B reclaimed the pending delivery under its higher token. B obtained its own response and finished. TLC reached the witness in state 12. Exit 12 is expected only when the named predicate fails. The driver rejects an unrelated violation or a tool failure.

The model abstracts SQL, Parser grants, discovery, BFS, network packets and storage durability. Fixed sessions model distinct process incarnations. TLC checks finite safety and one possibility of recovery. These checks do not establish a refinement mapping from Python/Lua, or eventual progress for every infinite execution. TLC's fingerprint-based state representation also has a small collision probability. The implementation-level argument states the extra assumptions. [Protocol argument](../../docs/correctness.md)
