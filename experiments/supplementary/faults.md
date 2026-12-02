# Worker and network fault measurements

Run the supplementary scheduler from the repository root. Each attempt gets its own Compose project, Redis state, database, SimWeb endpoint and output directory.

```sh
python scripts/p7_supplementary.py run --study S4Pause
python scripts/p7_supplementary.py run --study S4Kill
python scripts/p7_supplementary.py run --study Net
python scripts/p7_supplementary.py run --study Partition
```

## Injection and recovery

The controller arms a single gate after 20% of the fixture pages succeed. The first matching delivery selects its session. The observer seeks four real pending entries for up to three seconds and records the complete batch present when the fault takes effect. For a kill, a brief Docker pause fixes the PEL snapshot before SIGKILL. For a Fetcher pause or Redis partition, the gate preserves one actual successful HTTP response, original stream entry, session and fencing token in a run-scoped experimental hash. This capture happens before the authorized publication. The seed, pages and outlinks come from the ordinary crawler.

The pre-injection Redis clock and first observation after suspension or installation of the network rule bound the onset. A kill also records the time at which Docker has finished sending SIGKILL. The observer reads the original delivery bindings and PEL entries from Redis. After handoff, every original task must have a matching claim and recovered event. For Fetchers the acquire event and successor token must match. For Parsers the claimed epoch must be the original delivery count plus one.

The controlled probe invokes the normal partition read, renew and publish APIs from a healthy peer using the retained original session, grant and HTTP response. Frontier acknowledgement occurs within publish. The observer runs the probe once while the old Worker is suspended or isolated, then again after connectivity or execution resumes and the old process exits, while the crawl is still active. Server event IDs identify the probe requests. Other denial events from that session are counted separately, including denials on cleanup if a Worker has lost its grant.

## Private network apparatus

Linux Docker must support network namespaces, `sch_netem`, and container-local packet filtering. A pinned [netshoot image](https://github.com/nicolaka/netshoot/pkgs/container/netshoot) supplies the utilities. The helper shares only the identified SimWeb or Fetcher network namespace. The runner checks Compose project and service labels, run identity, private bridge membership and Worker restart policy before injection. The helper has a read-only filesystem and a thirty-minute lifetime. Each treatment removes its own rule or qdisc in cleanup. The health of an unrelated project or host network is outside the experiment.

The latency treatment delays packets leaving SimWeb's `eth0` by 50 ms. The loss treatment also drops packets at random with the frozen kernel seed. Before activation, 100 ICMP requests from the same private bridge measure RTT and observed reply loss. The before/after kernel qdisc counter deltas cover the crawl window following that measurement, including transport retransmissions. Packet drops, HTTP retries and duplicate physical page requests have different denominators. Network baselines have no experimental qdisc.

The first loss attempt failed the 100-transmission instrument check before activation. The [ICMP instrument correction](icmp-instrument.md) preserves this failed trial and documents the repeated calibration.

In the partition experiment a single container-local OUTPUT rule drops the selected Fetcher's TCP traffic to the private address of this run's Redis service on port 6379. Redis PING fails on that Worker while HTTP access to SimWeb remains available. A healthy peer and the Coordinator must still receive PONG. Before removing the rule the runner verifies that the original Worker PID is running and unpaused. After removal a PING from the same namespace must succeed. The result concerns one Worker losing its route to the coordination authority.

The original socket-timeout pilot ended with the isolated Fetcher exiting before reconnection. The formal live-process configuration uses the four verified 45-second experimental Fetcher transport timeouts described in the [partition amendment](partition-amendment.md).

## Evidence

| File in the attempt directory | Meaning |
|---|---|
| `faults.json` | Actual gate, original process, complete outstanding batch, authoritative binding and injection interval |
| `delivery-timeline.json` | Per original delivery, Redis-time registration/heartbeat, effective deadlines, assignment, successor grant, claim and completion. Unavailable events are null |
| `fencing-probe.json` | Original response digest, original authorization, server refusals before and after restoration |
| `recovery.json` | Coupled claims and completions, distinct natural denials, final available Worker sample, trial-level latency |
| `network.json` | Effective qdisc, packet counters and measured RTT, or Redis partition reachability, PID and local rule observations |
| `partition-client-settings.json` | Effective Redis client connection-timeout, read-timeout and connected-socket timeout sampled before activation in each experimental Fetcher |
| `samples.jsonl`, `http.json`, `storage/export/` | Actual backlog, physical SimWeb arrivals, task state, SQL export and independent graph comparison |

Logical completion counts come from the run's authoritative terminal state. Client HTTP retries, aggregate request errors and uncertain Fetcher replies are reported when all expected Fetchers have a terminal sample. A killed worker's missing final counters remain unknown. The P7 Fetcher combines individual HTTP timeout and connection failures in one request error count. Their individual counts are identifiable when the complete total is zero. Receiver-side retry and duplicate-arrival counts remain independently available.
