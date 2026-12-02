# Two-host deployment design

**Validation status.** P7.1 has a single authorized physical host. The local runs validate Compose networking and the application contracts. A two-machine deployment, its throughput, RTT and correctness results remain unmeasured.

| Placement | Services | Responsibility |
|---|---|---|
| A | SimWeb, Redis, PostgreSQL, coordinator, at least one Fetcher and Parser | Holds the one authoritative run and its storage. Collects the truth after the crawl. |
| B | At least one Fetcher and Parser using the same crawler image digest | Joins the existing run and uses A's stores and SimWeb. |

Provision an authenticated, encrypted private link between two explicitly authorized hosts. Confirm the private addresses and permitted service ports with the operator. On A publish SimWeb **port 80** to the private-link address, Redis to its private authenticated endpoint and PostgreSQL to its private authenticated endpoint. Restrict source access to the two hosts. The shipped single-host Compose file publishes SimWeb on loopback and keeps both stores on its bridge; an operator-supplied private overlay and credentials are prerequisites. Validate the rendered port bindings before startup.

Give application clients distinct Redis ACL credentials appropriate for their operations (including Lua, Streams and the run namespace), and update the Redis health check to authenticate. Use PostgreSQL SCRAM authentication with a restricted application role and a separately authorized migration role. Supply credentials via the deployment secret mechanism. Test the ACL and database permissions with a small crawl on this topology before scheduling a formal run. For TLS store endpoints provision the private CA on both machines and verify the server name in the client.

An example Worker-only Compose fragment for B follows. Run it in a project with no local stores. Supply its image digest and endpoint settings externally.

```yaml
x-worker: &worker
  image: ${EC_CRAWLER_IMAGE:?set the validated crawler image digest}
  entrypoint: [python, -m, elasticcrawler.distributed]
  env_file: [./worker.private.env]
  extra_hosts:
    simweb: ${SIMWEB_PRIVATE_IPV4:?set host A private IPv4}
  stop_grace_period: 30s
services:
  fetcher:
    <<: *worker
    command: [fetch-worker]
  parser:
    <<: *worker
    command: [parse-worker]
```

The injected file provides `EC_RUN_ID`, `EC_REDIS_URL`, `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER` and the password or private passfile. Store it outside version control. Use the same authorized Redis URL for workers and the coordinator on A. The distributed CLI resolves `simweb` once per Fetcher, and the P1 resolver pins the sockets to its private IP and port 80 while retaining the virtual HTTP Host and the canonical page URL. Cross-host configuration therefore needs the **service alias** on B; the 200 logical hostnames continue to come from the immutable run configuration.

1. On A run the existing migration and create a fresh run from `configs/formal.toml` with 64 partitions and `--automatic-recovery`. Set the same run ID and image on A and B. Avoid running two independent initialization workflows.
2. On B check that `socket.gethostbyname("simweb")` in the Worker container returns A's approved private address. Fetch the seed with its correct Host header, verify authenticated Redis PING and a SQL connection to the intended database. Measure RTT on the private link. Log a nonpersonal machine label, image digest and worker session mapping on both hosts.
3. Start Workers on A and B. For example, on B use `docker compose -f workers.private.yaml up -d --scale fetcher=1 --scale parser=1`. After registration start A's coordinator with `run-wait`. Each worker uses a unique hostname/session. Assign stable labels to physical machines outside the protocol to attribute their work.
4. At closure export from A, compare all 160,000 bodies and 3,200,474 directed edges with independent truth, and check the final PEL, bindings and Outbox. Join actual Fetcher and Parser sessions in SQL to the recorded machine mapping. A remote host running idle containers does not establish cross-host participation.

The two machines still share the one Redis authority, SQL database and SimWeb. A private-link failure can isolate a Worker while it remains alive. Host A loss is outside the Worker failover model. [Partition protocol](partition-leases.md) · [Recovery contract](fault-recovery.md) · [Storage tradeoffs](design-tradeoffs.md)
