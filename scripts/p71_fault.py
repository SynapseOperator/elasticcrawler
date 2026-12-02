"""One real fault per supplementary trial. All mutations address its own Compose resources."""

import json
import subprocess
from contextlib import ExitStack
from pathlib import Path

from p4_evidence import recovery_report, save
from p71_fault_network import (
    CLIENT,
    IMAGE,
    PARTITION_URL,
    admin,
    connectivity,
    helper,
    ping,
    redis_rule,
    service,
)

STAGES = {
    "fetcher-pause": "fetch_fetched_capture",
    "redis-partition": "fetch_fetched_capture",
    "fetcher-kill": "fetch_received",
    "parser-kill": "received",
}
NET = {"net-baseline", "net-delay", "net-loss"}
CLAIMS = """
local rows=redis.call('XRANGE',KEYS[1],ARGV[1],'+','COUNT',128)
local cursor=ARGV[1]
local seen={}
for _,row in ipairs(rows) do
    cursor='('..row[1]
    local e=cjson.decode(row[2][2])
    if e.kind=='claim' and e.from_session==ARGV[2] then table.insert(seen,e) end
end
return cjson.encode({cursor=cursor,seen=seen})
"""


class FaultStudy:
    def __init__(self, condition, seed=731):
        if condition not in STAGES and condition not in NET:
            raise ValueError("unknown supplementary fault condition")
        self.condition = condition
        self.seed = seed
        self.armed = False
        self.released = False
        self.killed_ids = set()
        self.paused = self.helper = None
        self.qdisc = self.cut = False
        self.claimed = set()
        self.fault = None
        self.network = {}
        self.stale = {}

    def services(self):
        if self.condition == "redis-partition":
            return {"fetcher": {"environment": {"EC_REDIS_URL": PARTITION_URL}}}
        return {}

    def ready(self, t):
        self.pages = json.loads((t.output / "parameters.json").read_text())["pages"]
        if self.condition == "redis-partition":
            self.clients = {}
            for cid in t.compose("ps", "-q", "fetcher").splitlines():
                worker = service(t, "fetcher", cid)
                actual = json.loads(t.docker("exec", cid, "python", "-c", CLIENT))
                self.clients[worker["id"]] = actual
                if (actual["read_s"], actual["connect_s"], actual["connected_socket_s"]) != (
                    45,
                    45,
                    45,
                ):
                    raise ValueError("effective partition experiment socket timeout differs")
            save(t.output / "partition-client-settings.json", self.clients)
        if self.condition in NET:
            sim = service(t, "simweb", t.compose("ps", "-q", "simweb"))
            self.helper = helper(t, sim["id"])
            self.network = dict(image=IMAGE, namespace=sim, direction="SimWeb eth0 egress")
            self.network["before"] = self.qdisc_stats(t)
            if self.condition != "net-baseline":
                params = ["delay", "50ms"]
                if self.condition == "net-loss":
                    params += ["loss", "random", "1%", "seed", str(self.seed)]
                admin(
                    t,
                    self.helper,
                    "tc",
                    "qdisc",
                    "add",
                    "dev",
                    "eth0",
                    "root",
                    "handle",
                    "71:",
                    "netem",
                    *params,
                )
                self.qdisc = True
            self.network["installed"] = self.qdisc_stats(t)
            save(t.output / "network.json", self.network)
            self.network["ping"] = ping(t)
            self.network["business_start"] = self.qdisc_stats(t)
            save(t.output / "network.json", self.network)

    def qdisc_stats(self, t):
        return json.loads(admin(t, self.helper, "tc", "-s", "-j", "qdisc", "show", "dev", "eth0"))

    def tick(self, t, state):
        if self.released and self.condition in ("redis-partition", "fetcher-pause"):
            if "after_restore" not in self.stale:
                running = t.docker(
                    "inspect", "--format", "{{.State.Running}}", self.fault["container"]
                )
                if running == "false":
                    self.probe_old_grant(t, "after_restore")
            return
        if self.condition in NET or self.released:
            return
        if self.fault:
            reply = json.loads(
                t.redis(
                    "EVAL",
                    CLAIMS,
                    "1",
                    t.prefix + ":recovery_events",
                    self.cursor,
                    self.fault["session"],
                )
            )
            self.cursor = reply["cursor"]
            self.claimed.update((e["stream"], e["mid"], e["task_id"]) for e in reply["seen"])
            if all(
                (e["stream"], e["mid"], e["task_id"]) in self.claimed for e in self.fault["held"]
            ):
                self.release(t)
            return
        if state["succeeded"] < self.pages * 0.20:
            return
        if state["succeeded"] > self.pages * 0.40:
            raise RuntimeError("missed the preregistered 20–40% injection window")
        if not self.armed:
            if t.redis("SET", t.prefix + ":fault:arm", STAGES[self.condition], "NX") != "OK":
                raise ValueError("unexpected existing gate in this trial")
            self.armed = True
            return
        hit = state.get("hit")
        if not hit:
            return
        snapshot = t.probe(hit["session"])
        if len(snapshot["held"]) >= 4 or snapshot["at_ms"] - hit["at_ms"] >= 3000:
            self.inject(t, hit)

    def inject(self, t, hit):
        session = hit["session"]
        role = "parser" if self.condition == "parser-kill" else "fetcher"
        workers = [service(t, role, cid) for cid in t.compose("ps", "-q", role).splitlines()]
        target = next(w for w in workers if session.startswith(f"{role}-{w['hostname']}-"))
        cid = target["id"]
        self.peer = next(w["id"] for w in workers if w["id"] != cid)
        if self.condition == "redis-partition":
            redis = service(t, "redis", t.redis_id)
            self.redis_ip = redis["address"]
            self.helper = helper(t, cid)
            self.network = dict(
                image=IMAGE,
                namespace=target,
                target_endpoint=redis["address"],
                target_before=connectivity(t, cid),
            )
            if not self.network["target_before"]["redis_pong"]:
                raise ValueError("original worker could not reach Redis before isolation")
        before = t.probe(session)
        if before["succeeded"] > self.pages * 0.40:
            raise RuntimeError("selected delivery left the preregistered progress window")
        if self.condition == "redis-partition":
            redis_rule(t, self.helper, "-I", self.redis_ip)
            self.cut = True
        else:
            t.docker("pause", cid)
            self.paused = cid
        frozen = t.probe(session)
        held = frozen["held"]
        if not any(e["mid"] == hit["mid"] and e["task_id"] == hit["task_id"] for e in held):
            raise ValueError("original gated entry absent at injection")
        node = before["members"][session]
        member_key, field = ("members", node) if role == "fetcher" else ("parser_sessions", session)
        member = json.loads(t.redis("HGET", t.prefix + ":" + member_key, field))
        key = "delivery_epochs" if role == "fetcher" else "parser_deliveries"
        fields = [
            f"{frozen['depth']}:{e['partition']}:{e['mid']}" if role == "fetcher" else e["mid"]
            for e in held
        ]
        grants = t.redis("HMGET", t.prefix + ":" + key, *fields).splitlines()
        for entry, binding in zip(held, grants, strict=True):
            expected = (
                f"{frozen['leases'][str(entry['partition'])]['token']}:{session}"
                if role == "fetcher"
                else f"{session}|{entry['deliveries']}"
            )
            if binding != expected:
                raise ValueError("original Redis delivery binding disagrees with held PEL")
            entry["binding"] = binding
        self.fault = dict(
            kind=self.condition,
            run_id=t.run_id,
            role=role,
            session=session,
            node=node,
            container=cid,
            original_pid=target["pid"],
            held=held,
            leases=frozen["leases"],
            member=member,
            gate=hit,
            at_ms=before["at_ms"],
            freeze_confirmed_ms=frozen["at_ms"],
            succeeded_before=before["succeeded"],
            target_pel=4,
            target_met=len(held) >= 4,
        )
        self.cursor = str(before["at_ms"]) + "-0"
        save(t.output / "faults.json", [self.fault])
        if self.condition.endswith("-kill"):
            t.docker("kill", cid)
            self.killed_ids.add(cid)
            self.paused = None
            self.fault["kill_confirmed_ms"] = t.probe()["at_ms"]
            t.redis("DEL", t.prefix + ":fault:hit")
            self.released = True
        elif self.cut:
            # Observe the actual worker and an unaffected peer, including their HTTP path.
            (coordinator,) = t.compose("ps", "--all", "-q", "controller").splitlines()
            controller = service(t, "controller", coordinator)
            self.network.update(
                target_during=connectivity(t, cid),
                peer_during=connectivity(t, self.peer),
                coordinator_during=connectivity(t, controller["id"]),
                rule=admin(t, self.helper, "iptables", "-w", "-nvxL", "OUTPUT"),
            )
            save(t.output / "network.json", self.network)
            if self.network["target_during"]["redis_pong"] or not (
                self.network["target_during"]["simweb_http_ok"]
                and self.network["peer_during"]["redis_pong"]
                and self.network["coordinator_during"]["redis_pong"]
            ):
                raise ValueError("network isolation or unaffected paths not demonstrated")
        save(t.output / "faults.json", [self.fault])

    def probe_old_grant(self, t, phase):
        f = self.fault
        self.stale[phase] = json.loads(
            t.docker(
                "exec",
                self.peer,
                "python",
                "-c",
                Path(__file__).with_name("p71_fault_probe.py").read_text(),
                t.run_id,
                f["gate"]["task_id"],
                f["gate"]["mid"],
                f["session"],
            )
        )
        save(t.output / "fencing-probe.json", self.stale)

    def release(self, t):
        f = self.fault
        # First while isolated, then once the restored process has exited. The old
        # process cannot generate unrelated denial events inside either probe.
        self.probe_old_grant(t, "before_restore")
        if self.cut:
            raw = json.loads(t.docker("inspect", "--format", "{{json .State}}", f["container"]))
            self.network["process_before_restore"] = {
                k: raw[k]
                for k in (
                    "Status",
                    "Running",
                    "Paused",
                    "OOMKilled",
                    "ExitCode",
                    "Pid",
                    "StartedAt",
                    "FinishedAt",
                )
            }
            save(t.output / "network.json", self.network)
            if not raw["Running"]:
                log = subprocess.run(
                    ["docker", "logs", "--tail", "100", f["container"]],
                    env=t.env,
                    text=True,
                    encoding="utf-8",
                    capture_output=True,
                    timeout=10,
                    check=True,
                )
                self.network["exit_errors"] = [
                    s
                    for s in (log.stdout + log.stderr).splitlines()
                    if s.startswith(("redis.exceptions.", "TimeoutError:", "ConnectionError:"))
                ]
                save(t.output / "network.json", self.network)
                raise ValueError("original Worker exited during the Redis partition")
            live = service(t, f["role"], f["container"])
            self.network["target_before_restore"] = live
            if live["paused"] or live["pid"] != f["original_pid"]:
                raise ValueError("original process did not stay running during isolation")
            self.network["rule_before_restore"] = admin(
                t, self.helper, "iptables", "-w", "-nvxL", "OUTPUT"
            )
            redis_rule(t, self.helper, "-D", self.redis_ip)
            self.cut = False
            # Probe from the same network namespace even if the expired worker now exits.
            pong = admin(
                t,
                self.helper,
                "sh",
                "-ec",
                "printf 'PING\\r\\n' | nc -w 1 \"$1\" 6379",
                "probe",
                self.redis_ip,
            )
            self.network["restored_pong"] = pong.strip() == "+PONG"
            save(t.output / "network.json", self.network)
            if not self.network["restored_pong"]:
                raise ValueError("Redis reachability did not return after isolation")
        t.redis("DEL", t.prefix + ":fault:hit")
        if self.paused:
            t.docker("unpause", self.paused)
            self.paused = None
        f["restored_confirmed_ms"] = t.probe()["at_ms"]
        save(t.output / "faults.json", [f])
        self.released = True

    def closed(self, t):
        if self.condition in NET:
            self.network["end"] = self.qdisc_stats(t)
            save(t.output / "network.json", self.network)

    def finish(self, t, terminal, samples):
        recovery = terminal["recovery_events"]
        ownership = terminal["ownership"]["events"]
        expirations = [
            e for e in ownership + recovery if e["kind"] in ("expired", "parser_expired")
        ]
        workers = [w for w in terminal["workers"].values() if w["role"] == "fetcher"]
        expected = json.loads((t.output / "parameters.json").read_text())["fetchers"]
        complete = len(workers) == expected and all(w["status"] == "stopped" for w in workers)
        metrics = dict(
            auto_claims=sum(e["kind"] == "claim" for e in recovery),
            members_expired=len(expirations),
            uninjected_session_expirations=sum(
                self.fault is None or e["session"] != self.fault["session"] for e in expirations
            ),
        )
        for key in ("uncertain_replies", "retries", "retry_requests", "failed_requests"):
            values = [w[key] for w in workers if key in w]
            metrics["fetcher_" + key] = (
                sum(values) if complete and len(values) == expected else None
            )
        # P4 retains a combined HTTP error counter; individual causes of past attempts
        # are not reconstructible when any such error occurred.
        for cause in ("timeout", "connection_error"):
            metrics["fetcher_http_" + cause] = (
                0 if metrics["fetcher_failed_requests"] == 0 else None
            )
        if self.condition in NET:
            observed = self.network["ping"]
            metrics.update(
                probe_mean_rtt_ms=observed["mean_rtt_ms"],
                probe_loss_fraction=observed["loss_fraction"],
            )
            if self.condition != "net-baseline":
                start, stop = (
                    next(e for e in self.network[k] if e["kind"] == "netem")
                    for k in ("business_start", "end")
                )
                drops, sent = stop["drops"] - start["drops"], stop["packets"] - start["packets"]
                if sent <= 0 or (self.condition == "net-loss" and drops == 0):
                    raise ValueError("impairment was not observed on real SimWeb traffic")
                metrics.update(
                    qdisc_drops=drops, qdisc_sent=sent, qdisc_drop_fraction=drops / (drops + sent)
                )
            return metrics
        if not self.fault or not self.released:
            raise ValueError("required fault or recovery boundary was not observed")
        f = self.fault
        (report,) = recovery_report([f], recovery, ownership, samples)
        config = json.loads(t.redis("HGET", t.prefix + ":control", "config"))
        timeline = []
        for entry, claim, finish in zip(
            f["held"], report["claims"], report["completions"], strict=True
        ):
            lease = f["leases"].get(str(entry["partition"])) if f["role"] == "fetcher" else None
            if lease is None and claim["epoch"] != entry["deliveries"] + 1:
                raise ValueError("Parser successor epoch disagrees with original binding")
            grant = next(
                (
                    e
                    for e in ownership
                    if e["kind"] == "acquired"
                    and e["session"] == claim["session"]
                    and e["partition"] == entry["partition"]
                    and e["token"] == claim.get("token")
                ),
                None,
            )
            plan = next(
                (
                    e
                    for e in ownership
                    if e["kind"] == "plan"
                    and e["at_ms"] >= f["at_ms"]
                    and e["partition"] == entry["partition"]
                    and e["from_node"] == f["node"]
                ),
                None,
            )
            timeline.append(
                dict(
                    original=entry,
                    original_session=f["session"],
                    member=f["member"],
                    old_lease=lease,
                    last_grant_or_renew_inferred_ms=(
                        lease["expires_ms"] - config["lease_ttl_ms"]
                        if lease and not lease.get("drain_until_ms")
                        else None
                    ),
                    fault_lower_ms=f["at_ms"],
                    fault_confirmed_ms=f["freeze_confirmed_ms"],
                    expiry_observed_ms=f["at_ms"] + report["detection_ms"]
                    if report["detection_ms"] is not None
                    else None,
                    plan=plan,
                    new_grant=grant,
                    claim=claim,
                    recovered=finish,
                )
            )
        save(t.output / "delivery-timeline.json", timeline)
        if (
            self.condition in ("redis-partition", "fetcher-pause")
            and "after_restore" not in self.stale
        ):
            raise ValueError(
                "the post-restoration grant probe did not execute while the run was active"
            )
        probe_ids = {e["event_id"] for probe in self.stale.values() for e in probe["denied"]}
        natural = [
            e
            for e in ownership
            if e["kind"] == "denied"
            and e["session"] == f["session"]
            and e["event_id"] not in probe_ids
        ]
        worker = json.loads(t.redis("HGET", t.prefix + ":workers", f["session"]))
        report.update(
            natural_denials=natural,
            controlled_denials=len(probe_ids),
            last_worker_sample=worker,
            surviving_workers=report["successors"],
        )
        save(t.output / "recovery.json", report)
        metrics.update(
            {
                k: report[k]
                for k in (
                    "recoveries",
                    "detection_ms",
                    "takeover_ms",
                    "first_claim_ms",
                    "first_recovery_ms",
                    "drain_ms",
                    "before_pages_s",
                    "during_pages_s",
                    "after_pages_s",
                )
            }
        )
        metrics.update(
            original_pel=len(f["held"]),
            natural_denials=len(natural),
            controlled_denials=len(probe_ids),
        )
        return metrics

    def close(self, t):
        # Each helper is bound to this target namespace and self-expires after 30 minutes.
        with ExitStack() as cleanup:
            if self.paused:
                cleanup.callback(t.docker, "unpause", self.paused, timeout=15)
            if self.helper:
                cleanup.callback(t.docker, "stop", "-t", "1", self.helper, timeout=15)
            if self.cut:
                cleanup.callback(redis_rule, t, self.helper, "-D", self.redis_ip)
            if self.qdisc:
                cleanup.callback(
                    admin,
                    t,
                    self.helper,
                    "tc",
                    "qdisc",
                    "del",
                    "dev",
                    "eth0",
                    "root",
                    "handle",
                    "71:",
                )
