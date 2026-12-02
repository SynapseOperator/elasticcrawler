# E4 historical Fetcher TTL reconstruction

Nine earlier independent 20,000-page trials supplied 44 attributable Frontier deliveries. Default reuses three P7 primary trials. Short and Long reuse six preregistered P7 supplements. These are historical reconstructions. They add no P7.1 crawl trials to the experimental denominator.

| TTL member/lease (s) | Original deliveries in each trial | Expiry observed (s) | First successor token (s) | Last original publication/ACK (s) |
| --- | --- | ---: | ---: | ---: |
| Short 6/9 | 8, 8, 8 | 4.789 ± 0.510 | 8.081 ± 1.321 | 10.335 ± 1.733 |
| Default 10/15 | 1, 1, 8 | 9.680 ± 0.633 | 13.300 ± 1.247 | 14.154 ± 1.364 |
| Long 15/22.5 | 1, 1, 8 | 13.943 ± 0.752 | 21.587 ± 1.426 | 22.134 ± 0.946 |

Each cell summarizes three independent fault runs using the mean and sample standard deviation. Zero is the last Redis TIME observation preceding Docker pause. In all trials the process was confirmed frozen 216–244 ms later, and its kill was confirmed 795–896 ms after zero. A final heartbeat or renew can land between the pre-signal sample and confirmed freeze. Default-2 recorded its last heartbeat at +69 ms, and Short-2 its last tracked lease refresh at +16 ms. The reported latencies therefore have a known injection interval.

The expired membership record preserves the final successful heartbeat and its deadline. A 2 s heartbeat updates the deadline by the configured member TTL. Redis denies a worker whose membership has expired as soon as its deadline passes. An explicit expired event records a later observation of that state. Across the nine runs this detection delay ranged from 42 to 247 ms. New assignments were committed 1–2 ms after detection. Active leases continued to reserve their partitions until the effective lease expiry. Partition reassignment limits that deadline to the earlier of the frozen lease expiry or assignment time plus the 10 s drain cap. None of the 44 observed original deliveries had a lease shortened by this cap.

Renewal events are counted, rather than individually timestamped. For these non-draining frozen leases the applicable P7 implementation sets expires_ms = Redis time + lease TTL. Subtracting lease TTL therefore recovers the time of the final grant or renew for each tracked partition. The first successor grant followed its applicable lease deadline by 4–252 ms across trials. The summary uses the earliest granted tracked partition, while the delivery table retains all partitions and original deliveries. A recovered Fetcher publication is the atomic Pages publication and original Frontier acknowledgement. The eventual independent SQL export and reconciliation verify the whole run.

The eligibility condition for new ownership depends on both membership-driven reassignment and the expiry of the existing lease. The 2 s heartbeat and 3 s renewal cadence determine how much nominal lifetime remains at interruption. Control-plane polling and the next successful owner sync can add time. Increasing both TTLs together produced longer waits in these nine runs. The two causal effects cannot be separated. Short/Long followed the primary trials, and the original PEL sizes varied. These observations do not estimate production false-expiry risk.

[Per-trial relative timestamps](ttl-trials.csv) · [Per-delivery sequence](ttl-deliveries.csv) · [Summary statistics](ttl-summary.csv) · [PNG timeline](ttl-timeline.png) · [SVG timeline](ttl-timeline.svg)

To reconstruct from the local original P7 evidence, run `python scripts/p71_ttl.py`. The process independently matches the original stream, entry, task, session and tokens to the successor grant, claim and publication, verifies the saved reconciliation and checks the stored recovery summary. The private `artifacts/p7-1/ttl-evidence.json` maps each public trial number back to its source run and Redis events. Every timestamp column in the public tables is in milliseconds relative to the pre-pause sample except configured intervals, deadline reductions, and explicitly computed delays. Positive timeline values indicate an event after the sample. Zero-valued deadline reductions mean the original lease deadline applied.
For a figure-only reproduction using the public data, run `python scripts/p71_ttl.py --from-public`.
