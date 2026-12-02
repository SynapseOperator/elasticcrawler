# E4 sensitivity supplement

This supplement was registered before the first formal E4 fault run. The 192-observation primary matrix and its frozen order remain unchanged. Three primary E4 Fetcher-kill trials supply the default-TTL reference. Six separate new runs supply the short and long regimes. No pilot or earlier phase counts as a replicate.

**Question.** How do combined member and partition validity periods affect detection, takeover and completion of deliveries frozen at Fetcher termination? A shorter validity period may allow earlier recovery under sustained scheduling progress.

**Treatment.** Multiply both default validity periods by 0.6 or 1.5. Keep heartbeat at 2 s, renewal at 3 s and drain deadline at 10 s, subject to the original protocol's lease validity limit. Membership TTL is also used by Parser sessions. For every condition the update cadence is strictly shorter than the corresponding validity period. The independent effect of the membership TTL versus the lease TTL cannot be inferred from this joint change.

**Controls and order.** Use the same real 20,000-page graph, 200 hosts, 4+4 workers, image, budgets, one-shot gate, Redis/SQL measurements and full post-crawl score as the primary E4. Arm the gate after 20% of pages succeed. Freeze the target, record the complete per-stream PEL, kill once and retain the stopped container until exit checks. Conduct short/long in randomized order within three replicate blocks using the separate seed 20261203. The default observations come from the earlier primary blocks, so temporal drift can affect cross-regime comparisons.

**Outcomes.** Retain original delivery identities, session/token lineage, injection interval, expiry detection, new grant, first recovered outcome and final tracked recovery. Report the count of expirations outside the deliberately killed session, Fetcher heartbeats/s, confirmed partition renewals/s, Redis command throughput, physical duplicate requests and final correctness. Long expiry alone does not demonstrate false detection. Three kills on a healthy single host provide no estimate of production false-positive probabilities.

**Decision rule.** Require actual work on the target, a matching successor claim and completion for every frozen delivery, no manual intervention, complete independently scored SQL output and an empty terminal PEL/Outbox. Retain failed attempts and reasons. Use the corrected sample standard deviation across independent trials. Primary and supplementary denominators are reported separately.

```sh
python scripts/p7_ttl.py run
python scripts/p7_ttl.py status
python scripts/p7_ttl.py summarize
```
