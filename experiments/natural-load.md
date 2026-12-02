# Supplementary E6 observation

Before collecting E6 results, register one additional KEDA observation on the same 2,400-page graph. Retain the three Fetchers, initial Parser, CPU and memory budgets, prefetch, worker count, native triggers, freshness guard and 90-second tail from the primary study. Change the batch delay from 120 ms to zero. Measure real application demand, HPA behavior and complete graph reconciliation. A run that stays at one replica is an informative outcome here. This single exploratory observation is excluded from the three-way replicated performance comparison.

```shell
python scripts/p7_kube.py --run-id p7-natural-example --condition elastic --revision 9b69ba5df91726825887d9e9dc85c0c64071b0d5 --observe-natural --output artifacts/p7/supplement/natural-example
```
