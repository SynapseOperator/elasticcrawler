# PostgreSQL factorial measurements

Each condition contains three independent 20,000-page, 400,235-edge trials. Entries are arithmetic means ± sample standard deviation. The unit of replication is a crawl. The matched contrasts below use the three randomized four-condition blocks.

## Business window and database observations

| Condition | Pages/s | Crawl (s) | Pages/persist | Persist commits | DB commits/s | WAL syncs | WAL sync time (ms) | WAL write time (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 476.7 ± 12.9 | 41.97 ± 1.14 | 1.00 ± 0.00 | 20,000 ± 0 | 1,305 ± 26 | 22,167 ± 378 | 22,498 ± 551 | 554 ± 23 |
| async_commit | 486.7 ± 13.1 | 41.11 ± 1.09 | 1.00 ± 0.00 | 20,000 ± 0 | 1,313 ± 7 | 270 ± 12 | 556 ± 13 | 177 ± 21 |
| batch_commit | 500.6 ± 35.4 | 40.08 ± 2.73 | 2.14 ± 0.04 | 9,327 ± 174 | 1,123 ± 64 | 18,504 ± 277 | 18,804 ± 363 | 516 ± 6 |
| combined | 511.5 ± 47.2 | 39.31 ± 3.47 | 2.20 ± 0.04 | 9,102 ± 172 | 1,134 ± 83 | 261 ± 15 | 492 ± 3 | 147 ± 9 |

## Overlapping stage times per successful page

| Condition | SQL lookup (ms) | Persist (ms) | Redis admit (ms) | Outbox mark (ms) | Redis finish (ms) | Pool wait (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 12.89 ± 0.36 | 28.17 ± 1.04 | 5.49 ± 0.10 | 15.93 ± 0.43 | 3.04 ± 0.08 | 16.03 ± 0.80 |
| async_commit | 13.35 ± 1.15 | 28.23 ± 2.35 | 5.83 ± 0.60 | 15.14 ± 1.25 | 3.57 ± 0.38 | 15.62 ± 1.42 |
| batch_commit | 11.86 ± 0.07 | 9.45 ± 0.41 | 6.54 ± 0.10 | 8.71 ± 0.21 | 2.87 ± 0.04 | 2.86 ± 0.05 |
| combined | 11.10 ± 0.68 | 8.55 ± 0.31 | 5.92 ± 0.33 | 6.50 ± 0.52 | 2.81 ± 0.23 | 2.30 ± 0.20 |

## Other load and observed task distribution

| Condition | Postgres cores | Redis cores | Redis commands/s | SimWeb cores | Peak backlog (sampled) | Fetcher task-count CV |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 2.35 ± 0.01 | 0.67 ± 0.07 | 106,214 ± 3,007 | 0.66 ± 0.15 | 244 ± 3 | 0.49 ± 0.08 |
| async_commit | 2.18 ± 0.08 | 0.65 ± 0.06 | 106,061 ± 4,615 | 0.66 ± 0.04 | 250 ± 13 | 0.37 ± 0.14 |
| batch_commit | 1.99 ± 0.22 | 0.67 ± 0.06 | 114,042 ± 7,758 | 0.69 ± 0.13 | 255 ± 11 | 0.35 ± 0.10 |
| combined | 1.85 ± 0.17 | 0.61 ± 0.05 | 110,477 ± 5,084 | 0.61 ± 0.08 | 240 ± 28 | 0.44 ± 0.13 |

## Contrasts within each randomized block

All values below use pages/s. Positive values mean the named treatment improved throughput in that comparison. Interaction subtracts the off–on difference at single-page granularity from the off–on difference with batching.

| Contrast | Block 1 | Block 2 | Block 3 | Mean ± SD |
| --- | ---: | ---: | ---: | ---: |
| off_at_single | +37.64 | -10.82 | +3.27 | +10.03 ± 24.92 |
| off_at_batch | +23.77 | -2.07 | +11.13 | +10.94 ± 12.92 |
| batch_at_on | +77.25 | -11.34 | +5.71 | +23.87 ± 47.00 |
| batch_at_off | +63.37 | -2.59 | +13.56 | +24.78 ± 34.38 |
| commit_main | +30.70 | -6.44 | +7.20 | +10.49 ± 18.79 |
| batch_main | +70.31 | -6.97 | +9.63 | +24.33 ± 40.68 |
| interaction | -13.87 | +8.75 | +7.86 | +0.91 ± 12.81 |

[Per-trial costs](pg-costs.csv) · [Statement deltas](pg-statements.csv) · [Realized transaction sizes](pg-batches.csv) · [Sampled active Parser waits](pg-waits.csv) · [Paired differences](pg-contrasts.csv) · [Measurement definitions](../postgresql.md)
