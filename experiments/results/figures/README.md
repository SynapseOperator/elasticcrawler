# Experimental figures

Rebuild with the P7 analysis command. Each chart uses the underlying trials listed in the coordinate table. Samples within one time series represent one run.

### Repeated full-corpus correctness

![Repeated full-corpus correctness](fig01-correctness.png)

Complete post-crawl SQL reconciliation, 160,000 pages and all directed edges. Edge P and R denote precision and recall. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 3 independent runs or predefined member cohorts. Coverage, Independent score: observed condition means span 100–100 Matched (%). [Vector figure](fig01-correctness.svg) · [Plotted coordinates](figure-data.csv)

### Fixed HTTP request workload

![Fixed HTTP request workload](fig02-io.png)

X-axis is the global concurrency budget. Each run uses the same 2,048 real requests and 25 ms server delay. Latency excludes requests that failed. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 24 independent runs or predefined member cohorts. Successful throughput, async: observed condition means span 263–669 Requests/s. Successful throughput, thread: observed condition means span 241–833 Requests/s. [Vector figure](fig02-io.svg) · [Plotted coordinates](figure-data.csv)

### Parser throughput by workload and worker count

![Parser throughput by workload and worker count](fig04-parser.png)

The same 256 items are parsed in every run. Cold includes pool startup/transfer/shutdown; steady is a separate timed batch after one warmup. The synchronous baseline has one worker. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 54 independent runs or predefined member cohorts. Small · cold, thread: observed condition means span 1.91e+03–2.02e+03 Documents/s. Small · cold, process: observed condition means span 186–323 Documents/s. [Vector figure](fig04-parser.svg) · [Plotted coordinates](figure-data.csv)

### Parallel parser speedup and memory footprint

![Parallel parser speedup and memory footprint](fig04b-parser-resources.png)

Speedup uses the mean synchronous rate for each workload. The process-pool RSS includes child processes and may double-count shared pages. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 54 independent runs or predefined member cohorts. Small · steady speedup, thread: observed condition means span 0.902–0.958 Relative to mean sync. Small · steady speedup, process: observed condition means span 0.695–2.44 Relative to mean sync. [Vector figure](fig04b-parser-resources.svg) · [Plotted coordinates](figure-data.csv)

### Horizontal scaling on one physical host

![Horizontal scaling on one physical host](fig05-scale.png)

X-axis shows worker pairs. White symbols are trials; whiskers are sample SD. Normalization uses mean one-pair throughput. Source sample: 12 independent runs or predefined member cohorts. Throughput, Paired workers: observed condition means span 173–505 Pages/s. Speedup, Paired workers: observed condition means span 1–2.93 Relative to mean Q₁. [Vector figure](fig05-scale.svg) · [Plotted coordinates](figure-data.csv)

### Resource use across worker counts

![Resource use across worker counts](fig06-resources.png)

Docker samples aggregate containers by role at each timestamp; the plotted statistics use one mean or peak per trial. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 12 independent runs or predefined member cohorts. Mean sampled CPU, redis: observed condition means span 0.208–0.673 Cores. Mean sampled CPU, postgres: observed condition means span 0.27–3.5 Cores. [Vector figure](fig06-resources.svg) · [Plotted coordinates](figure-data.csv)

### Worker loss and application-layer recovery

![Worker loss and application-layer recovery](fig07-fault.png)

First and final recovery marks refer to the delivery held by the terminated session. Uptake times use Redis as the common time source. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 9 independent runs or predefined member cohorts. Cumulative time from fault sample, Detected: observed condition means span 9.57–9.68 Seconds. Cumulative time from fault sample, Claim: observed condition means span 9.57–13.4 Seconds. [Vector figure](fig07-fault.svg) · [Plotted coordinates](figure-data.csv)

### Fault-aligned throughput and queue measurements

![Fault-aligned throughput and queue measurements](fig08-fault-timeline.png)

Unsmoothed Redis-time observations. Throughput is the difference between adjacent successful-page counters divided by elapsed seconds. Gaps longer than three nominal sample intervals (at least five seconds) are left open. Source sample: 6 independent runs or predefined member cohorts. Traces retain each run's own time axis and sample gaps. [Vector figure](fig08-fault-timeline.svg) · [Plotted coordinates](figure-data.csv)

### Migration and ownership balance across member changes

![Migration and ownership balance across member changes](fig09-hashing.png)

Mod is modulo allocation. Remaining categories are ring virtual-node counts. The three observations are independent, predeclared member cohorts; hashes are deterministic. Uniform 4→5 allocation predicts approximately 20% ring and 80% modulo movement. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 54 independent runs or predefined member cohorts. Ownership migrated, 2→3: observed condition means span 30.2–65.6 Partitions (%). Ownership migrated, 4→5: observed condition means span 19.3–75 Partitions (%). [Vector figure](fig09-hashing.svg) · [Plotted coordinates](figure-data.csv)

### Observed handoffs during live resizing

![Observed handoffs during live resizing](fig10-handoffs.png)

Each run grows and shrinks while the workload is active. Durations start at assignment generation rather than at container launch. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 3 independent runs or predefined member cohorts. Settlement after assignment uses observations available for the labelled conditions. [Vector figure](fig10-handoffs.svg) · [Plotted coordinates](figure-data.csv)

### Elastic and fixed Parser workloads

![Elastic and fixed Parser workloads](fig11-autoscaling.png)

Unsmoothed Redis-time observations. Throughput is the difference between adjacent successful-page counters divided by elapsed seconds. Gaps longer than three nominal sample intervals (at least five seconds) are left open. Source sample: 9 independent runs or predefined member cohorts. Traces retain each run's own time axis and sample gaps. [Vector figure](fig11-autoscaling.svg) · [Plotted coordinates](figure-data.csv)

### Parser capacity and crawl completion time

![Parser capacity and crawl completion time](fig12-elastic-tradeoff.png)

Each open symbol is one independently scored crawl. Whiskers are one sample SD in each dimension. Capacity is the integral of desired Parser replicas. Source sample: 9 independent runs or predefined member cohorts. The two panels use the same business durations and different integration boundaries. [Vector figure](fig12-elastic-tradeoff.svg) · [Plotted coordinates](figure-data.csv)

### Redis membership memory and measured false positives

![Redis membership memory and measured false positives](fig13-membership.png)

Each cohort inserts 160,000 distinct URLs and probes 1,000,000 disjoint negatives. X-axis gives exact SET or nominal Bloom FPR. Memory is Redis key memory, independent of whole-instance growth. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 12 independent runs or predefined member cohorts. Key memory, Admission policy: observed condition means span 0.183–14 MiB. Bloom memory per attempted URL, Bloom: observed condition means span 1.2–2.4 Bytes/URL. [Vector figure](fig13-membership.svg) · [Plotted coordinates](figure-data.csv)

### Discovery loss with probabilistic admission

![Discovery loss with probabilistic admission](fig15-bloom-coverage.png)

Observed first-discovery false positives are counted by an independent audit. Final misses come from post-crawl truth reconciliation on the same 20,000-page corpus. Open symbols are replicates; filled symbols and whiskers show the mean and one sample SD (n−1). Source sample: 12 independent runs or predefined member cohorts. Actual page coverage, Admission policy: observed condition means span 99.8–100 Coverage (%). Direct and downstream misses, Rejected first discovery: observed condition means span 0–41 Pages. [Vector figure](fig15-bloom-coverage.svg) · [Plotted coordinates](figure-data.csv)
