# P7 public research data

192 of 192 planned replicates or member cohorts have independently validated results. The table contains 192 total attempts.

The pack command checks the local experiment records, reconciliation evidence and condition invariants before exporting numeric measurements. Trial aliases identify a study, condition, replicate and attempt. The UTC start order and code revisions are preserved. The schedule and condition profiles are in [the matrix](../matrix.toml). Full corpus exports, private process identities and local filesystem paths stay in the experimenter's artifact directory.

- `trials.csv` has one row per attempt. Blank metric cells named in `unavailable` were explicitly unavailable. Other blank metric cells have no reported observation.
- `conditions.csv` includes failures and interruptions in the finalized-attempt success fraction. Running attempts are reported separately.
- `summary.csv` uses valid independent observations with available values. The standard deviation uses n−1 and is blank when n < 2.
- `timelines.csv` contains the observed E4 and E6 samples used for plots. Time is Redis milliseconds relative to the fault sample (E4) or business start (E6). Unknown measurements are empty. Parser Pods count nonterminal Pods.
- [Figures and source coordinates](figures/README.md) include PNG and SVG.

The supplementary studies use a separate denominator from the primary matrix.

- [TTL attempts](e4-ttl-trials.csv) and [summary](e4-ttl-summary.csv) compare three session/lease lifetime regimes. Default rows reuse the original E4 Fetcher observations with matching aliases. Short and long rows are separate trials.
- [Natural-load measurements](e6-natural.csv) and [time series](e6-natural-timeline.csv) contain 1 exploratory KEDA observation(s) with zero artificial parser delay. Recalculate desired replica-, Pod- and session-seconds in both windows from the samples.

From the repository root, install the pinned analysis dependency and reproduce the tables and figures using only these CSVs and the committed matrix. The command also compares the recalculated statistics and coordinates with the published tables.

```shell
python -m pip install -r experiments/requirements-analysis.txt
python scripts/p7_publish.py redraw
```

To create this directory again from the retained complete private evidence, run `python scripts/p7_publish.py pack`.
