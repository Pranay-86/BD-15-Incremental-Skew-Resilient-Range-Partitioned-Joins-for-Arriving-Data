# BD-15 Incremental Skew-Resilient Range-Partitioned Joins for Arriving Data

Big Data Analytics course 22AIE312. C Pranay Raj and G Shiva Sampath.

This snapshot contains the Spark implementation, experiment settings and reference measurements for the case study. The planner estimates work from the product of the two key frequencies and splits overloaded ranges at distinct keys. The Java tasks process incremental matches. Python checks cumulative counts and two row-identity checksums against full recomputation.

## Reference results

Start with [the full comparison](reference/results/full_summary.csv) and [the pilot decision](reference/results/pilot_decision.json). The 88 final configurations cover eight methods on eleven datasets. The pilot and extension covered 530 distinct replays with 5,830 successful batch checks, including warm-up trials. Across nine synthetic datasets the selective method replaced 90 historical fragments versus 31,044 for full replanning. Static remained competitive. The timings describe a single WSL2 host.

## Reproduce the study

Use Ubuntu 22.04 with /usr/bin/python3 version 3.10, python3.10-venv, a Java 17 JDK, curl, Git, gcc and make. Use a fresh clone in a Linux path without spaces.

1. Run `bash tools/setup.sh` from the root. It installs the reference packages locally, including PySpark 3.5.8, Py4J 0.10.9.9, NumPy 1.26.4 and PyArrow 19.0.1.
2. Follow [the input generation guide](tools/REGENERATE.md). Parameter records for all eleven inputs are in [reference/data](reference/data). The synthetic generator is [src/generate_zipf.py](src/generate_zipf.py). For a short test only the synthetic inputs are needed. Generate all inputs before running the full grid.
3. Run `bash tools/quick_check.sh`. Expect 33 fixture pairs and 5,731,445 pairs at the first drift arrival, with eight existing fragments replaced.
4. From the repository root, run the following in order.

```bash
bash experiments/run_benchmark.sh pilot
python3 src/analyze_benchmark.py pilot
cat results/pilot_decision.json
bash experiments/run_benchmark.sh full
python3 src/analyze_benchmark.py full
```

The analyzer selects a threshold from the new pilot and updates experiments/benchmark.json. The original pilot chose 2. Record any change. Use new work directories when changing inputs or methods because checkpoint filenames alone trigger reuse. Logs under results/spark-events are needed for analysis. Reference inputs and results are metadata, compressed figures and summaries. Generated Parquet, local environments and full event histories are excluded from version control.

## Data sources

- [Databricks TPC-H DBGEN](https://github.com/databricks/tpch-dbgen/tree/6985da461c641fd0d255b214f2d693f1bf08bc33), scale factor 1. The loader aligns line items by order date.
- [Clickstream Data for Online Shopping](https://doi.org/10.24432/C5QK7X), UCI Machine Learning Repository, 2019, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The loader builds calendar dates and derives one row per day and product code.
