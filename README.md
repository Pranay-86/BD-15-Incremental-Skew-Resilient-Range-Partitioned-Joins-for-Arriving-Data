# BD-15 · Incremental Skew-Resilient Range-Partitioned Joins for Arriving Data

**22AIE312 Big Data Analytics · Semester VI**

C Pranay Raj and G Shiva Sampath

[Read the case study (Word)](docs/BD-15_Case_Study_Final.docx) · [Results for all 88 configurations](reference/results/full_summary.csv) · [Rebuild the datasets](tools/REGENERATE.md)

When two tables grow, a few popular keys can leave one Spark task computing most of the matches. Can a join run faster if we update only the overloaded ranges and leave the rest of the data in place?

**The main finding** is that selective updates saved time against full replanning on all nine synthetic workloads. They beat a static layout on only two, and neither win involved a split. The experiment establishes the cost of rebuilding history and leaves the benefit of splitting an overloaded range unresolved.

## How the join works

1. Count each key on both inputs. A key with four rows on the left and three on the right contributes twelve matching pairs.
2. Divide the ordered key domain into 32 shared ranges using cumulative pair counts. Refresh the counts as new batches arrive.
3. Inspect ranges whose work exceeds twice the mean, the threshold selected by the [pilot](reference/results/pilot_decision.json). Split a flagged range only when distinct matching keys admit a cut. Rewrite its history and append new rows under the active layout.
4. Join new left rows with all current right rows, then earlier left rows with new right rows. This includes each new pair once.
5. Check the accumulated count and two row-identity checksums per key against a fresh calculation from the full inputs.

[Range planner](src/incremental_join.py) · [Java range tasks](src/RangeJoinTasks.java) · [Spark SQL comparisons](src/benchmark_joins.py) · [Experimental decisions](decision_log.md)

## Results

The pilot and extension produced **530 distinct replays and 5,830 successful batch checks**, including initial loads and discarded trials. The final grid contains eight methods on eleven datasets. Each replay time sums ten arrivals after the initial load. We discarded the first two trials and retained three.

| Method | Zipf median (s) | Median Zipf IQR (s) | TPC-H (s) | UCI (s) |
| --- | ---: | ---: | ---: | ---: |
| Exact selective | 1.492 | 0.198 | 11.299 | 0.926 |
| Static | 1.483 | 0.110 | 10.538 | **0.499** |
| Full replanning | 4.569 | 0.411 | 35.376 | 1.673 |
| Sampled selective | **1.409** | 0.112 | **9.832** | 1.031 |
| Spark defaults | 14.522 | 1.119 | 15.585 | 1.993 |
| Tuned AQE | 13.376 | 0.926 | 17.156 | 3.082 |
| Broadcast | 11.285 | 0.843 | 11.010 | 1.813 |
| Salting | 13.258 | 0.782 | 16.985 | 1.862 |

The Zipf columns summarize the nine dataset medians and nine within-dataset interquartile ranges separately. The TPC-H and UCI columns show the median of three measured replays each.

Exact selective planning superseded **90 historical fragments** on the measured synthetic arrivals, compared with **31,044** for full replanning. This count excludes new arrival files. In 150 of 189 drift observations, one key accounted for all the work in the heaviest range. A boundary between keys cannot divide that work.

![Imbalance over ten arrivals for a single rising key at Zipf exponent 0.5](reference/results/charts/imbalance_over_batches.png)

At arrival 4 a new hot key appears. The curves stay close because the same key dominates each layout. See the [pilot table](reference/results/pilot_summary.csv) and [remaining figures](reference/results/charts).

## Datasets

| Workload | Inputs and preprocessing | Reproduction materials |
| --- | --- | --- |
| Synthetic Zipf | Nine workloads combine exponents 0.5, 1.0 and 1.5 with three drift patterns. Both inputs redirect 10% of each arrival from batch 4. The generator checks the 200 million cumulative pair cap before writing. | [Generator](src/generate_zipf.py), [settings](experiments/zipf_synthetic.json), [seeds and counts](reference/data/zipf) |
| TPC-H SF 1 | Join 1,500,000 orders with 6,001,215 line items by order key. Each item inherits its parent order date. | [DBGEN 2.17.2 source](https://github.com/databricks/tpch-dbgen/tree/6985da461c641fd0d255b214f2d693f1bf08bc33), [parameters](reference/data/tpch_sf1/parameters.json) |
| UCI Clickstream Data for Online Shopping | Join 165,474 clicks with 26,230 derived daily product rows by calendar date and product code. | [UCI Machine Learning Repository, 2019](https://doi.org/10.24432/C5QK7X), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), [parameters](reference/data/uci_clickstream/parameters.json) |

The [loader](src/load_realism_data.py) prepares both additional datasets. The [replay harness](src/benchmark_data.py) groups their dates into eleven chronological windows.

## Reproduce the study

Use a fresh clone in a Linux path without spaces. The reference run used Ubuntu 22.04 under WSL2, Spark 3.5.8, Hadoop 3.3.4, `local[8]` and a 2 GiB driver heap. Install a Java 17 JDK, Python 3.10 at `/usr/bin/python3`, `python3.10-venv`, curl, Git, GCC and GNU Make.

### Quick check

Run these commands from the repository root in Bash. Setup installs PySpark 3.5.8, Py4J 0.10.9.9, NumPy 1.26.4 and PyArrow 19.0.1 locally. The generator below creates the nine synthetic inputs needed for the pilot.

```bash
bash tools/setup.sh
export PYSPARK_PYTHON=/usr/bin/python3 PYSPARK_DRIVER_PYTHON=/usr/bin/python3
export SPARK_LOCAL_IP=127.0.0.1 OPENBLAS_NUM_THREADS=1
export SPARK_HOME="$PWD/.venv/Lib/site-packages/pyspark"
export PYTHONPATH="$PWD/src:$PWD/.venv/phase2-libs:$PWD/.venv/Lib/site-packages"
mkdir -p data results
bash "$SPARK_HOME/bin/spark-submit" --master 'local[8]' --driver-memory 2g \
  src/generate_zipf.py --config experiments/zipf_synthetic.json --output data/zipf
bash tools/quick_check.sh
```

The fixture should report 33 pairs. At the first drift arrival the single-key test should report 5,731,445 cumulative pairs, eight replaced files and layout version 2.

### Full evaluation

Follow the [input generation guide](tools/REGENERATE.md) in one Bash session. Run its shell setup, TPC-H and clickstream blocks. Skip synthetic generation if you completed the quick check. Then run the pilot and the extension in order.

```bash
bash experiments/run_benchmark.sh pilot
python3 src/analyze_benchmark.py pilot
cat results/pilot_decision.json
bash experiments/run_benchmark.sh full
python3 src/analyze_benchmark.py full
```

The pilot analyzer updates [the benchmark settings](experiments/benchmark.json). Preserve the event logs under `results/spark-events/` for analysis. The runner skips completed replay files, so use a fresh working copy when changing inputs, methods or settings. Compare the new `results/full_summary.csv` with the [reference results](reference/results/full_summary.csv).

## Interpretation and scope

The range methods use a Java kernel, driver-side Parquet writes and a 256 MiB local cache. The SQL methods use prepared snapshots. The timings include those implementation differences. The single-host measurements cannot establish a distributed speedup. The checksums provide evidence about pair identities but collisions remain possible.

The repository includes the code, experiment configuration, report, parameter records, summary tables and charts. The generated Parquet data, full event histories and local environments stay outside version control.
