# Rebuilding the input data

Start in the repository root with the environment from the README. Run these blocks in one Bash session. The optional single-dataset example goes into rebuilt/one.

## Shell for one-off Spark jobs

```bash
set -euo pipefail
export PYSPARK_PYTHON=/usr/bin/python3 PYSPARK_DRIVER_PYTHON=/usr/bin/python3
export SPARK_LOCAL_IP=127.0.0.1 OPENBLAS_NUM_THREADS=1
export SPARK_HOME="$PWD/.venv/Lib/site-packages/pyspark"
export PYTHONPATH="$PWD/src:$PWD/.venv/phase2-libs:$PWD/.venv/Lib/site-packages"
submit_join() { bash "$SPARK_HOME/bin/spark-submit" --master 'local[8]' --driver-memory 2g "$@"; }
mkdir -p rebuilt results data
submit_join src/phase0_smoke_join.py
submit_join src/phase0_selectivity_spike.py
```

Phase 0 evidence files are rewritten in the working copy. The spike requires the local Spark UI to be enabled. Compare the pairs and changed directories, not UUIDs, hashes across separate runs or exact milliseconds.

## Seeded synthetic data

```bash
submit_join src/generate_zipf.py --config experiments/zipf_synthetic.json --output data/zipf
# Alternatively, one dataset, using its own recorded seeds
submit_join src/generate_zipf.py --config reference/data/zipf/zipf_0.5_new_hot_key/parameters.json --output rebuilt/one
```

The generator tests the cumulative count before writing each dataset, refuses an existing output, and stops at the first count over 200,000,000. Preserve earlier outputs if interrupted. For each regenerated dataset compare config, seeds, boundaries, allocation and exact_cumulative_join_pairs_by_batch with reference/data/zipf/<name>/parameters.json. The four random streams for each exponent are defined in src/generate_zipf.py. The default harness assumes exactly ten arrivals and the fixed 100,000-key domain.

## TPC-H SF 1

The stored DBGEN provenance is in reference/data/tpch_sf1/parameters.json. Use the recorded repository and commit. A compiler, GNU make and Git are needed for this optional rebuild. Regenerate only within the separate working copy. The following reproduces the original gcc, LINUX, VECTORWISE, TPCH build choices. The published summary covers scale factor 1.

```bash
git clone https://github.com/databricks/tpch-dbgen.git rebuilt/dbgen-src
git -C rebuilt/dbgen-src checkout --detach 6985da461c641fd0d255b214f2d693f1bf08bc33
make -C rebuilt/dbgen-src CC=gcc DATABASE=VECTORWISE MACHINE=LINUX WORKLOAD=TPCH dbgen
mkdir rebuilt/tbl
export DSS_CONFIG="$PWD/rebuilt/dbgen-src"
(cd rebuilt/tbl && "$DSS_CONFIG/dbgen" -s 1 -T o)
submit_join src/load_realism_data.py tpch rebuilt/tbl --output data/tpch_sf1
```

Expect 1,500,000 orders, 6,001,215 line items and 6,001,215 date-aligned matches for orderkey. File names and Parquet partitioning details can differ by run. The loader records the pinned revision as a constant, so verify the actual checkout before generation.

## Clickstream

Clickstream Data for Online Shopping (2019), UCI Machine Learning Repository, [source](https://doi.org/10.24432/C5QK7X), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The project converts calendar fields to day, renames columns, writes daily click partitions, and derives unique day/product_code keys as the other side. The source CSV checksum is checked before the loader. No Avazu archive or credentials are needed.

```bash
curl -fL 'https://archive.ics.uci.edu/static/public/553/clickstream+data+for+online+shopping.zip' -o rebuilt/uci.zip
python3 -m zipfile -e rebuilt/uci.zip rebuilt/uci
csv='rebuilt/uci/e-shop clothing 2008.csv'
printf '%s  %s\n' fcc167bbd0badd4c9685bd8543097e318f8228e48075335db7cd781cee88115d "$csv" | sha256sum -c -
submit_join src/load_realism_data.py uci_clickstream "$csv" --output data/uci_clickstream
```

Expect 165,474 unique clicks and matches, 26,230 daily product rows and 135 daily counts. Compare exact_join_pairs_by_day with reference/data/uci_clickstream/parameters.json.
