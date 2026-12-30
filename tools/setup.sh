#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f SHA256SUMS || -d results/pilot_runs || -e .venv ]]; then echo 'Use a fresh trial copy made by new_work.py.' >&2; exit 1; fi
for cmd in java javac jar curl; do command -v "$cmd"; done
/usr/bin/python3 -c 'import sys; assert sys.version_info[:2]==(3,10), "Reference environment requires /usr/bin/python3 3.10"'
/usr/bin/python3 -m venv .installer
.installer/bin/python -m pip install --target .venv/Lib/site-packages pyspark==3.5.8 py4j==0.10.9.9
.installer/bin/python -m pip install --target .venv/phase2-libs numpy==1.26.4 pyarrow==19.0.1
PYTHONPATH="$PWD/.venv/phase2-libs:$PWD/.venv/Lib/site-packages" /usr/bin/python3 -c 'import numpy,pyarrow,pyspark,py4j; print(numpy.__version__,pyarrow.__version__,pyspark.__version__,py4j.__version__)'
