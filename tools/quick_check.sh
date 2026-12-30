#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f SHA256SUMS || -e results/check_runs || -e results/pilot_runs || -e results/phase2_verification.json ]]; then echo 'Use a fresh trial copy.' >&2; exit 1; fi
bash experiments/run_benchmark.sh fixture results/phase2_verification.json
bash experiments/run_benchmark.sh check --datasets zipf_0.5_new_hot_key --methods selective --trials 1 --limit-batches 5
/usr/bin/python3 - <<'PY'
from pathlib import Path
import json
f=json.load(open('results/phase2_verification.json'))
assert f==dict(no_op_verified=True,no_op_rewritten_files=0,open_ends_verified=True,ranges_replaced=1,files_rewritten=2,unaffected_files=4,cumulative_pairs=33,pair_counts_and_checksums_verified=True)
r=json.load(open(next(Path('results/check_runs').glob('*.json'))))
assert [x['cumulative_pairs'] for x in r]==[1093704,1326162,1578353,1853372,5731445]
assert all(x['verified'] for x in r) and r[-1]['files_rewritten']==8 and r[-1]['layout_version']==2
print("PASS: fixture 33 pairs. Hot-key batch 4 verified 5,731,445 pairs, 8 files replaced, layout v2.")
PY
