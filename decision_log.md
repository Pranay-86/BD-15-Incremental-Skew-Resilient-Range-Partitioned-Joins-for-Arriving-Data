# BD-15 experimental decisions

The Phase 0 file test justified continuing with selective range rewrites. The approved runtime was Ubuntu 22.04 on WSL2 with Spark 3.5.8, Hadoop 3.3.4, local[8] and a 2 GiB driver heap. Both inputs grow. Each arrival joins against accumulated data, with each new pair included once.

The generator checks an upper bound of 200 million cumulative pairs before publishing each synthetic dataset. The other inputs are TPC-H at scale factor 1 and UCI Clickstream Data for Online Shopping. The test uses exact per-key counts and two pair checksums. Sampling affects layout estimates only.

## Phase 6 pilot decision

The median of nine dataset replay medians was 1.604 s at threshold 1.5, 1.492 s at 2 and 1.723 s at 3. The reference run used 2. All nine comparisons with full replanning favored selective planning. Both wins over static occurred on datasets with zero replacements. See reference/results/pilot_decision.json and reference/results/full_summary.csv.
