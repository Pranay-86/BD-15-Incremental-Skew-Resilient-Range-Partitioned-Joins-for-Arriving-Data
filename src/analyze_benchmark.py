"""Build the measured pilot decision and evaluation tables. Owners: Pranay and Shiva."""

import argparse
from collections import defaultdict
import csv
import json
from math import sqrt
from pathlib import Path
from statistics import median, quantiles


PROJECT = Path(__file__).resolve().parents[1]
RESULTS = PROJECT / "results"


def read_runs(phase):
    return [row for path in sorted((RESULTS / f"{phase}_runs").glob("*.json"))
            for row in json.loads(path.read_text(encoding="utf-8"))]


def events(path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def instrument(rows):
    index = {(row["application_id"], row["group"]): row for row in rows}
    files = {path.name.removesuffix(".inprogress"): path for path in (RESULTS / "spark-events").glob("local-*")}
    with (RESULTS / "task_metrics.jsonl").open("w", encoding="utf-8") as task_output:
        for application in sorted({row["application_id"] for row in rows}):
            active = {}
            for event in events(files[application]):
                event_type = event["Event"]
                if event_type == "SparkListenerJobStart":
                    group = (event.get("Properties") or {}).get("spark.jobGroup.id")
                    if (application, group) in index:
                        active.update((stage, group) for stage in event["Stage IDs"] if stage not in active)
                if event_type != "SparkListenerTaskEnd" or event["Stage ID"] not in active:
                    continue
                task = event["Task Info"]
                if task["Failed"] or task["Killed"]:
                    continue
                group = active[event["Stage ID"]]
                metrics = event.get("Task Metrics") or {}
                read = metrics.get("Shuffle Read Metrics", {})
                read_bytes = read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0)
                written = metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                record = index[application, group]
                record["shuffle_read_bytes"] += read_bytes
                record["shuffle_written_bytes"] += written
                record["join_task_count"] += 1
                ranges = record["join_task_ranges"]
                part = task["Index"]
                rid = ranges[part] if part < len(ranges) else None
                duration = task["Finish Time"] - task["Launch Time"]
                output = {"application_id": application, "group": group, "stage": event["Stage ID"],
                          "partition": part, "range_id": rid, "duration_ms": duration,
                          "shuffle_read_bytes": read_bytes, "shuffle_written_bytes": written}
                task_output.write(json.dumps(output) + "\n")
                if rid is not None:
                    record["range_task_ms"][rid] = duration


def correlation(points):
    if len(points) < 2:
        return None
    xs, ys = zip(*points)
    xmean, ymean = sum(xs) / len(xs), sum(ys) / len(ys)
    dx, dy = [x - xmean for x in xs], [y - ymean for y in ys]
    denominator = sqrt(sum(x*x for x in dx) * sum(y*y for y in dy))
    return sum(x*y for x, y in zip(dx, dy)) / denominator if denominator else None


def iqr(values):
    q1, _, q3 = quantiles(values, n=4, method="inclusive")
    return q3 - q1


def write_csv(path, rows):
    if rows:
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def group_rows(rows):
    grouped = defaultdict(list)
    for row in rows:
        if row["measured"] and row["batch"] > 0:
            grouped[row["dataset"], row["method"], row["threshold"]].append(row)
    return grouped


def summarize(rows):
    result = []
    for (dataset, method, threshold), group in group_rows(rows).items():
        points = []
        for row in group:
            after = dict(zip(row["range_ids"], row["work_by_range"]))
            points.extend((after[rid], time) for rid, time in row["range_task_ms"].items())
        totals = defaultdict(float)
        for row in group:
            totals[row["trial"]] += row["batch_s"]
        total_values = list(totals.values())
        result.append({
            "dataset": dataset, "method": method, "threshold": threshold, "batch_samples": len(group),
            "measured_replays": len(totals), "verified": all(r["verified"] for r in group),
            "median_replay_s": median(total_values), "replay_iqr_s": iqr(total_values) if len(total_values) > 1 else 0,
            "median_batch_s": median(r["batch_s"] for r in group),
            "batch_iqr_s": iqr([r["batch_s"] for r in group]) if len(group) > 1 else 0,
            "median_join_s": median(r["join_s"] for r in group),
            "median_refresh_s": median(r["estimate_refresh_s"] for r in group),
            "median_repartition_s": median(r["repartition_s"] for r in group),
            "median_shuffle_bytes": median(r["shuffle_read_bytes"] + r["shuffle_written_bytes"] for r in group),
            "median_imbalance": median(r["imbalance_after"] for r in group),
            "median_top_key_share": median(r["heaviest_range_top_key_share"] for r in group),
            "median_estimate_relative_l1": median(r["estimated_work_relative_l1"] for r in group),
            "total_ranges_moved": sum(r["ranges_moved"] for r in group),
            "total_files_rewritten": sum(r["files_rewritten"] for r in group),
            "work_task_pearson_r": correlation(points), "work_task_samples": len(points),
        })
    return result


def select_threshold(rows, summary, config):
    timings = defaultdict(list)
    for row in summary:
        if row["method"] == "selective":
            timings[row["threshold"]].append(row["median_replay_s"])
    expected = len(list((PROJECT / "data" / "zipf").glob("*/parameters.json")))
    if len(timings) != len(config["thresholds"]) or any(len(samples) != expected for samples in timings.values()):
        raise ValueError("Pilot grid is incomplete")
    scored = {threshold: median(samples) for threshold, samples in timings.items()}
    best = min(scored, key=scored.get)
    selected = [row for row in rows if row["method"] == "selective" and row["threshold"] == best
                and row["measured"] and row["batch"] >= 4]
    shares = sorted(row["heaviest_range_top_key_share"] for row in selected)
    low, _, high = quantiles(shares, n=4, method="inclusive")
    share_groups = {}
    for name, cohort in (("mixed", [r for r in selected if r["heaviest_range_top_key_share"] < 1.0]),
                         ("single_key", [r for r in selected if r["heaviest_range_top_key_share"] == 1.0])):
        if cohort:
            share_groups[name] = {"observations": len(cohort),
                                  "median_share": median(r["heaviest_range_top_key_share"] for r in cohort),
                                  "median_residual_imbalance": median(r["imbalance_after"] for r in cohort),
                                  "median_imbalance_change": median(r["imbalance_after"] - r["imbalance_before"]
                                                                    for r in cohort)}
    return {"threshold": best, "pilot_median_replay_s": scored, "share_lower_quartile": low,
            "share_upper_quartile": high, "dominant_key_groups": share_groups}


def record_decision(decision, summary, config):
    path = PROJECT / "decision_log.md"
    current = path.read_text(encoding="utf-8")
    heading = "## Phase 6 pilot decision"
    if heading in current:
        return
    threshold = decision["threshold"]
    source = {(row["dataset"], row["method"], row["threshold"]): row for row in summary}
    entries = [row for row in summary if row["method"] == "selective" and row["threshold"] == threshold]
    better = {method: sum(row["median_replay_s"] < source[row["dataset"], method, None]["median_replay_s"]
                          for row in entries) for method in ("static", "full_replan", "aqe")}
    ranking = ", ".join(f"{float(k):g} at {v:.3f} s" for k, v in decision["pilot_median_replay_s"].items())
    groups = decision["dominant_key_groups"]
    fully = groups.get("single_key", {})
    share_text = (f"A single key accounted for all of the heaviest range's work in {fully['observations']} of "
                  f"{sum(g['observations'] for g in groups.values())} drift observations. Those cases had median "
                  f"residual imbalance {fully['median_residual_imbalance']:.2f} and median imbalance change "
                  f"{fully['median_imbalance_change']:+.2f}. " if fully else "")
    with path.open("a", encoding="utf-8") as stream:
        stream.write(f"\n{heading}\n\n"
                     f"The continuation was authorized without routine pauses. The pilot rule selects threshold "
                     f"**{threshold:g}** for the full evaluation. Across the nine Zipf datasets, the median of the "
                     f"per-dataset median replay times was {ranking}. Each replay contains ten arrivals after the initial load.\n\n"
                     f"At threshold {threshold:g}, selective was faster in {better['full_replan']}/9 datasets versus full "
                     f"replanning, {better['static']}/9 versus static layout, and {better['aqe']}/9 versus tuned AQE. "
                     f"The dominant-key share quartiles were {decision['share_lower_quartile']:.1%} and "
                     f"{decision['share_upper_quartile']:.1%}. {share_text}Retain the original exact-key range method "
                     f"and test salting separately to measure the value of splitting hot-key work.\n\n"
                     f"The Phase 7 estimator uses independent deterministic {config['sample_rate']:.0%} Bernoulli row "
                     f"samples on the two inputs. This preserves a simple frequency-product estimator and lets the exact "
                     f"oracle measure range-work error. Input rows and join verification remain exact. Full evaluation on "
                     f"the two realism datasets uses eleven contiguous chronological windows covering every source row.\n\n"
                     f"Evidence is in `results/pilot_summary.csv` (rows identified by dataset, method and threshold), "
                     f"`results/pilot_decision.json`, and `results/batch_metrics.jsonl`.\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("pilot", "full"))
    args = parser.parse_args()
    configuration_path = PROJECT / "experiments" / "benchmark.json"
    config = json.loads(configuration_path.read_text(encoding="utf-8"))
    pilot = read_runs("pilot")
    full = read_runs("full") if args.phase == "full" else []
    for row in pilot + full:
        row.update(shuffle_read_bytes=0, shuffle_written_bytes=0, join_task_count=0, range_task_ms={})
        actual, estimate = row["work_by_range"], row["estimated_work_by_range"]
        row["estimated_work_relative_l1"] = (sum(abs(a - b) for a, b in zip(actual, estimate)) / sum(actual)
                                             if sum(actual) else 0.0)
    instrument(pilot + full)
    with (RESULTS / "batch_metrics.jsonl").open("w", encoding="utf-8") as stream:
        for row in pilot + full:
            stream.write(json.dumps(row) + "\n")
    pilot_summary = summarize(pilot)
    write_csv(RESULTS / "pilot_summary.csv", pilot_summary)
    expected = len(list((PROJECT / "data" / "zipf").glob("*/parameters.json"))) * (
        len(config["pilot_methods"]) + len(config["thresholds"]) - 1)
    if len(pilot_summary) != expected or not all(row["verified"] and row["measured_replays"] == config["repeats"]
                                               for row in pilot_summary):
        raise ValueError("Pilot is incomplete, or one or more replays failed verification")
    if args.phase == "pilot":
        decision = select_threshold(pilot, pilot_summary, config)
        (RESULTS / "pilot_decision.json").write_text(json.dumps(decision, indent=2) + "\n", encoding="utf-8")
        config["selected_threshold"] = decision["threshold"]
        configuration_path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
        record_decision(decision, pilot_summary, config)
        print(json.dumps(decision, indent=2))
    else:
        eligible = [row for row in pilot if row["method"] in config["reuse_pilot"] and
                    (row["method"] != "selective" or row["threshold"] == config["selected_threshold"])]
        write_csv(RESULTS / "full_summary.csv", summarize(eligible + full))


if __name__ == "__main__":
    main()
