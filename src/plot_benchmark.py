"""Render the case-study figures from verified measurements. Owners: Pranay and Shiva."""

import csv
from collections import defaultdict
import json
from pathlib import Path
from statistics import mean, median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


PROJECT = Path(__file__).resolve().parents[1]
RESULTS = PROJECT / "results"
CHARTS = RESULTS / "charts"
METHODS = {
    "selective": "Selective", "static": "Static", "full_replan": "Full replan", "defaults": "Spark default",
    "aqe": "Tuned AQE", "broadcast": "Broadcast", "salting": "Salting", "sampled": "Sampled",
}
COLORS = ["#0B7765", "#57788A", "#DA8D2B", "#D85A46", "#444E79", "#4095CB"]
DRIFTS = {
    "new_hot_key": "Single new hot key", "several_keys_one_range": "Five keys in one range",
    "drift_across_ranges": "Drift across ranges",
}


def collect_measurements():
    with (RESULTS / "full_summary.csv").open(encoding="utf-8", newline="") as stream:
        summary = list(csv.DictReader(stream))
    config = json.loads((PROJECT / "experiments" / "benchmark.json").read_text(encoding="utf-8"))
    decision = json.loads((RESULTS / "pilot_decision.json").read_text(encoding="utf-8"))
    with (RESULTS / "batch_metrics.jsonl").open(encoding="utf-8") as stream:
        all_batches = [json.loads(line) for line in stream]
    chosen = [r for r in all_batches if r["method"] != "selective" or r["threshold"] == decision["threshold"]]
    selected = [r for r in chosen if r["measured"] and r["batch"] and r["dataset"].startswith("zipf_")]
    if len(summary) != 88 or any(row["verified"] != "True" or int(row["measured_replays"]) != config["repeats"]
                                 for row in summary):
        raise ValueError("The full 11-dataset by 8-method evaluation did not verify")
    return summary, config, decision, all_batches, chosen, selected


def decorate(ax, xlabel, ylabel):
    ax.set(xlabel=xlabel, ylabel=ylabel)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#DAE4E9", linewidth=.65)
    ax.set_axisbelow(True)


def save(fig, name):
    fig.savefig(CHARTS / f"{name}.png", dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main():
    summary, config, decision, all_rows, chosen, measured = collect_measurements()
    CHARTS.mkdir(exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.labelcolor": "#17354D",
                         "xtick.color": "#314B5E", "ytick.color": "#314B5E"})
    anchor = "zipf_0.5_new_hot_key"
    line = {METHODS[method]: [median(r["imbalance_after"] for r in chosen
                                      if r["method"] == method and r["measured"] and r["batch"] == i
                                      and r["dataset"] == anchor) for i in range(11)]
            for method in ("selective", "static", "full_replan", "sampled")}
    fig, ax = plt.subplots(figsize=(7.6, 3.55), layout="constrained")
    for (label, values), color in zip(line.items(), COLORS):
        ax.plot(range(11), values, label=label, color=color, marker="o", markersize=3.4, linewidth=1.65)
    ax.axvspan(3.5, 10.25, color="#E2F2EC", alpha=.65)
    ax.set_xticks(range(11))
    ax.legend(ncol=2, frameon=False, fontsize=8, loc="upper left")
    decorate(ax, "Arrival batch (0 = initial load)", "Imbalance (maximum / mean)")
    save(fig, "imbalance_over_batches")

    components = defaultdict(list)
    for row in measured:
        components[row["method"]].append(row)
    labels = list(METHODS.values())
    stack = {
        "Join": [mean(r["join_s"] for r in components[m]) for m in METHODS],
        "Count refresh": [mean(r["estimate_refresh_s"] for r in components[m]) for m in METHODS],
        "Repartition": [mean(r["repartition_s"] for r in components[m]) for m in METHODS],
        "Ingest and overhead": [mean(r["batch_s"] - r["join_s"] - r["estimate_refresh_s"] - r["repartition_s"]
                                    for r in components[m]) for m in METHODS],
    }
    fig, ax = plt.subplots(figsize=(7.6, 3.6), layout="constrained")
    bottom = [0.0] * len(labels)
    for (part, values), color in zip(stack.items(), COLORS):
        ax.bar(labels, values, bottom=bottom, label=part, color=color)
        bottom = [a + b for a, b in zip(bottom, values)]
    ax.tick_params(axis="x", labelrotation=20, labelsize=8)
    ax.legend(ncol=2, frameon=False, fontsize=8)
    decorate(ax, "Method", "Mean seconds per arrival")
    save(fig, "time_by_method")

    scatter = {label: [(r["heaviest_range_top_key_share"] * 100, r["imbalance_after"])
                       for r in measured if r["method"] == "selective" and r["trial"] == 2 and r["batch"] >= 4
                       and r["dataset"].endswith(mode)] for mode, label in DRIFTS.items()}
    fig, ax = plt.subplots(figsize=(7.6, 3.55), layout="constrained")
    for (label, values), color in zip(scatter.items(), COLORS):
        xs, ys = zip(*values)
        ax.scatter(xs, ys, color=color, alpha=.73, s=23, label=label, edgecolor="white", linewidth=.3)
    ax.legend(frameon=False, fontsize=8)
    decorate(ax, "Top key's share of heaviest range (%)", "Residual imbalance (maximum / mean)")
    save(fig, "top_key_and_residual_imbalance")

    threshold_times = decision["pilot_median_replay_s"]
    sweep = {}
    for exponent in ("0.5", "1.0", "1.5"):
        values = []
        for threshold in config["thresholds"]:
            totals = defaultdict(float)
            for row in all_rows:
                if (row["dataset"].startswith(f"zipf_{exponent}_") and row["method"] == "selective"
                        and row["threshold"] == threshold and row["measured"] and row["batch"]):
                    totals[row["dataset"], row["trial"]] += row["batch_s"]
            values.append(median(totals.values()))
        sweep[exponent] = values
    fig, ax = plt.subplots(figsize=(7.6, 2.85), layout="constrained")
    for (exp, values), color in zip(sweep.items(), COLORS):
        ax.plot(config["thresholds"], values, label=f"Zipf {exp}", color=color, marker="o")
    ax.set_xticks(config["thresholds"])
    ax.legend(ncol=3, frameon=False, fontsize=8)
    decorate(ax, "Selection threshold", "Median replay seconds")
    save(fig, "threshold_sweep")

    zipf = [r for r in summary if r["dataset"].startswith("zipf_")]
    by_method = {m: [r for r in zipf if r["method"] == m] for m in METHODS}
    summary_fields = ("median_replay_s", "replay_iqr_s", "median_join_s", "median_refresh_s", "median_repartition_s",
                      "median_shuffle_bytes", "median_imbalance", "median_estimate_relative_l1")
    methods = {m: {f: median(float(r[f]) for r in by_method[m]) for f in summary_fields} for m in METHODS}
    by_dataset = {(r["dataset"], r["method"]): r for r in zipf}
    wins = {m: sum(float(r["median_replay_s"]) < float(by_dataset[r["dataset"], m]["median_replay_s"])
                   for r in by_method["selective"]) for m in METHODS if m != "selective"}
    wins_by_skew = {exp: sum(float(r["median_replay_s"]) < float(by_dataset[r["dataset"], "aqe"]["median_replay_s"])
                              for r in by_method["selective"] if r["dataset"].startswith(f"zipf_{exp}_"))
                    for exp in sweep}
    by_drift = {label: {m: median(float(r["median_replay_s"]) for r in by_method[m] if r["dataset"].endswith(mode))
                        for m in ("selective", "full_replan", "static")} for mode, label in DRIFTS.items()}
    real = {n: {r["method"]: {f: float(r[f]) for f in summary_fields} for r in summary if r["dataset"] == n}
            for n in config["realism"]}
    finished = [r for r in chosen if r["measured"] and r["batch"] == 10 and r["method"] == "selective"]
    checks = {r["dataset"]: r["cumulative_pairs"] for r in finished}
    metrics = {"threshold": decision["threshold"], "threshold_median_replay_s": threshold_times, "pilot": decision,
               "method_labels": METHODS, "methods": methods, "wins": wins, "wins_against_aqe_by_skew": wins_by_skew,
               "real": real, "by_drift": by_drift, "verified_pairs": checks, "benchmarks": len(summary),
               "verified_batches": len(all_rows), "measured_batches": sum(r["measured"] for r in all_rows),
               "range_task_correlation": [float(r["work_task_pearson_r"]) for r in by_method["selective"]
                                          if r["work_task_pearson_r"]],
               "range_task_samples": sum(int(r["work_task_samples"]) for r in by_method["selective"]),
               "rewritten_files": {m: sum(int(r["total_files_rewritten"]) for r in by_method[m])
                                   for m in ("selective", "static", "full_replan", "sampled")},
               "line": line, "stack": stack, "scatter": scatter, "sweep": sweep}
    (RESULTS / "report_metrics.json").write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
