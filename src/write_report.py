"""Write the case-study PDF from the verified benchmark tables. Owners: Pranay and Shiva."""

from html import escape
import json
from pathlib import Path
from statistics import median

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
OUT = ROOT / "output" / "pdf"
NAVY = colors.HexColor("#102437")
TEAL = colors.HexColor("#0B7765")
MUTED = colors.HexColor("#496172")
PALE = colors.HexColor("#EBF3F3")


def title_font():
    windows = Path("C:/Windows/Fonts")
    if windows.exists():
        pdfmetrics.registerFont(TTFont("Report", windows / "arial.ttf"))
        pdfmetrics.registerFont(TTFont("ReportBold", windows / "arialbd.ttf"))
        pdfmetrics.registerFontFamily("Report", normal="Report", bold="ReportBold")
        return "Report", "ReportBold"
    return "Helvetica", "Helvetica-Bold"


FONT, BOLD = title_font()
STYLES = {
    "title": ParagraphStyle("title", fontName=BOLD, fontSize=33, leading=39, textColor=NAVY, spaceAfter=18),
    "section": ParagraphStyle("section", fontName=BOLD, fontSize=23, leading=27, textColor=NAVY, spaceAfter=13),
    "heading": ParagraphStyle("heading", fontName=BOLD, fontSize=12, leading=15, textColor=TEAL,
                              spaceBefore=10, spaceAfter=5),
    "text": ParagraphStyle("text", fontName=FONT, fontSize=10.5, leading=15.5, textColor=NAVY,
                           spaceAfter=8, alignment=TA_LEFT),
    "muted": ParagraphStyle("muted", fontName=FONT, fontSize=9, leading=13, textColor=MUTED, spaceAfter=9),
    "kicker": ParagraphStyle("kicker", fontName=BOLD, fontSize=9, leading=13, textColor=TEAL, spaceAfter=12),
}


def p(value, style="text"):
    return Paragraph(value, STYLES[style])


def table(data, widths):
    result = Table(data, colWidths=widths, hAlign="LEFT")
    result.setStyle(TableStyle([
        ("FONTNAME", (0, 0), (-1, 0), BOLD), ("FONTNAME", (0, 1), (-1, -1), FONT),
        ("FONTSIZE", (0, 0), (-1, -1), 9), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("TEXTCOLOR", (0, 1), (-1, -1), NAVY), ("BACKGROUND", (0, 0), (-1, 0), NAVY),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, PALE]),
        ("ALIGN", (1, 0), (-1, -1), "RIGHT"), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 7), ("BOTTOMPADDING", (0, 0), (-1, -1), 7),
        ("LEFTPADDING", (0, 0), (-1, -1), 8), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
    ]))
    return result


def chart(name, caption, width=495):
    path = RESULTS / "charts" / f"{name}.png"
    w, h = ImageReader(str(path)).getSize()
    return [Image(str(path), width=width, height=width * h / w), p(caption, "muted")]


def footer(canvas, document):
    canvas.saveState()
    canvas.setStrokeColor(colors.HexColor("#DCE8EE"))
    canvas.line(49, 42, A4[0] - 49, 42)
    canvas.setFont(FONT, 8)
    canvas.setFillColor(MUTED)
    canvas.drawString(49, 29, "Big Data Analytics   /   Incremental range joins")
    canvas.drawRightString(A4[0] - 49, 29, str(document.page))
    canvas.restoreState()


def main():
    m = json.loads((RESULTS / "report_metrics.json").read_text(encoding="utf-8"))
    plan = m["pilot"]
    key_groups = plan["dominant_key_groups"]
    fully = key_groups["single_key"]
    mixed = key_groups["mixed"]
    methods, labels = m["methods"], m["method_labels"]
    exact, sampled = methods["selective"], methods["sampled"]
    best = min(methods, key=lambda key: methods[key]["median_replay_s"])
    correlation = m["range_task_correlation"]
    tpc, clicks = m["verified_pairs"]["tpch_sf1"], m["verified_pairs"]["uci_clickstream"]
    doc_title = "Incremental Skew-Resilient Range-Partitioned Joins for Arriving Data"
    frozen = ("A few heavily used join keys can delay a Spark join even when input sizes look balanced. "
              "For an equijoin, each key's match count is the product of its frequencies in the two inputs. "
              "As new batches arrive, an existing range layout can leave a few tasks with most of the join work. "
              "The method refreshes estimates for both inputs and repartitions only the affected ranges while "
              "preserving exact matches and duplicate counts, to reduce batch join time by avoiding unnecessary "
              "replanning and data movement. Core metric: W_r = Σ f_R(k)·f_S(k) per range; imbalance = max W_r / mean W_r.")
    story = [p("BIG DATA ANALYTICS CASE STUDY", "kicker"), p(doc_title, "title"),
             p("C Pranay Raj and G Shiva Sampath   /   22AIE312   /   December 2026", "muted"), Spacer(1, 14),
             p("What the evaluation showed", "heading"),
             p(f"The full evaluation covered <b>{m['benchmarks']} dataset-method configurations</b>. All "
               f"{m['verified_batches']:,} recorded batch checks matched the exact oracle in counts and both "
               f"row-ID checksums. On the nine Zipf datasets, the selective method rewrote "
               f"{m['rewritten_files']['selective']:,} files across the measured arrivals, and full replanning "
               f"rewrote {m['rewritten_files']['full_replan']:,}."),
             p(f"At the pilot-selected threshold of <b>{m['threshold']:g}</b>, selective won "
               f"{m['wins']['full_replan']}/9 replay comparisons against full replanning, "
               f"{m['wins']['static']}/9 against static, and {m['wins']['aqe']}/9 against tuned AQE. "
               f"{labels[best]} had the lowest median of the nine per-dataset replay medians "
               f"at {methods[best]['median_replay_s']:.2f} seconds."),
             p("Problem statement", "heading"), p(escape(frozen)),
             p("Reading guide", "heading"),
             p("The pilot uses synthetic Zipf data for skew conclusions. TPC-H SF 1 and the UCI clickstream test "
               "correctness and execution on realistic inputs. The accompanying decision log records the environment, "
               "dataset decisions, and how the pilot evidence determined the final evaluation configuration."), PageBreak()]

    story.extend([p("Method and verification", "section"),
                  p("Both inputs grow. Every arrival joins against the full accumulated input on the other side. "
                    "The two arrival directions are combined once per new match by joining new R with all S, "
                    "then previous R with new S. The initial layout uses 32 equal-work quantile ranges with open ends."),
                  p("Exact frequencies estimate the count of candidate pairs per range. The trigger compares each "
                    "range with a multiple of average range work. An overloaded range can split at distinct key cuts "
                    "into up to eight child ranges per update. "
                    "The same versioned map serves both inputs. Unaffected Parquet files keep their paths. An "
                    "indivisible key stays in one range."),
                  p("The timed joins process pairs and emit per-key counts plus two checksums over the row IDs. "
                    "Full recomputation independently aggregates each accumulated raw input by key. It computes the "
                    "same checksum sums algebraically and checks every key against the incremental result. A row-ID "
                    "mismatch can therefore fail verification even when counts agree. The separate no-op fixture preserved "
                    "the layout version and rewrote zero files."),
                  p("Inputs and run policy", "heading"),
                  table([["Input family", "Configurations", "Arrival batching"],
                         ["Zipf 0.5 / 1.0 / 1.5", "9", "Initial load + 10 arrivals"],
                         ["TPC-H SF 1", "1", "11 chronological windows"],
                         ["UCI online shopping clickstream", "1", "11 chronological windows"]], [205, 115, 175]),
                  Spacer(1, 10),
                  p("Each benchmark configuration ran five times. The first replay warmed up the system, the second "
                    "was discarded, and the last three were measured. A replay total sums its ten arrivals. The "
                    "tables report the median and interquartile range (IQR). The full evaluation reuses pilot "
                    "measurements for the unchanged Zipf configurations."),
                  p("Execution environment", "heading"),
                  p("Ubuntu 22.04 on WSL2, Spark 3.5.8, Hadoop 3.3.4, OpenJDK 17, local[8], and a 2 GiB driver heap. "
                    "The host has eight physical cores and sixteen logical threads. "
                    "The range methods share a JVM Spark task and a bounded cache of immutable local Parquet fragments. "
                    "The SQL baselines use Spark DataFrames. Spark event logs retain per-task time and shuffle metrics."),
                  p("Related work", "heading"),
                  p("The project literature review connects physical co-partitioning in PAC-Tree, heavy-hitter "
                    "prediction in Flow-Join++, and the rewrite-cost trade-off in workload-aware incremental reclustering. "
                    "This study measures the cost of changing only the affected ranges as rows arrive."),
                  PageBreak()])

    story.extend([p("Pilot evidence", "section"),
                  *chart("threshold_sweep", "Median of measured replay totals within each Zipf exponent. Each series pools its three drift settings."),
                  p("Selective updates by drift type", "heading"),
                  table([["Drift type", "Selective (s)", "Static (s)", "Full replan (s)"]]
                        + [[drift, f"{d['selective']:.2f}", f"{d['static']:.2f}", f"{d['full_replan']:.2f}"]
                           for drift, d in m["by_drift"].items()], [195, 100, 100, 100]),
                  Spacer(1, 9),
                  p(f"The work-to-task-duration Pearson correlation had a median of {median(correlation):.2f} "
                    f"across the nine selected-threshold configurations ({m['range_task_samples']:,} range tasks). "
                    "Task times also include Parquet reads, scheduling and local CPU contention." if correlation else
                    "The range task records did not support a Pearson estimate."),
                  p("Selective beat tuned AQE in " + ", ".join(f"{v}/3 at exponent {k}" for k, v in
                                                             m["wins_against_aqe_by_skew"].items()) + ". AQE "
                    "used a 3.0× median partition factor, 128 KiB skew threshold, and 64 KiB advisory size. "
                    "Broadcast conversion was disabled in that tuned configuration to exercise shuffle-side skew handling."),
                  PageBreak(), p("Where a single key limits splitting", "section"),
                  *chart("imbalance_over_batches", "Zipf 0.5 with one new hot key. Shading marks the injection from batch 4."),
                  *chart("top_key_and_residual_imbalance", "Selected threshold, one measured replay, 63 drift-batch observations."),
                  p(f"Both dominant-key share quartiles reached 100%. In {fully['observations']} of "
                    f"{fully['observations'] + mixed['observations']} drift observations across the measured replays, "
                    "one key supplied all the heaviest range's work. Those observations had a median residual "
                    f"imbalance of {fully['median_residual_imbalance']:.2f} and a median change of "
                    f"{fully['median_imbalance_change']:+.2f}. The remaining group still had a median top-key share "
                    f"of {mixed['median_share']:.1%}. The separate salted baseline tests splitting hot-key work."),
                  PageBreak()])

    story.extend([p("Full evaluation", "section"),
                  *chart("time_by_method", "Pooled mean over the nine Zipf datasets, ten arrivals, and three measured replays per method."),
                  table([["Method", "Replay (s)", "IQR (s)", "Shuffle / batch", "Imbalance"]]
                        + [[labels[k], f"{x['median_replay_s']:.2f}", f"{x['replay_iqr_s']:.2f}",
                            f"{x['median_shuffle_bytes'] / 1024:,.0f} KiB", f"{x['median_imbalance']:.2f}"]
                           for k, x in methods.items()], [143, 81, 70, 115, 86]), Spacer(1, 8),
                  p("Each table cell is the median across nine dataset summaries. Shuffle counts sum Spark-reported "
                    "reads and writes, and exclude direct driver Parquet I/O. Rewrites count existing Parquet fragments "
                    "replaced by a layout change. Fresh arrivals have a separate file count.", "muted"),
                  p("Sampling loss against the oracle", "heading"),
                  p(f"A deterministic 10% sample on each input gave {sampled['median_estimate_relative_l1']:.1%} "
                    f"median relative absolute range-work error. Median refresh time per batch was "
                    f"{sampled['median_refresh_s'] * 1000:.1f} ms sampled and {exact['median_refresh_s'] * 1000:.1f} ms "
                    f"with exact counts. The corresponding replay medians were {sampled['median_replay_s']:.2f} s "
                    f"and {exact['median_replay_s']:.2f} s. Replays use the same deterministic sample for each dataset. "
                    "The sample guides layout decisions. All input rows still join."),
                  PageBreak()])

    story.extend([p("Realism and limitations", "section"),
                  p(f"All eight methods verified the final TPC-H SF 1 count of <b>{tpc:,}</b> and the UCI clickstream "
                    f"count of <b>{clicks:,}</b>. TPC-H joins line items to unique order keys. The clickstream "
                    "joins clicks to one product record per date and product code. These many-to-one workloads "
                    "test correctness under different key distributions."),
                  table([["Method", "TPC-H replay (s)", "UCI replay (s)"]]
                        + [[label, f"{m['real']['tpch_sf1'][k]['median_replay_s']:.2f}",
                            f"{m['real']['uci_clickstream'][k]['median_replay_s']:.2f}"]
                           for k, label in labels.items()], [183, 156, 156]), Spacer(1, 9),
                  p("Published day boundaries are preserved in the input data. Evaluation groups adjacent days into "
                    "eleven windows to compare entire datasets under the same number of arrivals. A local machine "
                    "cannot establish cross-node traffic or cluster speedups. Range splitting can change the number "
                    "of ranges, so its maximum-to-mean work ratio depends on both the heaviest range and the new "
                    "denominator. SQL uses a different join engine from the three exact range methods. The local "
                    "wall-clock comparison includes that implementation effect. Benchmarks project join keys and row "
                    "identity tokens, which limits conclusions about wide payloads."),
                  p("Reproduce and inspect", "heading"),
                  p("Start with <b>decision_log.md</b> for source download, generator configuration and run decisions. "
                    "Use <b>experiments/run_benchmark.sh</b> for the fixture, pilot and full evaluation. The evidence "
                    "includes <b>pilot_summary.csv</b>, <b>full_summary.csv</b>, the batch metrics table, and raw Spark events."),
                  p("References", "heading"),
                  p('Apache Spark 3.5.8, <link href="https://spark.apache.org/docs/3.5.8/sql-performance-tuning.html" color="#0B7765">SQL Performance Tuning</link>. '
                    'UCI Machine Learning Repository, <link href="https://doi.org/10.24432/C5QK7X" color="#0B7765">Clickstream Data for Online Shopping</link> (2019), CC BY 4.0. '
                    'TPC-H SF 1 data generated using the pinned <link href="https://github.com/databricks/tpch-dbgen" color="#0B7765">DBGEN source</link>. '
                    'C Pranay Raj and G Shiva Sampath, <i>Literature Review</i>, pp. 1-3.', "muted")])
    OUT.mkdir(parents=True, exist_ok=True)
    pdf = SimpleDocTemplate(str(OUT / "incremental_range_join_report.pdf"), pagesize=A4, title=doc_title,
                            author="Pranay and Shiva", topMargin=45, bottomMargin=54,
                            leftMargin=48, rightMargin=48)
    pdf.build(story, onFirstPage=footer, onLaterPages=footer)


if __name__ == "__main__":
    main()
