"""Check before/after semantic parity and render the measured performance results."""

import argparse
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_bytes())


def delta(before, after):
    return f"{(after['median_seconds'] / before['median_seconds'] - 1):+.1%}"


def timing(value, scale):
    samples = value["samples_seconds"]
    return f"{scale * value['median_seconds']:.3f} [{scale * min(samples):.3f}, {scale * max(samples):.3f}]"


def compare_measurements(before, after):
    hardware = lambda measurements: {key: value for key, value in measurements["environment"].items()
                                     if key != "source_sha256"}
    if hardware(before) != hardware(after):
        raise ValueError("Benchmark environments differ.")
    results = []
    for old, new in zip(before["comparisons"], after["comparisons"], strict=True):
        # Parquet container sizes can vary with harmless writer metadata. Compare logical evidence.
        fields = ("rows_per_side", "variant", "strategy", "report_sha256", "source_only_rows", "target_only_rows")
        if any(old[field] != new[field] for field in fields):
            raise ValueError(f"Comparison output changed for {old['rows_per_side']}/{old['variant']}.")
        results.append((old, new))
    return results


def tables(before, after, pairs):
    output = [
        "# Performance measurements", "",
        "Timing columns show median [minimum, maximum]. Negative change indicates a shorter median.", "",
        "| Local operation | Baseline (ms) | Optimized (ms) | Median change |",
        "| --- | ---: | ---: | ---: |",
    ]
    labels = {
        "upload_and_parse_distinct_bundles": "Upload and parse a distinct source bundle",
        "repeated_workflow_ir": "Request IR for the same parsed source",
        "generate_package_same_pipeline": "Generate a new package for the same source",
        "local_worker_cold_start_and_verification": "Start a fresh worker, execute, compare, and save report",
    }
    for name, label in labels.items():
        old, new = before["pipelines"][name], after["pipelines"][name]
        output.append(f"| {label} | {timing(old, 1000)} | {timing(new, 1000)} | {delta(old, new)} |")
    output.extend([
        "", "| Rows per side | Candidate | Strategy | Source Parquet bytes | Candidate Parquet bytes | Baseline (s) | Optimized (s) | Median change |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ])
    for old, new in pairs:
        output.append(
            f"| {old['rows_per_side']:,} | {old['variant']} | {old['strategy']} | {old['left_parquet_bytes']:,} | "
            f"{old['right_parquet_bytes']:,} | {timing(old, 1)} | {timing(new, 1)} | {delta(old, new)} |"
        )
    output.extend(["", "Every before/after pair has the same strategy and complete comparison-report SHA-256."])
    return "\n".join(output) + "\n"


def chart(pairs, path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    figure, axis = plt.subplots(figsize=(9.5, 5.3), layout="constrained")
    labels = [f"{old['rows_per_side']:,} · {old['variant']}" for old, _ in pairs]
    for index, (name, color) in enumerate((("Baseline", "#536c83"), ("Optimized", "#217753"))):
        times = [pair[index]["median_seconds"] for pair in pairs]
        bars = axis.barh(
            [row + (index - 0.5) * 0.34 for row in range(len(labels))],
            times, height=0.31, color=color, label=name,
        )
        axis.bar_label(bars, fmt="%.2f", padding=4, fontsize=9)
    axis.set(yticks=list(range(len(labels))), yticklabels=labels)
    axis.set_xlim(0, max(row["median_seconds"] for pair in pairs for row in pair) * 1.17)
    axis.invert_yaxis()
    axis.set_xlabel("Median verification time (seconds)")
    axis.grid(axis="x", color="#dce4eb")
    axis.set_axisbelow(True)
    axis.spines[["top", "right", "left"]].set_visible(False)
    axis.legend(loc="lower left", bbox_to_anchor=(0, 1.015), ncols=2, frameon=False)
    figure.suptitle("Full-row comparison on materialized Parquet outputs", x=0.02, ha="left", weight="bold")
    figure.savefig(path, dpi=180)
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    before, after = (read(args.results / name) for name in ("before.json", "after.json"))
    pairs = compare_measurements(before, after)
    (args.results / "TABLES.md").write_text(tables(before, after, pairs), encoding="utf-8")
    chart(pairs, args.results / "comparison.png")
    print(f"{len(pairs)} full comparison reports matched.")


if __name__ == "__main__":
    main()
