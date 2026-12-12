"""Render the published comparison tables and chart from raw trial records."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from statistics import median

from backend.app.core.storage import read_bounded, workspace_path

MAX_EVIDENCE_BYTES = 16 * 1024 * 1024


def fraction(numerator, denominator):
    return numerator / denominator if denominator else None


def percent(value):
    return f"{100 * value:.1f}%" if value is not None else "N/A"


def timings(rows, field):
    samples = [row[field] for row in rows if row.get(field) is not None]
    return {"n": len(samples), "median": median(samples), "min": min(samples), "max": max(samples)} if samples else None


def confusion(rows, positive):
    counts = Counter()
    for row in rows:
        expected = positive(row)
        if row["status"] not in {"not_equivalent", "equivalent_for_tested_input"}:
            counts["undecided"] += 1
            continue
        detected = row["status"] == "not_equivalent"
        counts[("t" if expected == detected else "f") + ("p" if detected else "n")] += 1
    tp, fp, tn, fn = [counts[key] for key in ("tp", "fp", "tn", "fn")]
    return {
        "tp": tp, "fp": fp, "tn": tn, "fn": fn, "undecided": counts["undecided"],
        "precision": fraction(tp, tp + fp), "recall": fraction(tp, tp + fn),
        "false_positive_rate": fraction(fp, fp + tn), "false_negative_rate": fraction(fn, fn + tp),
    }


def summarize(root):
    root = root.resolve(strict=True)
    trials = [
        json.loads(read_bounded(workspace_path(root, directory.name, "raw.json"), MAX_EVIDENCE_BYTES))
        for directory in sorted(root.glob("trial-*")) if directory.name.removeprefix("trial-").isdigit()
    ]
    if not trials:
        raise ValueError("No completed trials were found.")
    migrations = [dict(trial=trial["trial"], **row) for trial in trials for row in trial["migrations"]]
    comparisons = [dict(trial=trial["trial"], **row) for trial in trials for row in trial["comparisons"]]
    by_method = {}
    for method in ("direct", "ir"):
        jobs = [job for job in migrations if job["method"] == method]
        clean = [row for row in comparisons if row["method"] == method and not row["fault"] and row["dataset"] == "edge"]
        by_method[method] = {
            "generation": [sum(job["available"] for job in jobs), len(jobs)],
            "executed_contracts": [len(clean), len(jobs)],
            "operations": [sum(job["operation_emitted"] for job in jobs), sum(job["operation_total"] for job in jobs)],
            "oracle_equivalence": [sum(row.get("oracle_equivalent") is True for row in clean), len(clean)],
            "migration_seconds": timings(jobs, "migration_seconds"),
            "target_seconds": timings(clean, "target_seconds"),
            "verification_seconds": timings(clean, "verification_seconds"),
        }
    matched = {
        (row["trial"], row["pipeline"]) for row in comparisons
        if row["method"] == "direct" and not row["fault"]
    } & {
        (row["trial"], row["pipeline"]) for row in comparisons
        if row["method"] == "ir" and not row["fault"] and row["dataset"] == "edge"
    }
    for method, stats in by_method.items():
        jobs = [row for row in migrations if row["method"] == method and (row["trial"], row["pipeline"]) in matched]
        clean = [row for row in comparisons if row["method"] == method and (row["trial"], row["pipeline"]) in matched
                 and not row["fault"] and row["dataset"] == "edge"]
        stats["matched_migration_seconds"] = timings(jobs, "migration_seconds")
        stats["matched_target_seconds"] = timings(clean, "target_seconds")
        stats["matched_equivalence"] = [sum(row.get("oracle_equivalent") is True for row in clean), len(clean)]
    regional = [row for row in comparisons if row["method"] == "ir" and row["pipeline"] == "regional_sales"]
    summary = {
        "repeats": len(trials), "methods": by_method,
        "mutation_detection": confusion(regional, lambda row: row["fault"] is not None),
        "observed_difference_detection": confusion(regional, lambda row: row.get("oracle_equivalent") is False),
        "regional_verification_seconds": timings(regional, "verification_seconds"),
        "spark_start_seconds": timings(trials, "spark_start_seconds"),
        "execution_failures": sum(row["status"] == "execution_failed" for row in comparisons),
    }
    return migrations, comparisons, summary


def write_csv(path, records, fields):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)


def make_tables(summary, migrations):
    def count(items):
        numerator, denominator = items
        return f"{numerator}/{denominator} ({percent(fraction(numerator, denominator))})"

    def elapsed(value):
        return f"{value['median']:.4f} [{value['min']:.4f}, {value['max']:.4f}], n={value['n']}" if value else "N/A"

    direct, ir = [summary["methods"][method] for method in ("direct", "ir")]
    text = [
        "# Benchmark tables", "",
        "Timing cells show median [min, max] in seconds and the sample count.", "",
        "| Metric | Direct | IR + verification |", "| --- | ---: | ---: |",
    ]
    for label, key in (
        ("Package generation success", "generation"), ("Source operations carried into emitted tasks", "operations"),
        ("Materialized primary cases executed over all planned cases", "executed_contracts"),
        ("Clean executed cases equivalent by offline oracle", "oracle_equivalence"),
        ("Paired clean cases equivalent by offline oracle", "matched_equivalence"),
    ):
        text.append(f"| {label} | {count(direct[key])} | {count(ir[key])} |")
    for label, key in (
        ("Migration time, same executable pipelines", "matched_migration_seconds"),
        ("Target run time, same executable pipelines", "matched_target_seconds"),
        ("Verification time, clean primary cases", "verification_seconds"),
    ):
        text.append(f"| {label} | {elapsed(direct[key])} | {elapsed(ir[key])} |")
    text.extend(["", "| Pipeline | Direct | IR + verification |", "| --- | --- | --- |"])
    first = [row for row in migrations if row["trial"] == 1]
    for pipeline in dict.fromkeys(row["pipeline"] for row in first):
        rows = {row["method"]: row for row in first if row["pipeline"] == pipeline}
        text.append(f"| {pipeline} | " + " | ".join(
            ("Generated, executed" if row["runnable_contract"] else "Generated, no materialized contract"
             if row["available"] else "Blocked") + f" · {row['operation_emitted']}/{row['operation_total']} operations"
            for row in (rows["direct"], rows["ir"])
        ) + " |")
    text.extend(["", "| Detection denominator | TP | FP | TN | FN | Precision | Recall | FPR | FNR |",
                 "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for title, key in (("Injected mutation", "mutation_detection"), ("Observable output mismatch", "observed_difference_detection")):
        metrics = summary[key]
        fields = [str(metrics[item]) for item in ("tp", "fp", "tn", "fn")]
        fields.extend(percent(metrics[item]) for item in ("precision", "recall", "false_positive_rate", "false_negative_rate"))
        text.append(f"| {title} | " + " | ".join(fields) + " |")
    return "\n".join(text) + "\n"


def make_chart(summary, path):
    import matplotlib.pyplot as plt

    figure, axis = plt.subplots(figsize=(9.3, 4.6), layout="constrained")
    keys = ["generation", "operations", "matched_equivalence"]
    names = ["Package generation", "Operations carried", "Paired output agreement"]
    for index, (method, color, label) in enumerate((
        ("direct", "#476681", "Direct baseline"), ("ir", "#1d765a", "IR + verification"),
    )):
        counts = [summary["methods"][method][key] for key in keys]
        bars = axis.barh([i + (index - 0.5) * 0.32 for i in range(len(keys))],
                         [100 * fraction(*item) for item in counts], height=0.30, color=color, label=label)
        axis.bar_label(bars, labels=[f"{a}/{b}" for a, b in counts], padding=5, fontsize=9)
    axis.set(yticks=range(len(names)), yticklabels=names, xlim=(0, 112), xlabel="Percentage of the metric denominator")
    axis.set_xticks(range(0, 101, 20), labels=[f"{index}%" for index in range(0, 101, 20)])
    axis.invert_yaxis()
    axis.grid(axis="x", color="#e0e6ec")
    axis.set_axisbelow(True)
    axis.spines[["right", "top", "left"]].set_visible(False)
    axis.legend(loc="lower left", bbox_to_anchor=(0, 1.01), frameon=False, ncols=2, borderaxespad=0)
    figure.suptitle("Migration coverage and paired output agreement", x=0.025, ha="left", weight="bold")
    figure.savefig(path, dpi=180)
    plt.close(figure)


def make_detection_chart(summary, path):
    import matplotlib.pyplot as plt

    figure, axes = plt.subplots(1, 2, figsize=(8.2, 4.2), layout="constrained")
    for axis, title, key, rows in zip(
        axes,
        ("Injected mutation", "Observable mismatch"),
        ("mutation_detection", "observed_difference_detection"),
        (("Clean", "Mutated"), ("Equal", "Different")),
        strict=True,
    ):
        counts = summary[key]
        grid = [[counts["tn"], counts["fp"]], [counts["fn"], counts["tp"]]]
        maximum = max(max(row) for row in grid)
        axis.imshow(grid, cmap="Blues", vmin=0, vmax=maximum or 1)
        for row in range(2):
            for column in range(2):
                count = grid[row][column]
                axis.text(column, row, str(count), ha="center", va="center", fontsize=14,
                          color="white" if count > maximum / 2 else "#182538")
        axis.set(xticks=[0, 1], xticklabels=["Equivalent", "Mismatch"], yticks=[0, 1],
                 yticklabels=rows, title=title, xlabel="Verifier outcome", ylabel="Ground truth")
        axis.spines[:].set_visible(False)
    figure.suptitle(f"Regional sales detection across {summary['repeats']} trial(s)", weight="bold")
    figure.savefig(path, dpi=180)
    plt.close(figure)


def main():
    import matplotlib

    matplotlib.use("Agg")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    root = args.run.resolve(strict=True)
    migrations, comparisons, summary = summarize(root)
    write_csv(workspace_path(root, "migrations.csv"), migrations, [
        "trial", "pipeline", "method", "available", "dependency_preserved", "runnable_contract",
        "operation_total", "operation_emitted", "migration_seconds", "reason", "artifact", "artifact_sha256",
    ])
    write_csv(workspace_path(root, "comparisons.csv"), comparisons, [
        "trial", "pipeline", "dataset", "method", "fault", "status", "oracle_equivalent",
        "source_seconds", "target_seconds", "verification_seconds", "oracle_seconds", "error", "artifact_sha256",
    ])
    workspace_path(root, "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    workspace_path(root, "TABLES.md").write_text(make_tables(summary, migrations), encoding="utf-8")
    make_chart(summary, workspace_path(root, "benchmark.png"))
    make_detection_chart(summary, workspace_path(root, "detection.png"))


if __name__ == "__main__":
    main()
