from backend.app.schemas.migration import MappingStatus, MigrationSummary
from backend.app.schemas.orchestration import Confidence, ConfidenceFactor, Suggestion
from backend.app.schemas.verification import Fault, VerificationReport, VerificationStatus

VARIANT_CATEGORIES = {
    Fault.FILTER_OPERATOR: {"row_values", "row_count"},
    Fault.MISSING_TRANSFORMATION: {"row_values", "row_count"},
    Fault.JOIN_CONDITION: {"row_values", "row_count", "null_values"},
    Fault.AGGREGATION: {"row_values", "data_type"},
    Fault.TYPE_CONVERSION: {"data_type"},
    Fault.MISSING_COLUMN: {"column_names"},
    Fault.NULL_HANDLING: {"row_values", "null_values"},
}
FAULT_ACTIONS = {
    Fault.FILTER_OPERATOR: "Restore the registered source filter predicate and its comparison operator.",
    Fault.MISSING_TRANSFORMATION: "Restore the omitted filter at its source position before the join and aggregation.",
    Fault.JOIN_CONDITION: "Restore the registered join keys, condition, and join type.",
    Fault.AGGREGATION: "Restore the source aggregate function and its grouping expressions.",
    Fault.TYPE_CONVERSION: "Restore the source cast type and check the output precision and scale.",
    Fault.MISSING_COLUMN: "Restore the source projection and output column order.",
    Fault.NULL_HANDLING: "Restore the source null replacement value and the affected columns.",
}
REVIEW_ACTIONS = {
    "column_names": ("Review the output projection", "Check missing or renamed columns against the final source projection."),
    "column_order": ("Review column order", "Restore the source projection sequence where output order is part of the schema."),
    "data_type": ("Review casts and output types", "Compare source and target casts, decimal precision, scale, and timestamp variants."),
    "nullability": ("Review declared nullability", "Check the logical schema and the write boundary on both sides."),
    "null_values": ("Review null handling", "Compare fill, drop, and replacement rules before comparing the affected rows again."),
    "row_count": ("Review filtering and join cardinality", "Compare predicate operators, join keys, and join types on the same inputs."),
    "row_values": ("Review the differing records", "Use the sampled rows and operation traces to check predicates, column expressions, and aggregates."),
    "duplicate_multiplicity": ("Review duplicate handling", "Compare join multiplicities and any distinct or deduplication stage."),
    "row_order": ("Review the ordering contract", "Compare the source sort keys and tie-breaking rules using explicit output positions."),
    "output_missing": ("Review the output binding", "Check that the target writes the declared output to the controlled destination."),
    "order_evidence": ("Supply ordering evidence", "Emit an explicit position from each pipeline if the output order is significant."),
}


def recommendations(report: VerificationReport, fault: Fault | None = None) -> list[Suggestion]:
    suggestions = []
    observed = set()
    for case in report.cases:
        for output in case.outputs:
            for difference in output.differences:
                observed.add(difference.category)
                if difference.category in REVIEW_ACTIONS and not any(
                    item.code == difference.category and item.output == output.output for item in suggestions
                ):
                    title, action = REVIEW_ACTIONS[difference.category]
                    suggestions.append(Suggestion(code=difference.category, title=title, action=action, output=output.output))
    matching = VARIANT_CATEGORIES.get(fault, set()) & observed
    if fault and matching and report.status == VerificationStatus.NOT_EQUIVALENT:
        suggestions.insert(0, Suggestion(
            code=f"restore_{fault.value}", title="Restore the registered source mapping",
            action=FAULT_ACTIONS[fault], output="regional_sales", eligible_for_retry=True,
        ))
    if report.status == VerificationStatus.EXECUTION_FAILED:
        suggestions.append(Suggestion(
            code="execution_failed", title="Inspect the local Spark execution", action="Review the failing stage and its fixture or runtime before another attempt.",
        ))
    if report.status == VerificationStatus.INCONCLUSIVE:
        suggestions.append(Suggestion(
            code="inconclusive", title="Resolve the missing verification evidence", action="Check fixture eligibility, supported data types, and output evidence before retrying.",
        ))
    if fault and report.status == VerificationStatus.EQUIVALENT:
        suggestions.append(Suggestion(
            code="masked_fault", title="Strengthen the controlled input",
            action="The injected fault was masked by this input. Use the edge fixture to exercise the affected behavior.",
        ))
    return suggestions


def confidence(summary: MigrationSummary, verification: VerificationStatus | None, *, eligible: bool) -> Confidence:
    assessed = len(summary.operations)
    supported = sum(item.status in {MappingStatus.SUPPORTED, MappingStatus.WARNING} for item in summary.operations)
    qualities = {MappingStatus.SUPPORTED: 1.0, MappingStatus.WARNING: 0.75}
    mapping = sum(qualities.get(item.status, 0) for item in summary.operations if item.emitted)
    blocked = summary.unsupported_tasks + summary.manual_review_tasks
    evidence = {
        VerificationStatus.EQUIVALENT: 1.0,
        VerificationStatus.NOT_EQUIVALENT: 0.0,
        VerificationStatus.INCONCLUSIVE: 0.25,
        VerificationStatus.EXECUTION_FAILED: 0.0,
        None: 0.0,
    }[verification]
    factors = [
        ConfidenceFactor(factor="Supported operations", weight=30, observed_fraction=supported / assessed if assessed else 0, evidence=f"{supported} of {assessed} assessed operations are supported or supported with warnings."),
        ConfidenceFactor(factor="Dependency preservation", weight=20, observed_fraction=float(summary.dependencies_preserved), evidence=f"Target retained {summary.dependency_count} observed dependencies." if summary.dependencies_preserved else "Observed dependency preservation was not established."),
        ConfidenceFactor(factor="Transformation mapping", weight=20, observed_fraction=mapping / assessed if assessed else 0, evidence="Emitted supported mappings receive full credit. Mappings with warnings receive 0.75 credit."),
        ConfidenceFactor(factor="Verification", weight=25, observed_fraction=evidence, evidence=verification.value if verification else "No controlled execution."),
        ConfidenceFactor(factor="Unsupported behavior", weight=5, observed_fraction=max(0, 1 - blocked / summary.total_tasks) if summary.total_tasks else 0, evidence=f"{blocked} of {summary.total_tasks} tasks require review or are unsupported."),
    ]
    raw = round(sum(item.weight * item.observed_fraction for item in factors), 2)
    cap, reason = 100, None
    if verification == VerificationStatus.NOT_EQUIVALENT:
        cap, reason = 49, "Observed output mismatch"
    elif not eligible or verification != VerificationStatus.EQUIVALENT:
        cap, reason = 59, "Successful eligible verification evidence is absent"
    return Confidence(score=min(raw, cap), raw_score=raw, cap_reason=reason if raw > cap else None, factors=factors)
