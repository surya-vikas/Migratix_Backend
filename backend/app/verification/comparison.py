"""Compare materialized Spark outputs under explicit schema and value rules."""

import base64
import math
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from heapq import nsmallest
from itertools import chain

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F, types as T

from backend.app.schemas.verification import (
    Difference, OperationTrace, OutputComparison, RowDifference, Rules, VerificationStatus,
)

INTEGRAL = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
SCALARS = (
    *INTEGRAL, T.BooleanType, T.FloatType, T.DoubleType, T.DecimalType, T.StringType,
    T.BinaryType, T.DateType, T.TimestampType, T.TimestampNTZType, T.NullType,
)
NAN = ("NaN",)


def _column(name: str):
    return F.col("\x60" + name.replace("\x60", "\x60\x60") + "\x60")


def _schema_differences(left: T.StructType, right: T.StructType, rules: Rules, label: str):
    differences = []
    a, b = {item.name: item for item in left}, {item.name: item for item in right}
    if a.keys() != b.keys() or len(a) != len(left) or len(b) != len(right):
        if left.names != right.names:
            differences.append(Difference(category="column_names", message=f"{label} column names differ.", source=left.names, target=right.names))
        return differences, False
    if rules.column_order_matters and left.names != right.names:
        differences.append(Difference(category="column_order", message=f"{label} column order differs.", source=left.names, target=right.names))
    compatible = True
    for name, field in a.items():
        other = b[name]
        if field.dataType != other.dataType:
            compatible = False
            differences.append(Difference(
                category="data_type", column=name, message=f"{label} data type differs.",
                source=field.dataType.jsonValue(), target=other.dataType.jsonValue(),
            ))
        if rules.check_nullability and field.nullable != other.nullable:
            differences.append(Difference(
                category="nullability", column=name, message=f"{label} nullability differs.",
                source=field.nullable, target=other.nullable,
            ))
    return differences, compatible


def _without(schema: T.StructType, name: str | None) -> T.StructType:
    return T.StructType([field for field in schema if field.name != name])


def _stats_query(frame: DataFrame, names: list[str], position: str | None) -> DataFrame:
    count = F.count(F.lit(1))
    nulls = [count - F.count(_column(name)) for name in names]
    columns = [count, *nulls]
    if position:
        index = _column(position)
        columns.extend([F.countDistinct(index), F.min(index), F.max(index)])
    return frame.agg(*(value.alias(f"stat_{i}") for i, value in enumerate(columns)))


def _paired_stats(left: DataFrame, right: DataFrame, names: list[str], position: str | None):
    # Aggregate before the union so each scan can still use source pushdown and partial aggregation.
    a = _stats_query(left, names, position).withColumn("_side", F.lit(0))
    b = _stats_query(right, names, position).withColumn("_side", F.lit(1))
    results = {}
    for row in a.union(b).collect():
        size = row[0]
        valid = not position or (row[-4] == size and (size == 0 or (row[-3] == 0 and row[-2] == size - 1)))
        results[row["_side"]] = (size, list(row[1:len(names) + 1]), valid)
    return results[0], results[1]


def _project(frame: DataFrame, schema: T.StructType) -> DataFrame:
    values = []
    for index, field in enumerate(schema):
        value = _column(field.name)
        if isinstance(field.dataType, T.TimestampType):
            value = F.unix_micros(value)
        elif isinstance(field.dataType, T.NullType):
            value = value.cast("string")
        values.append(value.alias(f"c{index}"))
    return frame.select(*values)


def _canonical(value):
    if isinstance(value, float) and math.isnan(value):
        return NAN
    if isinstance(value, bytearray):
        return bytes(value)
    return value


def _preview(value):
    if value == NAN:
        return "NaN"
    if isinstance(value, float):
        return value if math.isfinite(value) else ("NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity")
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return "base64:" + base64.b64encode(value[:96]).decode() + ("…" if len(value) > 96 else "")
    if isinstance(value, str) and len(value) > 256:
        return value[:256] + "…"
    if type(value) is int and abs(value) > 2**53 - 1:
        return str(value)
    return value


@dataclass(frozen=True)
class BagDiff:
    source_only: int
    target_only: int
    duplicate_differences: int
    samples: list[RowDifference]


def _exact(left: DataFrame, right: DataFrame, rules: Rules) -> BagDiff:
    a = Counter(tuple(map(_canonical, row)) for row in left.collect())
    b = Counter(tuple(map(_canonical, row)) for row in right.collect())
    source_only = target_only = duplicates = 0

    def differing_rows():
        nonlocal source_only, target_only, duplicates
        for row in chain(a, (value for value in b if value not in a)):
            s, t = a[row], b[row]
            if s == t:
                continue
            source_only += max(s - t, 0)
            target_only += max(t - s, 0)
            duplicates += int(s > 0 and t > 0)
            yield row, s, t

    examples = nsmallest(
        rules.sample_limit, differing_rows(), key=lambda item: (-abs(item[1] - item[2]), repr(item[0])),
    )
    return BagDiff(source_only, target_only, duplicates, [
        RowDifference(row=list(map(_preview, row)), source_count=s, target_count=t)
        for row, s, t in examples
    ])


def _partitioned(left: DataFrame, right: DataFrame, rules: Rules) -> BagDiff:
    names = left.columns
    tagged = left.withColumn("_side", F.lit(0)).unionByName(right.withColumn("_side", F.lit(1)))
    groups = (
        tagged.groupBy(*names)
        .agg(
            F.count(F.when(F.col("_side") == 0, 1)).alias("_s"),
            F.count(F.when(F.col("_side") == 1, 1)).alias("_t"),
        )
        .where(F.col("_s") != F.col("_t"))
        # Shuffle partial counts instead of every input row, then cap mismatch processing partitions.
        .coalesce(rules.partitions)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        s, t = F.col("_s"), F.col("_t")
        totals = groups.agg(
            F.sum(F.greatest(s - t, F.lit(0))),
            F.sum(F.greatest(t - s, F.lit(0))),
            F.count(F.when((s > 0) & (t > 0), 1)),
        ).first()
        rows = [] if not (totals[0] or totals[1]) else (
            groups.orderBy(F.abs(s - t).desc(), *(F.col(name).asc_nulls_first() for name in names))
            .limit(rules.sample_limit).collect()
        )
        return BagDiff(totals[0] or 0, totals[1] or 0, totals[2], [
            RowDifference(row=[_preview(row[name]) for name in names], source_count=row["_s"], target_count=row["_t"])
            for row in rows
        ])
    finally:
        groups.unpersist()


def compare_outputs(
    left: DataFrame,
    right: DataFrame,
    *,
    output: str,
    rules: Rules,
    source_schema: T.StructType | None = None,
    target_schema: T.StructType | None = None,
    source_operations: list[OperationTrace] | None = None,
    target_operations: list[OperationTrace] | None = None,
) -> OutputComparison:
    if left.isStreaming or right.isStreaming:
        return OutputComparison(
            output=output, status=VerificationStatus.INCONCLUSIVE,
            differences=[Difference(category="streaming_output", message="Exact comparison requires materialized batch outputs.")],
            source_operations=source_operations or [], target_operations=target_operations or [],
        )
    position = rules.position_column
    physical_left, physical_right = _without(left.schema, position), _without(right.schema, position)
    declared_left = _without(source_schema, position) if source_schema is not None else physical_left
    declared_right = _without(target_schema, position) if target_schema is not None else physical_right
    differences, declared_compatible = _schema_differences(declared_left, declared_right, rules, "Output")
    physical_issues, compatible = _schema_differences(physical_left, physical_right, rules, "Collected")
    if physical_left != declared_left or physical_right != declared_right:
        differences.extend(physical_issues)
    source_fields, target_fields = left.schema.names, right.schema.names
    names = physical_left.names
    supported = all(
        isinstance(field.dataType, SCALARS) and (
            not isinstance(field.dataType, T.StringType) or field.dataType.collation == "UTF8_BINARY"
        ) for field in physical_left
    )
    ambiguous = len(source_fields) != len(set(source_fields)) or len(target_fields) != len(set(target_fields))
    if left.sparkSession.conf.get("spark.sql.caseSensitive", "false").lower() != "true":
        ambiguous |= any(len(names_) != len({name.casefold() for name in names_}) for names_ in (source_fields, target_fields))
    position_available = bool(position and not ambiguous and position in source_fields and position in target_fields
                              and isinstance(left.schema[position].dataType, INTEGRAL)
                              and isinstance(right.schema[position].dataType, INTEGRAL))
    compare_values = compatible and declared_compatible and supported and not ambiguous
    verified_position = position if position_available and compare_values else None
    (a, source_nulls, left_position), (b, target_nulls, right_position) = _paired_stats(
        left, right, names if compare_values else [], verified_position,
    )

    if a != b:
        differences.append(Difference(category="row_count", message="Output row counts differ.", source=a, target=b))
    for name, s, t in zip(names, source_nulls, target_nulls):
        if s != t:
            differences.append(Difference(category="null_values", column=name, message="Column null counts differ.", source=s, target=t))

    report = OutputComparison(
        output=output, status=VerificationStatus.NOT_EQUIVALENT if differences else VerificationStatus.INCONCLUSIVE,
        source_rows=a, target_rows=b, source_schema=declared_left.jsonValue(), target_schema=declared_right.jsonValue(),
        differences=differences, source_operations=source_operations or [], target_operations=target_operations or [],
    )
    if not compare_values:
        if ambiguous or not supported:
            report.differences.append(Difference(
                category="unsupported_schema",
                message="Exact value comparison requires unambiguous names and supported scalar types with binary string collation.",
            ))
        return report

    use_exact = rules.strategy == "exact" or (rules.strategy == "auto" and max(a, b) <= rules.exact_max_rows)
    if use_exact and max(a, b) > rules.exact_max_rows:
        report.differences.append(Difference(category="comparison_limit", message="The output exceeds the requested exact comparison limit."))
        return report
    report.strategy = "exact" if use_exact else "partitioned"
    compare = _exact if use_exact else _partitioned
    bag = compare(_project(left, physical_left), _project(right, physical_left), rules)
    report.source_only_rows, report.target_only_rows = bag.source_only, bag.target_only
    report.duplicate_multiplicity_differences = bag.duplicate_differences
    report.row_samples = bag.samples
    if bag.source_only or bag.target_only:
        report.differences.append(Difference(
            category="row_values", message="Full-row multisets differ.", source=bag.source_only, target=bag.target_only,
        ))
        if bag.duplicate_differences:
            report.differences.append(Difference(
                category="duplicate_multiplicity", message="Rows present on both sides have different multiplicities.",
                source=bag.duplicate_differences, target=0,
            ))
    if report.differences:
        report.status = VerificationStatus.NOT_EQUIVALENT
        return report
    if rules.require_row_order:
        if not (position_available and left_position and right_position):
            report.differences.append(Difference(
                category="order_evidence",
                message="Ordered comparison requires a unique, contiguous, zero-based ordinal emitted by each pipeline.",
            ))
            return report
        leading_position = T.StructType([T.StructField(position, T.LongType()), *physical_left.fields])
        ordered = compare(_project(left, leading_position), _project(right, leading_position), rules)
        if ordered.source_only or ordered.target_only:
            report.status = VerificationStatus.NOT_EQUIVALENT
            report.row_samples = ordered.samples
            report.differences.append(Difference(
                category="row_order", message="Equal row multisets have different rows at the same output positions. Sample rows start with the ordinal.",
                source=ordered.source_only, target=ordered.target_only,
            ))
            return report
    report.status = VerificationStatus.EQUIVALENT
    return report


@dataclass(frozen=True)
class MaterializedOutput:
    frame: DataFrame
    schema: T.StructType | None = None
    operations: list[OperationTrace] | None = None


def compare_output_sets(
    source: dict[str, MaterializedOutput], target: dict[str, MaterializedOutput], rules: Rules,
) -> list[OutputComparison]:
    comparisons = []
    for name in sorted(source.keys() | target.keys()):
        left, right = source.get(name), target.get(name)
        if left and right:
            comparisons.append(compare_outputs(
                left.frame, right.frame, output=name, rules=rules,
                source_schema=left.schema, target_schema=right.schema,
                source_operations=left.operations, target_operations=right.operations,
            ))
        else:
            comparisons.append(OutputComparison(
                output=name, status=VerificationStatus.NOT_EQUIVALENT,
                differences=[Difference(
                    category="output_missing", message="The named output is present on only one side.",
                    source="present" if left else "missing", target="present" if right else "missing",
                )],
                source_operations=left.operations if left and left.operations else [],
                target_operations=right.operations if right and right.operations else [],
            ))
    return comparisons
