from decimal import Decimal

import pytest
from pyspark.sql import SparkSession, functions as F, types as T

from backend.app.schemas.verification import Rules, VerificationStatus as Status
from backend.app.verification.comparison import MaterializedOutput, compare_outputs, compare_output_sets


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("verification-tests")
        .config("spark.driver.memory", "512m").config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2").config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


def compare(a, b, **options):
    return compare_outputs(a, b, output="test", rules=Rules(partitions=2, **options))


@pytest.mark.parametrize("strategy", ["exact", "partitioned"])
def test_reordered_rows_nulls_and_duplicates_are_equal_as_a_multiset(spark, strategy):
    a = spark.createDataFrame([(2, None), (1, "a"), (2, None), (3, "b")], "id long, label string")
    b = spark.createDataFrame([(3, "b"), (2, None), (2, None), (1, "a")], a.schema)
    result = compare(a, b, strategy=strategy)
    assert result.status == Status.EQUIVALENT
    assert result.source_rows == result.target_rows == 4
    assert result.source_only_rows == result.target_only_rows == 0
    assert result.strategy == strategy


@pytest.mark.parametrize("strategy", ["exact", "partitioned"])
def test_same_count_different_duplicate_distribution_is_a_mismatch(spark, strategy):
    a = spark.createDataFrame([(1, "a"), (1, "a"), (2, "b")], "id long, label string")
    b = spark.createDataFrame([(1, "a"), (2, "b"), (2, "b")], a.schema)
    result = compare(a, b, strategy=strategy)
    assert result.status == Status.NOT_EQUIVALENT
    assert result.source_rows == result.target_rows == 3
    assert result.duplicate_multiplicity_differences == 2
    assert {(tuple(item.row), item.source_count, item.target_count) for item in result.row_samples} == {
        ((1, "a"), 2, 1), ((2, "b"), 1, 2),
    }


def test_changed_null_is_reported_but_same_null_count_does_not_hide_moved_nulls(spark):
    a = spark.createDataFrame([(1, None), (2, "b")], "id long, label string")
    b = spark.createDataFrame([(1, "b"), (2, None)], a.schema)
    result = compare(a, b)
    assert result.status == Status.NOT_EQUIVALENT
    assert [item.category for item in result.differences] == ["row_values"]
    c = spark.createDataFrame([(1, "b"), (2, "b")], a.schema)
    result = compare(a, c)
    assert {item.category for item in result.differences} == {"null_values", "row_values"}


def test_names_types_column_order_and_logical_nullability(spark):
    left_schema = T.StructType([T.StructField("code", T.StringType(), False), T.StructField("amount", T.DecimalType(10, 2), True)])
    a = spark.createDataFrame([("x", Decimal("1.10"))], left_schema)
    b = a.select("amount", "code")
    assert any(item.category == "column_order" for item in compare(a, b).differences)
    assert compare(a, b, column_order_matters=False).status == Status.EQUIVALENT
    b = a.withColumn("amount", F.col("amount").cast("decimal(12,4)"))
    assert any(item.category == "data_type" for item in compare(a, b).differences)
    assert any(item.category == "column_names" for item in compare(a, b.drop("amount")).differences)
    nullable_schema = T.StructType([T.StructField("code", T.StringType(), True), left_schema["amount"]])
    report = compare_outputs(a, a, output="test", rules=Rules(), source_schema=left_schema, target_schema=nullable_schema)
    assert report.status == Status.NOT_EQUIVALENT
    assert any(item.category == "nullability" for item in report.differences)


@pytest.mark.parametrize("strategy", ["exact", "partitioned"])
def test_float_nan_signed_zero_infinity_and_finite_values(spark, strategy):
    a = spark.createDataFrame([(1, float("nan")), (2, -0.0), (3, float("inf")), (4, 1.0)], "id int, val double")
    b = spark.createDataFrame([(1, float("nan")), (2, 0.0), (3, float("inf")), (4, 1.0)], a.schema)
    assert compare(a, b, strategy=strategy).status == Status.EQUIVALENT
    c = spark.createDataFrame([(1, float("nan")), (2, 0.0), (3, float("-inf")), (4, 1.00000001)], a.schema)
    result = compare(a, c, strategy=strategy)
    assert result.status == Status.NOT_EQUIVALENT
    assert result.source_only_rows == result.target_only_rows == 2


def test_timestamp_with_timezones_uses_the_same_instant_and_ntz_is_distinct(spark):
    a = spark.sql("SELECT TIMESTAMP '2025-01-01T00:30:00.123456+00:00' AS t")
    b = spark.sql("SELECT TIMESTAMP '2024-12-31T19:30:00.123456-05:00' AS t")
    assert compare(a, b).status == Status.EQUIVALENT
    different = spark.sql("SELECT TIMESTAMP '2024-12-31T19:30:00.123455-05:00' AS t")
    assert compare(a, different).status == Status.NOT_EQUIVALENT
    ntz = spark.sql("SELECT CAST('2025-01-01 00:30:00.123456' AS TIMESTAMP_NTZ) AS t")
    assert compare(a, ntz).differences[0].category == "data_type"


def test_order_is_checked_only_with_valid_positions(spark):
    a = spark.createDataFrame([(0, "x"), (1, "y")], "pos int, entry string")
    b = spark.createDataFrame([(1, "x"), (0, "y")], a.schema)
    assert compare(a.drop("pos"), b.drop("pos")).status == Status.EQUIVALENT
    assert compare(a.drop("pos"), b.drop("pos"), require_row_order=True).status == Status.INCONCLUSIVE
    result = compare(a, b, require_row_order=True, position_column="pos")
    assert result.status == Status.NOT_EQUIVALENT
    assert result.differences[0].category == "row_order"
    assert result.row_samples[0].row[0] in {0, 1}
    invalid = a.withColumn("pos", F.lit(0))
    assert compare(a, invalid, require_row_order=True, position_column="pos").status == Status.INCONCLUSIVE


def test_large_strategy_compares_full_records_and_caps_sample(spark):
    a = spark.range(12000).select(F.col("id"), (F.col("id") % 20).alias("val"))
    b = a.withColumn("val", F.when(F.col("id") % 13 == 0, -1).otherwise(F.col("val")))
    result = compare(a, b, exact_max_rows=100, sample_limit=2)
    assert result.strategy == "partitioned" and result.status == Status.NOT_EQUIVALENT
    assert result.source_rows == result.target_rows == 12000
    assert result.source_only_rows == result.target_only_rows == 924
    assert len(result.row_samples) == 2
    assert compare(a, a, strategy="exact", exact_max_rows=100).status == Status.INCONCLUSIVE


def test_unsupported_nested_values_never_yield_equivalence(spark):
    frame = spark.sql("SELECT map('k', 1) AS vals")
    result = compare(frame, frame)
    assert result.status == Status.INCONCLUSIVE
    assert result.differences[0].category == "unsupported_schema"


def test_partitioned_comparison_handles_untyped_nulls(spark):
    left = spark.sql("SELECT NULL AS val FROM range(3)")
    right = spark.sql("SELECT NULL AS val FROM range(2)")
    result = compare(left, right, strategy="partitioned")
    assert result.status == Status.NOT_EQUIVALENT
    assert result.source_only_rows == 1 and result.target_only_rows == 0
    assert result.row_samples[0].row == [None]


def test_named_output_sets_report_missing_and_unexpected_destinations(spark):
    output = MaterializedOutput(spark.range(2))
    results = compare_output_sets(
        {"matched": output, "lost": output}, {"matched": output, "extra": output}, Rules()
    )
    assert {item.output: item.status for item in results} == {
        "matched": Status.EQUIVALENT, "lost": Status.NOT_EQUIVALENT, "extra": Status.NOT_EQUIVALENT,
    }


@pytest.mark.parametrize("strategy", ["exact", "partitioned"])
def test_bounded_samples_rank_multiplicity_disagreement_without_omitting_totals(spark, strategy):
    source = spark.createDataFrame([("a",)] * 8 + [("b",)] * 5 + [("c",)], "_side string")
    target = spark.createDataFrame([("a",)] + [("b",)] * 2 + [("d",)], "_side string")
    result = compare(source, target, strategy=strategy, sample_limit=2)
    assert result.status == Status.NOT_EQUIVALENT
    assert (result.source_rows, result.target_rows) == (14, 4)
    assert (result.source_only_rows, result.target_only_rows, result.duplicate_multiplicity_differences) == (11, 1, 2)
    assert [item.row for item in result.row_samples] == [["a"], ["b"]]


@pytest.mark.parametrize("strategy", ["exact", "partitioned"])
def test_empty_ordered_output_and_position_types(spark, strategy):
    left = spark.createDataFrame([], "pos int, value string")
    right = spark.createDataFrame([], "pos long, value string")
    result = compare(left, right, strategy=strategy, require_row_order=True, position_column="pos")
    assert result.status == Status.EQUIVALENT
    assert result.source_rows == result.target_rows == 0
