"""A UDF gets the values of the column it names, whatever else the query writes or calls."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

import daft
from daft import DataType, Series, col
from daft.functions import monotonically_increasing_id, to_struct, when


@daft.func
def same(value: int) -> int:
    return value


@daft.func.batch(return_dtype=DataType.int64())
def same_batch(values: Series) -> Series:
    return values


@daft.func
def same_generated(value: int) -> Iterator[int]:
    yield value


def numbers():
    return daft.from_pydict({"x": [1, 2, 3], "y": [4, 5, 6], "__SplitUDFs_0-0__": [7, 8, 9]})


def sql(query):
    session = daft.Session()
    session.attach_function(same)
    session.create_temp_table("numbers", numbers())
    return session.sql(query)


new_x = (col("x") + 100).alias("x")

OVERWRITTEN_COLUMN = {
    "by_an_expression": (
        lambda: numbers().select(same(col("x")).alias("r"), new_x),
        {"r": [1, 2, 3], "x": [101, 102, 103]},
    ),
    "batch_udf": (lambda: numbers().select(same_batch(col("x")).alias("r"), new_x), {"r": [1, 2, 3]}),
    "generator_udf": (lambda: numbers().select(same_generated(col("x")).alias("r"), new_x), {"r": [1, 2, 3]}),
    "by_a_later_with_column": (
        lambda: numbers().with_column("r", same(col("x"))).with_column("x", col("x") + 100),
        {"r": [1, 2, 3], "x": [101, 102, 103]},
    ),
    "in_sql": (lambda: sql("SELECT same(x) AS r, x + 100 AS x FROM numbers"), {"r": [1, 2, 3]}),
    "argument_renamed": (lambda: numbers().select(same(col("x").alias("z")).alias("r"), new_x), {"r": [1, 2, 3]}),
    "by_an_expression_over_a_udf": (
        lambda: numbers().select(same(col("x")).alias("r"), (same(col("x")) + 100).alias("x")),
        {"r": [1, 2, 3], "x": [101, 102, 103]},
    ),
    "by_row_numbers": (
        lambda: numbers().select(same(col("x")).alias("r"), monotonically_increasing_id().alias("x")),
        {"r": [1, 2, 3], "x": [0, 1, 2]},
    ),
    "by_an_earlier_udf": (
        lambda: numbers().select(same(col("y")).alias("x"), same(col("x")).alias("r")),
        {"x": [4, 5, 6], "r": [1, 2, 3]},
    ),
    "by_a_swap": (
        lambda: numbers().select(same(col("x")).alias("y"), same(col("y")).alias("x")),
        {"y": [1, 2, 3], "x": [4, 5, 6]},
    ),
    "beside_a_column_with_an_internal_name": (
        lambda: numbers().select(same(col("x")).alias("r"), new_x, same(col("__SplitUDFs_0-0__")).alias("s")),
        {"r": [1, 2, 3], "s": [7, 8, 9]},
    ),
}


@pytest.mark.parametrize("plan, expected", OVERWRITTEN_COLUMN.values(), ids=OVERWRITTEN_COLUMN.keys())
def test_udf_reads_a_column_before_it_is_overwritten(plan, expected):
    actual = plan().to_pydict()

    assert {name: actual[name] for name in expected} == expected


@daft.func
def times(value: int, factor: int) -> int:
    return value * factor


@daft.func
def upper(text: str) -> str:
    return text.upper()


def full_names():
    # Each column is read once and then dropped, so the optimizer makes one projection of the three.
    return (
        daft.from_pydict({"first": ["ada"], "last": ["lovelace"]})
        .with_column("a", upper(col("first")))
        .with_column("b", upper(col("last")))
        .with_column("full", col("a") + " " + col("b"))
        .exclude("a", "b")
    )


def with_internal_name(name, result):
    df = daft.from_pydict({"x": [1, 2, 3], name: [7, 8, 9]})
    return df.select(result.alias("r"), col(name))


tens = times(col("x"), 10)
thousands = times(col("x"), 1000)

TWO_CALLS = {
    "at_different_depths": (
        lambda: numbers().select(((tens + 1) + thousands).alias("r")),
        {"r": [1011, 2021, 3031]},
    ),
    "under_aliases": (
        lambda: numbers().select((tens.alias("a") + thousands.alias("b")).alias("r")),
        {"r": [1010, 2020, 3030]},
    ),
    "in_a_struct": (
        lambda: numbers().select(to_struct(tens.alias("a"), thousands.alias("b")).alias("r")),
        {"r": [{"a": 10, "b": 1000}, {"a": 20, "b": 2000}, {"a": 30, "b": 3000}]},
    ),
    "in_a_condition": (
        lambda: numbers().select(when(tens > 15, thousands).otherwise(0).alias("r")),
        {"r": [0, 2000, 3000]},
    ),
    "inside_another_udf": (
        lambda: numbers().select(same((tens + 1) + thousands).alias("r")),
        {"r": [1011, 2021, 3031]},
    ),
    "in_one_filter": (lambda: numbers().where((tens > 15) & (thousands < 2500)), {"x": [2]}),
    "in_two_filters": (lambda: numbers().where(tens > 15).where(thousands < 2500), {"x": [2]}),
    "in_merged_with_columns": (full_names, {"full": ["ADA LOVELACE"]}),
    "beside_a_column_named_like_an_argument": (
        lambda: with_internal_name("__TruncateRootUDF_0-0-0__", same(col("x") + 1)),
        {"r": [2, 3, 4], "__TruncateRootUDF_0-0-0__": [7, 8, 9]},
    ),
    "beside_a_column_named_like_a_result": (
        lambda: with_internal_name("__TruncateAnyUDFChildren_0-0-0__", same(col("x")) + 1),
        {"r": [2, 3, 4], "__TruncateAnyUDFChildren_0-0-0__": [7, 8, 9]},
    ),
}


@pytest.mark.parametrize("plan, expected", TWO_CALLS.values(), ids=TWO_CALLS.keys())
def test_udf_results_keep_apart(plan, expected):
    actual = plan().to_pydict()

    assert {name: actual[name] for name in expected} == expected
