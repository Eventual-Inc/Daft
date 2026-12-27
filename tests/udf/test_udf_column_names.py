"""A UDF gets the values of the column it names, whatever else the query writes or calls."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

import daft
from daft import DataType, Series, col
from daft.functions import monotonically_increasing_id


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
