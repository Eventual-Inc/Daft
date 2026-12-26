from __future__ import annotations

import struct
import sys

import numpy as np
import pyarrow as pa
import pytest

import daft
from daft import DataType, Window, col, lit
from daft.functions import dense_rank, file, rank, row_number, string_agg


def test_near_unique_keys():
    keys = 4096
    duplicates = 128
    ids = list(range(keys + duplicates))
    df = daft.from_pydict({"id": ids, "key": [f"k{i % keys}" for i in ids]})
    window = Window().partition_by("key").order_by("id", desc=True)
    result = df.select("id", row_number().over(window).alias("rn")).sort("id").to_pydict()
    assert result == {"id": ids, "rn": [2] * duplicates + [1] * keys}


@pytest.mark.parametrize(
    ("keys", "sizes"),
    [
        pytest.param(pa.nulls(4), [4, 4, 4, 4], id="null"),
        pytest.param(
            pa.array([float("nan"), -0.0, 0.0, float("nan"), -0.0, None, None]),
            [2, 2, 1, 2, 2, 2, 2],
            id="float",
        ),
        pytest.param(
            pa.array([float("nan"), struct.unpack(">d", bytes.fromhex("7ff8000000000001"))[0]]),
            None,
            id="distinct-nan-payloads",
        ),
        pytest.param(pa.array([[1], [2], [1], [], []]), [2, 1, 2, 2, 2], id="list"),
        pytest.param(
            pa.array([[1], [2], [1], [None], [None]], type=pa.list_(pa.int64(), 1)),
            [2, 1, 2, 2, 2],
            id="fixed-size-list",
        ),
        pytest.param(pa.array([{"a": 1}, {"a": 2}, {"a": 1}, {"a": None}, {"a": None}]), [2, 1, 2, 2, 2], id="struct"),
    ],
)
def test_partition_key_types_match_partition_only(keys, sizes):
    ids = list(range(len(keys)))
    df = daft.from_arrow(pa.table({"key": keys, "id": ids, "one": [1] * len(keys)}))
    partitions = Window().partition_by("key")
    ordered = partitions.order_by("id")
    result = df.select("id", col("one").sum().over(ordered).alias("size")).sort("id").to_pydict()
    control = df.select("id", col("one").sum().over(partitions).alias("size")).sort("id").to_pydict()
    assert result == control
    if sizes is not None:
        assert result == {"id": ids, "size": sizes}


def test_multicolumn_order_and_ties():
    df = daft.from_pydict(
        {
            "id": list(range(7)),
            "k": [0, 0, 0, 0, 0, 0, 1],
            "l": [0, 0, 0, 0, 0, 1, 0],
            "a": [None, 2, None, 3, None, 3, 3],
            "b": [1, 0, 1, 0, 0, 0, 0],
        }
    )
    window = Window().partition_by("k", "l").order_by("a", "b", desc=[True, False], nulls_first=[True, False])
    result = (
        df.select(
            "id",
            row_number().over(window).alias("rn"),
            rank().over(window).alias("r"),
            dense_rank().over(window).alias("dr"),
        )
        .sort("id")
        .to_pydict()
    )
    assert result == {
        "id": list(range(7)),
        "rn": [2, 5, 3, 4, 1, 1, 1],
        "r": [2, 5, 2, 4, 1, 1, 1],
        "dr": [2, 4, 2, 3, 1, 1, 1],
    }


@pytest.mark.parametrize("rows", [0, 1, 5])
def test_literal_partition_order_and_offset_input(rows):
    ids = list(range(rows))
    df = daft.from_arrow(pa.table({"id": pa.array(ids, type=pa.int64())}))
    window = Window().partition_by(lit(1)).order_by(lit(1))
    result = (
        df.select(
            "id",
            row_number().over(window).alias("rn"),
            rank().over(window).alias("r"),
            dense_rank().over(window).alias("dr"),
            lit(7).lag(0, default="unused").over(window).alias("value"),
        )
        .sort("id")
        .to_pydict()
    )
    assert result == {"id": ids, "rn": list(range(1, rows + 1)), "r": [1] * rows, "dr": [1] * rows, "value": [7] * rows}


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        (-sys.maxsize - 1, [10, 20, 30, 40, 50]),
        (-1, [10, 1, None, 40, 4]),
        (0, [1, None, 3, 4, 5]),
        (1, [None, 3, 30, 5, 50]),
        (sys.maxsize, [10, 20, 30, 40, 50]),
    ],
)
def test_offset_with_cast_column_default(offset, expected):
    ids = list(range(5))
    df = daft.from_pydict(
        {"id": ids, "key": [0, 0, 0, 1, 1], "x": [1, None, 3, 4, 5], "d": ["10", "20", "30", "40", "50"]}
    )
    window = Window().partition_by("key").order_by("id")
    result = df.select("id", col("x").lead(offset, default=col("d")).over(window).alias("v")).sort("id").to_pydict()
    assert result == {"id": ids, "v": expected}


def test_defaults_are_only_evaluated_for_missing_rows():
    df = daft.from_pydict({"id": [0, 1, 2], "x": [1, None, 3], "d": ["7", "invalid", "invalid"]})
    window = Window().partition_by(lit(1)).order_by("id")
    result = df.select(
        col("x").lag(1, default=col("d").cast(DataType.int64())).over(window).alias("lag"),
        col("x").lead(1, default=7).over(window).alias("lead"),
    ).to_pydict()
    assert result == {"lag": [7, 1, None], "lead": [None, 3, 7]}


@pytest.mark.parametrize(
    ("values", "defaults"),
    [
        pytest.param(pa.nulls(3), pa.nulls(3), id="null"),
        pytest.param(pa.array([[1], None, [3]]), pa.array([[8], [9], [10]]), id="list"),
        pytest.param(
            pa.array([[1], None, [3]], type=pa.list_(pa.int64(), 1)),
            pa.array([[8], [9], [10]], type=pa.list_(pa.int64(), 1)),
            id="fixed-size-list",
        ),
        pytest.param(
            pa.array([{"a": 1}, {"a": None}, {"a": 3}]), pa.array([{"a": 8}, {"a": 9}, {"a": 10}]), id="struct"
        ),
    ],
)
def test_nested_and_null_offset_values(values, defaults):
    df = daft.from_arrow(pa.table({"id": [0, 1, 2], "x": values, "d": defaults}))
    window = Window().partition_by(lit(1)).order_by("id")
    result = df.select(
        col("x").lag(1).over(window).alias("without_default"),
        col("x").lead(1, default=col("d")).over(window).alias("with_default"),
    ).to_pydict()
    assert result == {
        "without_default": [None, *values.to_pylist()[:2]],
        "with_default": [*values.to_pylist()[1:], defaults.to_pylist()[-1]],
    }


@pytest.mark.parametrize(
    ("storage", "dtype", "values", "defaults"),
    [
        pytest.param(DataType.int64(), DataType.python(), [1, None, 3], [8, 9, 10], id="python"),
        pytest.param(
            DataType.list(DataType.int64()),
            DataType.extension("test.offset.list", DataType.list(DataType.int64())),
            [[1], None, [3]],
            [[8], [9], [10]],
            id="nested-extension",
        ),
    ],
)
def test_offset_with_python_and_extension_values(storage, dtype, values, defaults):
    df = daft.from_pydict({"id": [0, 1, 2], "x": values, "d": defaults}).with_columns(
        {"x": col("x").cast(dtype), "d": col("d").cast(dtype)}
    )
    window = Window().partition_by(lit(1)).order_by("id")
    result = df.select(
        col("x").lag(1).over(window).cast(storage).alias("lag"),
        col("x").lead(1, default=col("d")).over(window).cast(storage).alias("lead"),
        col("x").lead(1, default=lit(None)).over(window).cast(storage).alias("null_default"),
        col("x").lag(sys.maxsize).over(window).cast(storage).alias("all_missing"),
    ).to_pydict()
    assert result == {
        "lag": [None, *values[:2]],
        "lead": [*values[1:], defaults[-1]],
        "null_default": [*values[1:], None],
        "all_missing": [None] * 3,
    }


@pytest.mark.parametrize("kind", ["file", "sparse", "fixed-shape-sparse", "tensor", "image", "struct-extension"])
@pytest.mark.parametrize("nullable", [False, True], ids=["all-valid", "with-null"])
@pytest.mark.parametrize(
    ("offset", "source_rows"),
    [
        pytest.param(col("x").lag(1), [None, 0, 1], id="lag"),
        pytest.param(col("x").lead(1, default=lit(None)), [1, 2, None], id="lead-null-default"),
        pytest.param(col("x").lag(100), [None, None, None], id="all-missing"),
    ],
)
def test_struct_backed_offsets_preserve_parent_validity(kind, nullable, offset, source_rows):
    if kind == "file":
        values = ["file:///a", "file:///b", "file:///c"]
        dtype, expr = None, file(col("x"))
    elif kind in {"sparse", "fixed-shape-sparse"}:
        fixed = kind == "fixed-shape-sparse"
        index_type = pa.uint8() if fixed else pa.uint64()
        fields = [("values", pa.large_list(pa.int64())), ("indices", pa.large_list(index_type))]
        values = [{"values": [i + 1], "indices": [i]} for i in range(3)]
        if not fixed:
            fields.append(("shape", pa.large_list(pa.uint64())))
            for value in values:
                value["shape"] = [2, 2]
        dtype = pa.struct(fields)
        expr = col("x").cast(DataType.sparse_tensor(DataType.int64(), shape=(2, 2) if fixed else None))
    elif kind == "tensor":
        values = [np.full((1, 2), i, dtype=np.int64) for i in range(3)]
        dtype, expr = None, col("x").cast(DataType.tensor(DataType.int64()))
    elif kind == "image":
        values = [np.full((2, i + 1, 3), i, dtype=np.uint8) for i in range(3)]
        dtype, expr = None, col("x").cast(DataType.image())
    else:
        values = [{"a": i} for i in range(3)]
        dtype = pa.struct([("a", pa.int64())])
        expr = col("x").cast(DataType.extension("test.offset.struct", DataType.struct({"a": DataType.int64()})))

    if nullable:
        values[1] = None
    source = pa.array(values, type=dtype) if dtype is not None else values
    df = daft.from_pydict({"id": [0, 1, 2], "x": source}).with_column("x", expr)
    window = Window().partition_by(lit(1)).order_by("id")
    result = df.select("id", offset.over(window).alias("shifted")).sort("id").collect()
    nulls = result.select(col("shifted").is_null().alias("nulls")).to_pydict()["nulls"]
    if kind == "struct-extension":
        result = result.with_column("shifted", col("shifted").cast(DataType.struct({"a": DataType.int64()})))
    arrow_null_count = result.to_arrow()["shifted"].null_count
    expected_nulls = [row is None or (nullable and row == 1) for row in source_rows]
    assert (nulls, arrow_null_count) == (expected_nulls, sum(expected_nulls))


def test_nonzero_offsets_broadcast_literal_input():
    df = daft.from_pydict({"id": [0, 1, 2, 3, 4], "group": [0, 0, 0, 1, 1]})
    window = Window().partition_by("group").order_by("id")
    result = (
        df.select(
            "id", lit(5).lag(1, default=lit(0)).over(window).alias("filled"), lit(5).lag(1).over(window).alias("lag")
        )
        .sort("id")
        .to_pydict()
    )
    assert result == {"id": [0, 1, 2, 3, 4], "filled": [0, 5, 5, 0, 5], "lag": [None, 5, 5, None, 5]}


def test_float_aggregates_match_single_partition_bits():
    patterns = [
        [1.0, float("nan"), 3.0],
        [float("nan"), float("nan")],
        [-0.0],
        [-0.0, 0.0],
        [float("inf"), -float("inf")],
        [float("inf"), 1.0],
        [None, None],
        [42.0],
        [1e30, 1.0, -1e30, 1.0],
    ]
    # More groups than worker buckets ensures the grouped float fallback is exercised.
    partitions = patterns * 8
    df = daft.from_pydict(
        {
            "group": [group for group, values in enumerate(partitions) for _ in values],
            "pos": [pos for values in partitions for pos in range(len(values))],
            "x": pa.array([value for values in partitions for value in values], type=pa.float64()),
            "one": [1 for values in partitions for _ in values],
        }
    )
    window = Window().partition_by("group").order_by("pos")
    aggs = {
        "sum": col("x").sum(),
        "min": col("x").min(),
        "max": col("x").max(),
        "mean": col("x").mean(),
        "stddev": col("x").stddev(),
        "var": col("x").var(),
        "product": col("x").product(),
    }
    result = (
        df.select(
            "group",
            "pos",
            *(expr.over(window).alias(name) for name, expr in aggs.items()),
            col("one").sum().over(window).alias("count"),
        )
        .sort(["group", "pos"])
        .to_pydict()
    )

    def bits(value):
        return None if value is None else struct.pack("=d", value)

    references = [
        daft.from_pydict({"x": pa.array(values, type=pa.float64())})
        .agg(*(expr.alias(name) for name, expr in aggs.items()))
        .to_pydict()
        for values in patterns
    ]
    for name in aggs:
        expected = [bits(reference[name][0]) for values, reference in zip(patterns, references) for _ in values]
        assert [bits(value) for value in result[name]] == expected * 8, name
    assert result["count"] == [len(values) for values in partitions for _ in values]


def test_order_sensitive_aggregates_with_all_null_partition():
    # Use more partitions than hash buckets so the grouped kernels run as well.
    repeats = 32
    df = daft.from_pydict(
        {
            "id": [i * 5 + row for i in range(repeats) for row in [2, 0, 3, 1, 4]],
            "key": [i * 2 + key for i in range(repeats) for key in [0, 0, 1, 0, 1]],
            "x": [3, None, None, 2, None] * repeats,
            "s": ["c", None, None, "b", None] * repeats,
        }
    )
    window = Window().partition_by("key").order_by("id", desc=True)
    result = (
        df.select(
            "id",
            col("x").list_agg().over(window).alias("list"),
            col("x").any_value().over(window).alias("first"),
            col("x").sum().over(window).alias("sum"),
            string_agg(col("s"), "|").over(window).alias("concat"),
        )
        .sort("id")
        .to_pydict()
    )
    assert result == {
        "id": list(range(5 * repeats)),
        "list": ([[3, 2, None]] * 3 + [[None, None]] * 2) * repeats,
        "first": [3, 3, 3, None, None] * repeats,
        "sum": [5, 5, 5, None, None] * repeats,
        "concat": ["c|b", "c|b", "c|b", None, None] * repeats,
    }
