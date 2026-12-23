from __future__ import annotations

import _decimal
import importlib.abc
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import daft
from daft import DataType, Series, col
from daft.datatype import get_super_ext_type

DaftExtension = get_super_ext_type()


def test_embedding_type_df() -> None:
    data = [[1, 2, 3], np.arange(3), ["1", "2", "3"], [1, "2", 3.0], pd.Series([1.1, 2, 3]), None]
    df = daft.from_pydict(
        {"index": np.arange(len(data)), "embeddings": Series.from_pylist(data, dtype=DataType.python())}
    )

    target = DataType.embedding(DataType.float32(), 3)
    df = df.select(col("index"), col("embeddings").cast(target))
    df = df.repartition(4, "index")
    df = df.sort("index")
    df = df.collect()
    arrow_table = df.to_arrow()
    assert isinstance(arrow_table["embeddings"].type, DaftExtension)


@pytest.mark.parametrize("from_pil_imgs", [True, False])
def test_image_type_df(from_pil_imgs) -> None:
    Image = pytest.importorskip("PIL.Image")

    data = [
        np.arange(12, dtype=np.uint8).reshape((2, 2, 3)),
        np.arange(12, 39, dtype=np.uint8).reshape((3, 3, 3)),
        None,
    ]
    if from_pil_imgs:
        data = [Image.fromarray(arr, mode="RGB") if arr is not None else None for arr in data]
    df = daft.from_pydict({"index": np.arange(len(data)), "image": Series.from_pylist(data, pyobj="allow")})

    image_expr = col("image")
    if not from_pil_imgs:
        target = DataType.image("RGB")
        image_expr = image_expr.cast(target)
    df = df.select(col("index"), image_expr)
    df = df.repartition(4, "index")
    df = df.sort("index")
    df = df.collect()
    arrow_table = df.to_arrow()
    assert isinstance(arrow_table["image"].type, DaftExtension)


def test_fixed_shape_image_type_df() -> None:
    height = 2
    width = 2
    shape = (height, width, 3)
    data = [np.arange(12, dtype=np.uint8).reshape(shape), np.arange(12, 24, dtype=np.uint8).reshape(shape), None]
    df = daft.from_pydict({"index": np.arange(len(data)), "image": Series.from_pylist(data, dtype=DataType.python())})

    target = DataType.image("RGB", height, width)
    df = df.select(col("index"), col("image").cast(target))
    df = df.repartition(4, "index")
    df = df.sort("index")
    df = df.collect()
    arrow_table = df.to_arrow()
    assert isinstance(arrow_table["image"].type, DaftExtension)


def test_tensor_type_df() -> None:
    data = [
        np.arange(12).reshape((3, 2, 2)),
        np.arange(12, 39).reshape((3, 3, 3)),
        None,
    ]
    df = daft.from_pydict({"index": np.arange(len(data)), "tensor": Series.from_pylist(data, pyobj="allow")})

    df = df.select(col("index"), col("tensor"))
    df = df.repartition(4, "index")
    df = df.sort("index")
    df = df.collect()
    arrow_table = df.to_arrow()
    assert isinstance(arrow_table["tensor"].type, DaftExtension)


def test_fixed_shape_tensor_type_df() -> None:
    shape = (3, 2, 2)
    data = [
        np.arange(12).reshape(shape),
        np.arange(12, 24).reshape(shape),
        None,
    ]
    df = daft.from_pydict({"index": np.arange(len(data)), "tensor": Series.from_pylist(data, pyobj="allow")})

    target = DataType.tensor(DataType.int64(), shape)
    df = df.select(col("index"), col("tensor").cast(target))
    df = df.repartition(4, "index")
    df = df.sort("index")
    df = df.collect()
    arrow_table = df.to_arrow()
    assert arrow_table["tensor"].type == pa.fixed_shape_tensor(pa.int64(), shape)


def test_python_cast_and_type_inference_do_not_import_unloaded_ml_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    blocked = {"torch", "tensorflow", "jax", "cupy", "pydantic"}
    attempted: list[str] = []

    class BlockUnloadedFinder(importlib.abc.MetaPathFinder):
        def find_spec(self, fullname: str, path: object = None, target: object = None) -> None:
            if fullname.split(".", 1)[0] in blocked:
                attempted.append(fullname)
                raise ModuleNotFoundError(f"Blocked cold import of {fullname}", name=fullname)
            return None

    for mod_name in [m for m in sys.modules if m.split(".", 1)[0] in blocked]:
        monkeypatch.delitem(sys.modules, mod_name)
    monkeypatch.setattr(sys, "meta_path", [BlockUnloadedFinder(), *sys.meta_path])

    with pytest.warns(UserWarning, match="pandas.Series"):
        assert DataType.infer_from_type(pd.Series) == DataType.list(DataType.python())
    assert attempted == []

    s = Series.from_pylist(
        [[1, 2, 3], np.arange(3), pd.Series([1.1, 2, 3]), None],
        dtype=DataType.python(),
    )
    out = s.cast(DataType.embedding(DataType.float32(), 3)).to_pylist()
    assert len(out) == 4 and out[3] is None
    assert attempted == []

    monkeypatch.delitem(sys.modules, "decimal", raising=False)
    dec = Series.from_pylist([_decimal.Decimal("12.34"), None], dtype=DataType.python())
    assert dec.cast(DataType.decimal128(10, 2)).to_pylist() == [_decimal.Decimal("12.34"), None]
    assert attempted == []
