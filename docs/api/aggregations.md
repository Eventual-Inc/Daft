# Aggregations

When performing aggregations such as sum, mean and count, Daft enables you to group data by certain keys and aggregate within those keys.

Calling [`df.groupby()`][daft.DataFrame.groupby] returns a `GroupedDataFrame` object which is a view of the original DataFrame but with additional context on which keys to group on. You can then call various aggregation methods to run the aggregation within each group, returning a new DataFrame.


## Counting rows and values per group

Use `count(mode="all")` in `groupby().agg()` to count rows, including rows
where the value is null. By default, `count(expr)` counts non-null values,
including floating-point `NaN`. Use `count(expr, mode="null")` to count nulls.

```python
import daft
from daft.functions import count

df = daft.from_pydict({"group": ["a", "a", "a", "b"], "value": [1.0, None, float("nan"), None]})
value = daft.col("value")
result = df.groupby("group").agg(
    count(mode="all").alias("rows"),
    count(value).alias("non_null"),
    count(value, mode="null").alias("nulls"),
)
print(result.sort("group").to_pydict())
```

```text
{'group': ['a', 'b'], 'rows': [3, 1], 'non_null': [2, 0], 'nulls': [1, 1]}
```

::: daft.dataframe.dataframe.GroupedDataFrame
    options:
        filters: ["!^_"]
