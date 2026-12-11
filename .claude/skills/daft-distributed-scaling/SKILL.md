---
name: "daft-distributed-scaling"
description: "Scale Daft workflows to distributed Ray clusters. Invoke when optimizing performance, handling large data, tuning broadcast joins, running spatial joins (st_* predicates, R-tree) on Ray, or running distributed_merge_deltalake."
---

# Daft Distributed Scaling

Scale single-node workflows to distributed execution.

## Core Strategies

| Strategy | API | Use Case | Pros/Cons |
|---|---|---|---|
| **Shuffle** | `repartition(N)` | Light data (e.g. file paths), Joins | **Global balance**. High memory usage (materializes data). |
| **Streaming** | `into_batches(N)` | Heavy data (images, tensors) | **Low memory** (streaming). High scheduling overhead if batches too small. |

## Quick Recipes

### 1. Light Data: Repartitioning
Best for distributing file paths before heavy reads.

```python
# Create enough partitions to saturate workers
df = daft.read_parquet("s3://metadata").repartition(100)
df = df.with_column("data", read_heavy_data(df["path"]))
```

### 2. Heavy Data: Streaming Batches
Best for processing large partitions without OOM.

```python
# Stream 1GB partition in 64-row chunks to control memory
df = df.read_parquet("heavy_data").into_batches(64)
df = df.with_column("embed", model.predict(df["img"]))
```

## Advanced Tuning

Target: Keep all actors busy without OOM or scheduling bottlenecks.

### Formula 1: Repartitioning (Light Data / Paths)
Calculate the **Max Partition Count** to ensure each task has enough data to feed local actors.

1.  **Min Rows Per Partition** = `Batch Size * (Total Concurrency / Nodes)`
2.  **Max Partitions** = `Total Rows / Min Rows Per Partition`

**Example**:
- 1M rows, 4 nodes, 16 total concurrency, Batch Size 64.
- **Min Rows**: `64 * (16/4) = 256`.
- **Max Partitions**: `1,000,000 / 256 ≈ 3906`.
- *Recommendation*: Use ~1000 partitions to run multiple batches per task.

```python
df = df.repartition(1000) # Balanced fan-out
```

### Formula 2: Streaming (Heavy Data / Images)
Avoid creating tiny partitions. Use `into_batches` to stream data within larger partitions.

**Strategy**: Keep partitions large (e.g. 1GB+), use `into_batches(Batch Size)` to control memory.

```python
# Stream batches to control memory usage per actor
df = df.into_batches(64).with_column("preds", model(max_concurrency=16).predict(df["img"]))
```

## Spatial Joins (R-tree)

A join whose condition is a spatial predicate (`st_contains`, `st_covers`, `st_intersects`, `st_within`, `st_covered_by`, `st_touches`, `st_dwithin`) is planned on Ray as one of the following. Check which with `df.explain(True)`.

| Query shape | Plan | When |
|---|---|---|
| `a.join(b, on=st_xxx(a.g, b.g))` | `BroadcastSpatialJoin`, local `NLJ (Rtree)` | One side is under `broadcast_join_size_bytes_threshold`. The small side is broadcast, then one task per partition of the other side. |
| `a.join(b, how="cross").where(st_xxx(...))` | Same as above | Same condition, and the small side's size must be **known and non-zero**. Needs the branch with this feature. |
| `a.join(b, on="key").where(st_xxx(...))` | `SpatialHashJoin` | Equi-key plus spatial filter. |
| `on=st_xxx(...)`, neither side small | Grid join (geohash cells, explode, equi-join, dedup) | Planned automatically. |
| `how="cross").where(st_xxx(...))`, neither side small | **`CrossJoin` + `Filter`** | One task per pair of partitions. Correct but slow (49 x 158 partitions = 7,742 tasks). |

### Rules of thumb

- **Make one side small and known-size.** Filter or select columns first. If the small side comes from a glob or a scan with no size estimate, it reports 0 bytes and is *not* broadcast on the cross-join path. `collect()` it, or write and re-read it, so its size is known.
- **Raise the threshold only if the broadcast side fits in worker memory**: `with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=...)`. Setting it to `1` forces the plain cross join, which is useful to compare results.
- **Broadcast the polygons or the points, whichever is smaller.** The R-tree indexes the broadcast side and the other side probes it.
- **Not index-accelerated** (still correct, only slower): `st_disjoint`, and predicates combined with `|` (OR). Non-spatial `&` conjuncts are fine and are still applied to every candidate pair.
- **Using-joins** (same key name on both sides) under a spatial `.where()` skip the rewrite.
- A constant-key join (`lit(0)` on both sides) plus a spatial filter is no longer needed as a workaround. It still works through `SpatialHashJoin`, but it does the same work as the cross join and is better written as a plain `how="cross"` join.

### Check the plan, then the rows

```python
import contextlib, io
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    df.explain(True)
plan = buf.getvalue()
assert "BroadcastSpatialJoin" in plan and "CrossJoin" not in plan
```

A silent fall back to `CrossJoin` is the usual cause of "a spatial join creates thousands of tasks". To confirm results, run the same query once with the threshold at `1` and compare the sorted rows.

## Broadcast Joins

Ray only. If one side of a join is under `broadcast_join_size_bytes_threshold` (default **10 MiB**), that side is copied to every task and the other side is not shuffled. Task count equals the partition count of the large (receiver) side.

### When to use a broadcast join

| Situation | Broadcast? |
|---|---|
| Big table joined to a small lookup or dimension table (codes, regions, a few thousand polygons, a merge source) | **Yes.** No shuffle of the big side, and the join is one task per partition of the big side. |
| Both sides large | **No.** Use a hash join (shuffle). Broadcasting copies the side to every task. |
| Small side filtered down from a large table | **Yes**, after `collect()` or a write and re-read so its size is known. |
| Join keys are heavily skewed on the big side | **Yes** if the other side is small. A broadcast has no key shuffle, so one hot key cannot overload one task. |
| Left join where the LEFT side is the small one | **No.** The right side is the one broadcast, so the big right table would be copied everywhere. Swap the sides or use an inner join. |
| Small side is a few hundred MB or more | **No.** It costs that much memory in every task, and the copies add up across the cluster. |
| Non-equality or spatial condition (`st_contains`, `on=a < b`) | **Yes if one side is small.** It is the only distributed plan that avoids a cross join of all partition pairs. |
| Merging a small source into a large Delta table | Yes, and automatic. It still walks the whole target; see the merge section. |

Rule of thumb: broadcast when the small side is under about 10% of one worker's memory and the big side is many partitions. Otherwise shuffle.

```python
with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=256 * 1024 * 1024):
    out = big.join(small, on="id")
```

- **Size must be known.** A glob or scan with no estimate reports 0 bytes. Treat 0 as "unknown", not "tiny", and `collect()` or write-and-reread the small side before relying on a broadcast.
- **The broadcast side must fit in every worker's memory.** It is copied once per task. Do not raise the threshold past that.
- **The broadcast side is fixed by the join type.** For a `left` join the right side is broadcast and the left is probed, so a big left table is walked in full however few rows match. Broadcasting the left would produce wrong NULLs, so the engine never swaps it. To scan less, filter the big side before the join.
- Check the plan with `df.explain(True)` (look for `BroadcastJoin`). Setting the threshold to `1` forces the shuffle or cross join, which is useful for comparing results.
- Spatial joins use the same rule. See "Spatial Joins (R-tree)" above.

## Distributed Delta Merge

`daft.distributed_merge_deltalake(table, source, predicate, ...)` is pure Python, built from joins, aggregates and `write_deltalake`. It exists only in this fork. Equi-join predicates only; non-equality conditions raise `ValueError`.

**What it runs on Ray.** With a source of at most 512 MiB and a known size, it decomposes the full outer join into a broadcast `left` join plus an `anti` join. The source is the broadcast (build) side and the whole target is the probe side. Control it with `broadcast_join=True/False/None`. Never pass `True` for a large source, because it is copied to every worker.

**Cost model (verified in code):**

| Fact | Consequence |
|---|---|
| Pass 1 (statistics) joins the **whole target**; only the write pass prunes | A 24-row merge into a large table still scans all of it (18 min observed). A slow tiny merge is this shape, not a hang. |
| Pruning needs a **partitioned** target and only applies to the write pass | An unpartitioned target gets no pruning in either pass, plus a full overwrite on write. |
| `materialize_join=False` (default) runs the joined plan **twice** (stats pass, write pass) | `materialize_join=True` runs it once, at the cost of cluster memory. It is mutually exclusive with the write-pass prune, so prefer the prune on partitioned tables where few partitions change. |
| Global `agg` over an unpartitioned target gathers to **one partition** | `shuffle_aggregation_default_partitions` does not help here. |
| One task per Delta data file of the target | Many small files means many tasks; compact the target first. |

**Recipes:**
- Partition the target by (or by something correlated with) the merge keys. This is the main lever.
- Large source (100M+ rows): `materialize_source=False` and `broadcast_join=False`.
- Keep source keys unique (`validate_unique_keys=True`), or duplicates fan out the join.
- Do not call a long merge hung. Look for busy `DAFTCPU` threads with `kubectl top pods`; Ray reports `0.0 CPU` for Swordfish actors, so ignore its CPU figure.
