from __future__ import annotations

import datetime
import os

import pytest

import daft
from daft.functions import st_intersects, st_point, st_geomfromtext


def _points_polys():
    # points: id 1 at (1,1) inside; id 2 at (9,9) outside the polygon
    pts = daft.from_pydict({"pid": [1, 2], "px": [1.0, 9.0], "py": [1.0, 9.0]}).select(
        daft.col("pid"), st_point(daft.col("px"), daft.col("py")).alias("pgeom")
    )
    # one polygon (0,0)-(2,2)
    polys = daft.from_pydict(
        {"qid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select(daft.col("qid"), st_geomfromtext(daft.col("wkt")).alias("qgeom"))
    return pts, polys


def test_sql_spatial_join_on():
    pts, polys = _points_polys()
    result = daft.sql(
        "SELECT pid, qid FROM pts JOIN polys ON ST_Intersects(pgeom, qgeom) ORDER BY pid",
        pts=pts,
        polys=polys,
    ).to_pydict()
    # only point 1 intersects the polygon
    assert result["pid"] == [1]
    assert result["qid"] == [10]
    assert len(result["pid"]) == 1


def test_python_join_on_predicate():
    pts, polys = _points_polys()
    result = (
        pts.join(polys, on=st_intersects(pts["pgeom"], polys["qgeom"]))
        .select("pid", "qid")
        .sort("pid")
        .to_pydict()
    )
    assert result["pid"] == [1]
    assert result["qid"] == [10]


def test_python_join_on_predicate_rejects_outer():
    import pytest

    pts, polys = _points_polys()
    with pytest.raises(ValueError, match="inner"):
        pts.join(polys, on=st_intersects(pts["pgeom"], polys["qgeom"]), how="left")


def test_python_join_st_dwithin():
    from daft.functions import st_dwithin, st_point

    left = daft.from_pydict({"lid": [1, 2], "lx": [0.0, 0.0], "ly": [0.0, 0.0]}).select(
        daft.col("lid"), st_point(daft.col("lx"), daft.col("ly")).alias("lg")
    )
    right = daft.from_pydict({"rid": [10, 11], "rx": [3.0, 100.0], "ry": [4.0, 100.0]}).select(
        daft.col("rid"), st_point(daft.col("rx"), daft.col("ry")).alias("rg")
    )
    # distance lid->rid: (1,10)=5, (1,11)=~141, (2,10)=5, (2,11)=~141
    result = (
        left.join(right, on=st_dwithin(left["lg"], right["rg"], 5.0))
        .select("lid", "rid")
        .sort(["lid", "rid"])
        .to_pydict()
    )
    assert list(zip(result["lid"], result["rid"])) == [(1, 10), (2, 10)]


# ── Oracle-equivalence tests ───────────────────────────────────────────────────


@pytest.mark.parametrize("predicate_name", ["st_intersects", "st_contains"])
def test_spatial_join_matches_oracle(predicate_name):
    """The R-tree nested-loop join must match the brute-force cross-join+filter oracle."""
    from daft import functions as F

    pred = getattr(F, predicate_name)
    pts = daft.from_pydict({"pid": [1, 2, 3], "x": [1.0, 9.0, 0.5], "y": [1.0, 9.0, 0.5]}).select(
        daft.col("pid"), st_point(daft.col("x"), daft.col("y")).alias("pg")
    )
    polys = daft.from_pydict(
        {"qid": [10, 11], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((8 8,10 8,10 10,8 10,8 8))"]}
    ).select(daft.col("qid"), st_geomfromtext(daft.col("wkt")).alias("qg"))

    # container (polygon) is arg0 for st_contains; for st_intersects order is symmetric
    got = pts.join(polys, on=pred(polys["qg"], pts["pg"])).select("pid", "qid").sort(["pid", "qid"]).to_pydict()
    oracle = (
        pts.join(polys, how="cross")
        .where(pred(daft.col("qg"), daft.col("pg")))
        .select("pid", "qid")
        .sort(["pid", "qid"])
        .to_pydict()
    )
    assert len(oracle["pid"]) > 0, "oracle returned no rows — test would be vacuous"
    assert list(zip(got["pid"], got["qid"])) == list(zip(oracle["pid"], oracle["qid"]))


def test_spatial_join_contains_boundary_point_semantics():
    """DE-9IM boundary semantics through the join's accelerated path:
    `st_contains` is interior-only (a point ON the polygon boundary does NOT
    match), while `st_covers` includes the boundary. Pins the index-direct
    point-in-polygon evaluation to the same semantics as the expression
    kernel."""
    from daft.functions import st_contains, st_covers

    pts = daft.from_pydict(
        {"pid": [1, 2, 3], "x": [1.0, 0.0, 5.0], "y": [1.0, 1.0, 5.0]}
    ).select(daft.col("pid"), st_point(daft.col("x"), daft.col("y")).alias("pg"))
    # pid 1 = interior, pid 2 = on the boundary edge x=0, pid 3 = outside
    polys = daft.from_pydict({"qid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}).select(
        daft.col("qid"), st_geomfromtext(daft.col("wkt")).alias("qg")
    )

    contains = (
        pts.join(polys, on=st_contains(polys["qg"], pts["pg"]))
        .select("pid")
        .sort("pid")
        .to_pydict()
    )
    assert contains["pid"] == [1], "st_contains must exclude the boundary point"

    covers = (
        pts.join(polys, on=st_covers(polys["qg"], pts["pg"]))
        .select("pid")
        .sort("pid")
        .to_pydict()
    )
    assert covers["pid"] == [1, 2], "st_covers must include the boundary point"


# ── Partitioned-path test (equi-key + spatial predicate) ──────────────────────


def test_spatial_join_partitioned_by_key():
    """A join with both an equality key AND a spatial predicate exercises the partitioned R-tree path."""
    pts = daft.from_pydict(
        {"region": ["a", "a", "b"], "pid": [1, 2, 3], "x": [1.0, 9.0, 1.0], "y": [1.0, 9.0, 1.0]}
    ).select("region", "pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    # Alias the polygon-side region to "pregion" to avoid same-name ambiguity in the predicate resolver
    polys = daft.from_pydict(
        {"region": ["a", "b"], "qid": [10, 20], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select(daft.col("region").alias("pregion"), "qid", st_geomfromtext(daft.col("wkt")).alias("qg"))

    # equality on region + spatial predicate → partitioned R-tree nested-loop path
    # (NOT a hash join — the spatial residual routes the whole join to the nested-loop operator)
    got = (
        pts.join(polys, on=(pts["region"] == polys["pregion"]) & st_intersects(polys["qg"], pts["pg"]))
        .select("pid", "qid")
        .sort(["pid", "qid"])
        .to_pydict()
    )
    # region a: pid1 at (1,1) is inside poly10; pid2 at (9,9) is outside. region b: pid3 at (1,1) -> qid20
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (3, 20)]


# ── Bbox-index equivalence test ───────────────────────────────────────────────


def _pts_polys_for_bbox():
    pts = daft.from_pydict({"pid": [1, 2, 3], "x": [1.0, 9.0, 0.5], "y": [1.0, 9.0, 0.5]}).select(
        daft.col("pid"), st_point(daft.col("x"), daft.col("y")).alias("pg")
    )
    polys = daft.from_pydict(
        {"qid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"], "shift": [1000.0]}
    ).select(daft.col("qid"), st_geomfromtext(daft.col("wkt")).alias("qg"), daft.col("shift"))
    return pts, polys


def test_spatial_join_bbox_index_equivalence():
    """with_spatial_bbox() on the build side yields the same join rows as the WKB baseline.

    The `rtree_*` columns are preserved through the spatial join transparently (the optimizer keeps
    them on the build side), so they need NOT be listed in the final projection — selecting only the
    non-bbox columns still engages the precomputed-bbox fast-path, and the bbox columns are dropped
    from the output.
    """
    pts, polys = _pts_polys_for_bbox()

    # Baseline: spatial join without precomputed bbox — operator derives MBRs from WKB.
    base = (
        pts.join(polys, on=st_intersects(polys["qg"], pts["pg"]))
        .select("pid", "qid")
        .sort(["pid", "qid"])
        .to_pydict()
    )

    # Indexed: precompute bbox on the build side; select ONLY non-bbox columns. Transparent
    # preservation keeps rtree_* on the build side anyway, so results must match the baseline,
    # and the rtree_* columns must NOT appear in the output.
    polys_idx = polys.with_spatial_bbox("qg")
    joined = pts.join(polys_idx, on=st_intersects(polys_idx["qg"], pts["pg"])).select("pid", "qid")
    assert not any(c.startswith("rtree_") for c in joined.column_names), "rtree_* leaked into output"
    indexed = joined.sort(["pid", "qid"]).to_pydict()

    assert len(base["pid"]) > 0, "baseline returned no rows — test would be vacuous"
    assert list(zip(base["pid"], base["qid"])) == list(zip(indexed["pid"], indexed["qid"]))


def test_spatial_join_bbox_index_is_actually_used():
    """Adversarial proof the preserved rtree_* index is genuinely used by the operator.

    Corrupt the rtree_* bbox columns (shift them far away) on the build side and select only the
    non-bbox columns. Because transparent preservation keeps the columns on the build side and the
    operator builds its R-tree from them, the corrupted bbox makes the probe find no candidates →
    NO matches. If the columns were pruned (or ignored), the join would fall back to WKB and return
    the correct match — so an empty result is what proves the precomputed index is in effect.
    """
    pts, polys = _pts_polys_for_bbox()
    pts = pts.where(daft.col("pid") == 1)  # single point (1,1), inside the polygon

    wrong = polys.with_spatial_bbox("qg").with_columns(
        {
            "rtree_min_x": daft.col("rtree_min_x") + daft.col("shift"),
            "rtree_min_y": daft.col("rtree_min_y") + daft.col("shift"),
            "rtree_max_x": daft.col("rtree_max_x") + daft.col("shift"),
            "rtree_max_y": daft.col("rtree_max_y") + daft.col("shift"),
        }
    )
    out = pts.join(wrong, on=st_intersects(wrong["qg"], pts["pg"])).select("pid", "qid").to_pydict()
    assert out["pid"] == [], "corrupted rtree_* bbox was ignored — the precomputed index is not being used"

    # Sanity: with the CORRECT precomputed bbox, the same join finds the match.
    correct = polys.with_spatial_bbox("qg")
    ok = pts.join(correct, on=st_intersects(correct["qg"], pts["pg"])).select("pid", "qid").to_pydict()
    assert ok["pid"] == [1]


# ── Full ON-predicate enforcement in the NLJ filter ────────────────────────────


def test_spatial_join_composite_equi_key():
    """Two equality columns + a spatial predicate must both be enforced, not just the spatial one."""
    pts = daft.from_pydict(
        {
            "region": ["a", "a", "b"],
            "zone": [1, 2, 1],
            "pid": [1, 2, 3],
            "x": [1.0, 1.0, 1.0],
            "y": [1.0, 1.0, 1.0],
        }
    ).select("region", "zone", "pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    polys = daft.from_pydict(
        {
            "region": ["a", "b"],
            "zone": [1, 1],
            "qid": [10, 20],
            "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((0 0,2 0,2 2,0 2,0 0))"],
        }
    ).select(
        daft.col("region").alias("pregion"),
        daft.col("zone").alias("pzone"),
        "qid",
        st_geomfromtext(daft.col("wkt")).alias("qg"),
    )
    got = (
        pts.join(
            polys,
            on=(pts["region"] == polys["pregion"])
            & (pts["zone"] == polys["pzone"])
            & st_intersects(polys["qg"], pts["pg"]),
        )
        .select("pid", "qid")
        .sort(["pid", "qid"])
        .to_pydict()
    )
    # pid=2 (region=a, zone=2) has no polygon with zone=2 and must NOT match qid=10,
    # even though it is spatially inside qid=10's polygon.
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (3, 20)]


def test_spatial_join_null_key_never_matches():
    """A NULL equi-join key must never match another NULL key under standard `=` semantics."""
    left = daft.from_pydict(
        {"lid": [1, 2], "key": [None, "k"], "x": [1.0, 1.0], "y": [1.0, 1.0]}
    ).select("lid", "key", st_point(daft.col("x"), daft.col("y")).alias("lg"))
    # Alias the right-side key to "rkey" to avoid same-name ambiguity in the predicate
    # resolver (see test_spatial_join_partitioned_by_key above) — this only renames the
    # schema field and does not change the NULL-collision semantics under test.
    right = daft.from_pydict(
        {"rid": [10, 11], "key": [None, "k"], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"] * 2}
    ).select("rid", daft.col("key").alias("rkey"), st_geomfromtext(daft.col("wkt")).alias("rg"))
    got = (
        left.join(right, on=(left["key"] == right["rkey"]) & st_intersects(right["rg"], left["lg"]))
        .select("lid", "rid")
        .sort(["lid", "rid"])
        .to_pydict()
    )
    assert list(zip(got["lid"], got["rid"])) == [(2, 11)]


def test_spatial_join_literal_none_string_key_does_not_match_null():
    """A key column holding the literal string 'None' must not join against NULL keys
    (today both str_value-render to "None" and collide into one group)."""
    left = daft.from_pydict(
        {"lid": [1], "key": ["None"], "x": [1.0], "y": [1.0]}
    ).select("lid", "key", st_point(daft.col("x"), daft.col("y")).alias("lg"))
    # Alias the right-side key to "rkey" to avoid same-name ambiguity in the predicate
    # resolver (see test_spatial_join_partitioned_by_key above) — this only renames the
    # schema field and does not change the NULL-vs-"None" semantics under test.
    right = daft.from_pydict(
        {"rid": [10], "key": [None], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select("rid", daft.col("key").alias("rkey"), st_geomfromtext(daft.col("wkt")).alias("rg"))
    right = right.with_column("rkey", right["rkey"].cast(daft.DataType.string()))
    got = (
        left.join(right, on=(left["key"] == right["rkey"]) & st_intersects(right["rg"], left["lg"]))
        .select("lid", "rid")
        .to_pydict()
    )
    assert got["lid"] == []


def test_spatial_join_null_safe_key_collision():
    """A literal string "None" must NOT null-safe-match a real NULL key, even though both
    render to the same string "None" via `str_value` during partition-key R-tree grouping
    and would land in the same candidate group.

    `FilterNullJoinKey` only strips NULLs ahead of STANDARD (`=`) equi-keys — it explicitly
    skips null-safe (`<=>`) keys (see `filter_null_join_key.rs`, `!*null_eq_null` filter) —
    so the real NULL on the right survives to reach the spatial NLJ's candidate-generation
    path. Pre-fix, the NLJ filter carried only the spatial residual, so once candidate
    generation merged the "None"/NULL groups by `str_value`, the pair was emitted with no
    equality re-check. Post-fix, the complete filter re-evaluates `key <=> rkey`, which is
    false for a literal string vs a real NULL under null-safe semantics, so no row joins.
    """
    left = daft.from_pydict(
        {"lid": [1], "key": ["None"], "x": [1.0], "y": [1.0]}
    ).select("lid", "key", st_point(daft.col("x"), daft.col("y")).alias("lg"))
    # Alias the right-side key to "rkey" to avoid same-name ambiguity in the predicate
    # resolver (see test_spatial_join_partitioned_by_key above) — this only renames the
    # schema field and does not change the NULL-vs-"None" semantics under test.
    right = daft.from_pydict(
        {"rid": [10], "key": [None], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select("rid", daft.col("key").alias("rkey"), st_geomfromtext(daft.col("wkt")).alias("rg"))
    right = right.with_column("rkey", right["rkey"].cast(daft.DataType.string()))
    got = (
        left.join(
            right,
            on=left["key"].eq_null_safe(right["rkey"]) & st_intersects(right["rg"], left["lg"]),
        )
        .select("lid", "rid")
        .to_pydict()
    )
    # Under null-safe (`<=>`) semantics a literal "None" string is NOT equal to NULL, so
    # no row should join — even though both spatially intersect the same polygon.
    assert got["lid"] == []


def test_spatial_join_cross_dtype_equi_key():
    """Equi-key columns holding EQUAL values at DIFFERENT dtypes (Date `2024-01-01` vs
    Timestamp `2024-01-01T00:00:00`) must still join: the translate.rs dtype guard in the
    `partition_key` closure detects the mismatch and falls back to unpartitioned candidate
    generation with the complete filter, rather than letting per-key `str_value` grouping
    place the matching rows in different groups and silently drop the row.

    Date vs Timestamp is used (per the guard's own comment in translate.rs) rather than
    Int64 vs Float64: Rust's `{}` Display renders `1.0f64` as `"1"`, identical to `1i64`'s
    `"1"`, so an Int64/Float64 pair does NOT actually collide differently under
    `str_value` and would not RED pre-fix (verified empirically). Date's `str_value`
    renders as `"2024-01-01"` and Timestamp's as `"2024-01-01T00:00:00"` (or similar,
    always including a time component), which DO differ, so this pair genuinely exercises
    the guard.
    """
    left = daft.from_pydict(
        {"lid": [1], "key": [datetime.date(2024, 1, 1)], "x": [1.0], "y": [1.0]}
    ).select("lid", "key", st_point(daft.col("x"), daft.col("y")).alias("lg"))
    # Alias the right-side key to "rkey" to avoid same-name ambiguity in the predicate
    # resolver (see test_spatial_join_partitioned_by_key above).
    right = daft.from_pydict(
        {
            "rid": [10],
            "rkey": [datetime.datetime(2024, 1, 1)],
            "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"],
        }
    ).select("rid", "rkey", st_geomfromtext(daft.col("wkt")).alias("rg"))
    got = (
        left.join(
            right,
            on=(left["key"] == right["rkey"]) & st_intersects(right["rg"], left["lg"]),
        )
        .select("lid", "rid")
        .to_pydict()
    )
    # key=2024-01-01 (Date) == rkey=2024-01-01T00:00:00 (Timestamp), and both spatially
    # intersect the polygon.
    assert list(zip(got["lid"], got["rid"])) == [(1, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="SpatialHashJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_spatial_hash_join_does_not_hash_collide_different_keys():
    """Many distinct keys, few partitions: hash collisions are guaranteed. The equi-key
    must still be enforced, not just the spatial predicate.

    Note: written as an equi-join followed by `.where(st_intersects(...))` rather than a
    combined `on=` predicate. This exercises the `Filter(spatial) -> [Project?] ->
    Join(equi)` shape of the distributed rewrite (see translate.rs f_down) — the WHERE
    clause is a separate Filter node above an equi-only Join. A combined `on=` predicate
    instead keeps the equality and spatial conjuncts together on the Join node itself (no
    separate Filter node above the Join); that bare-Join shape is covered by
    `test_distributed_spatial_join_combined_on_predicate` below, which routes through the
    same `SpatialHashJoinNode` via a second f_down branch. Both shapes are verified via
    `df.explain(True)` showing `SpatialHashJoin`; the semantics under test are identical
    either way.
    """
    n = 200
    pts = daft.from_pydict(
        {
            "key": [str(i) for i in range(n)],
            "pid": list(range(n)),
            "x": [1.0] * n,
            "y": [1.0] * n,
        }
    ).select("key", "pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    # Every polygon covers the SAME area as every point, so the spatial predicate
    # alone matches everything — only the equi-key restricts matches.
    polys = daft.from_pydict(
        {
            "pkey": [str(i) for i in range(n)],
            "qid": list(range(n)),
            "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"] * n,
        }
    ).select("pkey", "qid", st_geomfromtext(daft.col("wkt")).alias("qg"))

    got = (
        pts.join(polys, left_on="key", right_on="pkey")
        .where(st_intersects(daft.col("qg"), daft.col("pg")))
        .select("pid", "qid")
        .to_pydict()
    )
    assert sorted(got["pid"]) == list(range(n))
    assert all(pid == qid for pid, qid in zip(got["pid"], got["qid"]))


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="SpatialHashJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_spatial_join_combined_on_predicate():
    """The natural way to write a distributed spatial join: a single combined `on=`
    predicate mixing an equality key and a spatial predicate, e.g.
    `df.join(other, on=(a == b) & st_intersects(...))`.

    Unlike `test_distributed_spatial_hash_join_does_not_hash_collide_different_keys`
    (which uses `.where(...)` to produce a separate Filter node above an equi-only
    Join), this shape produces a BARE `Join` node whose `on` already contains both the
    equality conjunct and the spatial residual, with no wrapping Filter. Before the
    fix, this shape fell through to the generic distributed join translator, which
    panics with `todo!("FLOTILLA_MS?: Implement non-equality joins")` as soon as
    `split_eq_preds` leaves a non-empty (spatial) residual — see translate_join.rs.

    Many distinct keys, few partitions: hash collisions are guaranteed, so this also
    proves the equi-key is genuinely enforced (not just the spatial predicate) even
    though the equi-key and spatial predicate are combined in one ON clause.
    """
    n = 200
    pts = daft.from_pydict(
        {
            "key": [str(i) for i in range(n)],
            "pid": list(range(n)),
            "x": [1.0] * n,
            "y": [1.0] * n,
        }
    ).select("key", "pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    # Every polygon covers the SAME area as every point, so the spatial predicate
    # alone matches everything — only the equi-key restricts matches.
    polys = daft.from_pydict(
        {
            "pkey": [str(i) for i in range(n)],
            "qid": list(range(n)),
            "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"] * n,
        }
    ).select("pkey", "qid", st_geomfromtext(daft.col("wkt")).alias("qg"))

    got = (
        pts.join(polys, on=(pts["key"] == polys["pkey"]) & st_intersects(polys["qg"], pts["pg"]))
        .select("pid", "qid")
        .to_pydict()
    )
    assert sorted(got["pid"]) == list(range(n))
    assert all(pid == qid for pid, qid in zip(got["pid"], got["qid"]))


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_pure_spatial_join_broadcasts_small_side():
    """A PURE spatial `on=` predicate — no equi key at all — must work on the
    distributed runner by broadcasting the small side and running the R-tree
    NLJ against it per task. Before this existed, the shape fell into the
    generic join translator's `todo!()` for non-equality joins."""
    pts = daft.from_pydict(
        {"pid": [1, 2, 3, 4], "x": [1.0, 9.0, 1.5, 50.0], "y": [1.0, 9.0, 1.5, 50.0]}
    ).select("pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    polys = daft.from_pydict(
        {
            "qid": [10, 20],
            "wkt": [
                "POLYGON((0 0,2 0,2 2,0 2,0 0))",
                "POLYGON((8 8,10 8,10 10,8 10,8 8))",
            ],
        }
    ).select("qid", st_geomfromtext(daft.col("wkt")).alias("qg"))

    from daft.functions import st_contains

    got = (
        pts.join(polys, on=st_contains(polys["qg"], pts["pg"]))
        .select("pid", "qid")
        .sort(["pid", "qid"])
        .to_pydict()
    )
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (2, 20), (3, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_pure_spatial_join_small_side_on_left():
    """Same, with the SMALL (broadcast/build) side as the LEFT input and the
    probe geometry as arg0 — both the side-selection and the argument-order
    handling must hold."""
    from daft.functions import st_within

    polys = daft.from_pydict({"qid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}).select(
        "qid", st_geomfromtext(daft.col("wkt")).alias("qg")
    )
    pts = daft.from_pydict(
        {"pid": [1, 2], "x": [1.0, 9.0], "y": [1.0, 9.0]}
    ).select("pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))

    got = (
        polys.join(pts, on=st_within(pts["pg"], polys["qg"]))
        .select("pid", "qid")
        .sort("pid")
        .to_pydict()
    )
    assert list(zip(got["pid"], got["qid"])) == [(1, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_pure_spatial_join_too_large_gives_clear_error():
    """When NEITHER side fits under the broadcast threshold AND the predicate
    is not supported by the grid rewrite (st_dwithin needs distance-padded
    coverings — not implemented), the planner must fail with an actionable
    message (bucket / partition key / threshold), not the generic
    non-equality-join `todo!()` panic."""
    from daft.functions import st_dwithin

    pts = daft.from_pydict({"pid": [1], "x": [1.0], "y": [1.0]}).select(
        "pid", st_point(daft.col("x"), daft.col("y")).alias("pg")
    )
    polys = daft.from_pydict({"qid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}).select(
        "qid", st_geomfromtext(daft.col("wkt")).alias("qg")
    )

    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        with pytest.raises(Exception, match="broadcast"):
            pts.join(polys, on=st_dwithin(polys["qg"], pts["pg"], 1.0)).collect()


def _plan_text(df) -> str:
    import contextlib
    import io

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(True)
    return buf.getvalue()


def _cross_join_points_polys():
    pts = daft.from_pydict(
        {"pid": [1, 2, 3, 4], "x": [1.0, 9.0, 1.5, 50.0], "y": [1.0, 9.0, 1.5, 50.0]}
    ).select("pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))
    polys = daft.from_pydict(
        {
            "qid": [10, 20],
            "wkt": [
                "POLYGON((0 0,2 0,2 2,0 2,0 0))",
                "POLYGON((8 8,10 8,10 10,8 10,8 8))",
            ],
        }
    ).select("qid", st_geomfromtext(daft.col("wkt")).alias("qg"))
    return pts, polys


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_cross_join_with_spatial_where_broadcasts():
    """`how="cross"` followed by a spatial `.where()` is an inner join with no
    keys under a spatial Filter. It must plan as the broadcast R-tree join, not
    a CrossJoin that runs one task per pair of partitions (on pbldg-scale
    inputs, 49 x 158 = 7,742 tasks that kept the scheduler busy for hours)."""
    from daft.functions import st_contains

    pts, polys = _cross_join_points_polys()
    df = pts.join(polys, how="cross").where(st_contains(daft.col("qg"), daft.col("pg"))).select("pid", "qid")

    plan = _plan_text(df)
    assert "BroadcastSpatialJoin" in plan
    assert "CrossJoin" not in plan
    got = df.sort(["pid", "qid"]).to_pydict()
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (2, 20), (3, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_cross_join_with_spatial_where_small_side_on_left():
    """Same, with the polygons on the LEFT of the cross join and the probe
    geometry as the predicate's first argument."""
    from daft.functions import st_within

    pts, polys = _cross_join_points_polys()
    df = polys.join(pts, how="cross").where(st_within(daft.col("pg"), daft.col("qg"))).select("pid", "qid")

    assert "BroadcastSpatialJoin" in _plan_text(df)
    got = df.sort(["pid", "qid"]).to_pydict()
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (2, 20), (3, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_cross_join_with_mixed_where_keeps_every_conjunct():
    """A non-spatial conjunct in the same WHERE must still filter: the local
    NLJ enforces the whole predicate, not only its spatial part. The conjunct
    reads both sides, so it cannot be pushed below the join."""
    from daft.functions import st_contains

    pts, polys = _cross_join_points_polys()
    df = (
        pts.join(polys, how="cross")
        .where(st_contains(daft.col("qg"), daft.col("pg")) & (daft.col("qid") != daft.col("pid") * 10))
        .select("pid", "qid")
    )

    assert "BroadcastSpatialJoin" in _plan_text(df)
    got = df.sort(["pid", "qid"]).to_pydict()
    assert list(zip(got["pid"], got["qid"])) == [(3, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_cross_join_with_spatial_where_too_large_keeps_cross_join():
    """When neither side fits under the broadcast threshold, the cross join is
    kept (it is a valid plan, only slow), unlike the `on=` shape, which errors:
    the same query must still return the same rows."""
    from daft.functions import st_contains

    pts, polys = _cross_join_points_polys()
    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        df = pts.join(polys, how="cross").where(st_contains(daft.col("qg"), daft.col("pg"))).select("pid", "qid")
        plan = _plan_text(df)
        got = df.sort(["pid", "qid"]).to_pydict()
    assert "BroadcastSpatialJoin" not in plan
    assert "CrossJoin" in plan
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (2, 20), (3, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
def test_distributed_cross_join_never_broadcasts_a_side_of_unknown_size(tmp_path):
    """A side with no size estimate reports 0 bytes. The cross join it would
    replace was memory-bounded, so the keyless WHERE path must not broadcast
    it: here the polygons are over the 1-byte threshold and the glob side's
    size is unknown, so the cross join is kept."""
    from daft.functions import st_contains

    for name in ("a", "b"):
        (tmp_path / f"{name}.txt").write_text(name)
    files = daft.from_glob_path(str(tmp_path / "*.txt")).select(
        daft.col("path"), st_point(daft.lit(1.0), daft.lit(1.0)).alias("pg")
    )
    _, polys = _cross_join_points_polys()
    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        df = files.join(polys, how="cross").where(st_contains(daft.col("qg"), daft.col("pg"))).select("path", "qid")
        plan = _plan_text(df)
        got = df.to_pydict()
    assert "BroadcastSpatialJoin" not in plan
    assert "CrossJoin" in plan
    assert sorted(got["qid"]) == [10, 10]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="grid spatial join only exists in the distributed (Ray) pipeline",
)
def test_distributed_grid_spatial_join_when_neither_side_broadcastable():
    """A pure spatial join where NEITHER side fits the broadcast threshold must
    run via the planner-synthesized grid: explode the sides by geohash covering
    cells, equi-join on cell, and dedup with the reference-cell conjunct.

    The polygon spans MULTIPLE gh6 cells (~0.011° x 0.0055°), and its matching
    points sit in DIFFERENT cells of that cover — so correctness requires the
    explode (a single-cell assignment would miss one point) and exactly-once
    output requires the reference-cell dedup (naive cell-joins emit the pair
    once per shared cell)."""
    from daft.functions import st_contains

    # Polygon covering [0, 0.02] x [0, 0.02] degrees: ~2x4 gh6 cells.
    polys = daft.from_pydict(
        {"qid": [10, 20], "wkt": [
            "POLYGON((0 0,0.02 0,0.02 0.02,0 0.02,0 0))",
            "POLYGON((1 1,1.001 1,1.001 1.001,1 1.001,1 1))",
        ]}
    ).select("qid", st_geomfromtext(daft.col("wkt")).alias("qg"))
    pts = daft.from_pydict(
        {
            "pid": [1, 2, 3],
            "x": [0.001, 0.015, 0.5],
            "y": [0.001, 0.015, 0.5],
        }
    ).select("pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))

    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        got = (
            pts.join(polys, on=st_contains(polys["qg"], pts["pg"]))
            .select("pid", "qid")
            .sort(["pid", "qid"])
            .to_pydict()
        )
    # Exactly-once pairs: pid 1 and 2 in poly 10 (different cells), pid 3 nowhere.
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (2, 10)]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="grid spatial join only exists in the distributed (Ray) pipeline",
)
def test_distributed_grid_spatial_join_poly_poly_exactly_once():
    """Both sides multi-cell (polygon x polygon st_intersects): overlapping
    rects share SEVERAL covering cells, so without the reference-cell dedup
    the pair would be emitted once per shared cell."""
    from daft.functions import st_intersects

    left = daft.from_pydict(
        {"lid": [1, 2], "wkt": [
            "POLYGON((0 0,0.03 0,0.03 0.03,0 0.03,0 0))",
            "POLYGON((5 5,5.001 5,5.001 5.001,5 5.001,5 5))",
        ]}
    ).select("lid", st_geomfromtext(daft.col("wkt")).alias("lg"))
    right = daft.from_pydict(
        {"rid": [10], "wkt": ["POLYGON((0.01 0.01,0.04 0.01,0.04 0.04,0.01 0.04,0.01 0.01))"]}
    ).select("rid", st_geomfromtext(daft.col("wkt")).alias("rg"))

    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        got = (
            left.join(right, on=st_intersects(left["lg"], right["rg"]))
            .select("lid", "rid")
            .sort(["lid", "rid"])
            .to_pydict()
        )
    assert list(zip(got["lid"], got["rid"])) == [(1, 10)], "pair must appear EXACTLY once"


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="grid spatial join only exists in the distributed (Ray) pipeline",
)
def test_distributed_grid_spatial_join_adaptive_mixed_scale():
    """One build polygon is ~2 DEGREES wide (a region-scale geometry: >60k gh6
    cells, far past the fixed-precision covering cap) alongside a normal
    building-scale polygon. The adaptive grid must coarsen the big row's cells
    instead of erroring, keep the small row fine, and still produce exact,
    exactly-once pairs for points in BOTH — including a point in the big
    polygon but outside the small one's cells entirely."""
    from daft.functions import st_contains

    polys = daft.from_pydict(
        {"qid": [10, 20], "wkt": [
            "POLYGON((0 0,2 0,2 2,0 2,0 0))",          # ~2° region-scale
            "POLYGON((0.5 0.5,0.502 0.5,0.502 0.502,0.5 0.502,0.5 0.5))",  # ~200 m
        ]}
    ).select("qid", st_geomfromtext(daft.col("wkt")).alias("qg"))
    pts = daft.from_pydict(
        {
            "pid": [1, 2, 3, 4],
            "x": [0.501, 1.9, 0.1, 5.0],
            "y": [0.501, 1.9, 1.5, 5.0],
        }
    ).select("pid", st_point(daft.col("x"), daft.col("y")).alias("pg"))

    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        got = (
            pts.join(polys, on=st_contains(polys["qg"], pts["pg"]))
            .select("pid", "qid")
            .sort(["pid", "qid"])
            .to_pydict()
        )
    # pid1 inside BOTH (exactly once each); pid2/pid3 only in the big one;
    # pid4 outside everything.
    assert list(zip(got["pid"], got["qid"])) == [(1, 10), (1, 20), (2, 10), (3, 10)]


@pytest.mark.timeout(60)
def test_using_join_with_spatial_where_does_not_hang():
    """Regression: a column-merging using-join (same key name both sides) under
    a spatial WHERE previously wedged .collect() forever on both runners — the
    NLJ emitted the full left+right column concatenation against the merged
    (shrunken) join schema, and the worker's arity error was swallowed. The
    translators now skip the NLJ rewrite for that shape."""
    from daft.functions import st_contains
    from daft import lit

    pts = daft.from_pydict({"eid": [1, 2, 3], "wkt": ["POINT(0.5 0.5)", "POINT(5 5)", "POINT(1.5 1.5)"]}).select(
        "eid", st_geomfromtext(daft.col("wkt")).alias("pg")
    ).with_column("_jk", lit(1))
    polys = daft.from_pydict({"qid": [10, 11], "wkt": [
        "POLYGON((0 0,0 1,1 1,1 0,0 0))", "POLYGON((1 1,1 2,2 2,2 1,1 1))",
    ]}).select("qid", st_geomfromtext(daft.col("wkt")).alias("qg")).with_column("_jk", lit(1))

    got = (
        pts.join(polys, on="_jk")
        .where(st_contains(daft.col("qg"), daft.col("pg")))
        .select("eid", "qid")
        .sort(["eid", "qid"])
        .to_pydict()
    )
    assert list(zip(got["eid"], got["qid"])) == [(1, 10), (3, 11)]


def test_fused_projection_applies_on_non_accelerated_filter():
    """Regression: a plain column select fused into the NLJ must be applied on
    EVERY operator path. The naive fallback (filter not R-tree-accelerable,
    e.g. OR-composed spatial ON) previously emitted the full join schema while
    the plan declared the projected one — silent wrong-schema output that
    by-name readers masked."""
    left = daft.from_pydict({"lid": [1, 2], "x": [1.0, 9.0], "y": [1.0, 9.0]}).select(
        "lid", st_point(daft.col("x"), daft.col("y")).alias("lg")
    )
    right = daft.from_pydict({"rid": [10, 11], "wkt": [
        "POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((8 8,10 8,10 10,8 10,8 8))",
    ]}).select("rid", st_geomfromtext(daft.col("wkt")).alias("rg"))

    out = (
        left.join(right, on=st_intersects(left["lg"], right["rg"]) | ((left["lid"] + 9) == right["rid"]))
        .select("lid", "rid")
        .collect()
    )
    assert out.column_names == ["lid", "rid"]
    tbl = out.to_pydict()
    assert set(tbl.keys()) == {"lid", "rid"}
    assert sorted(zip(tbl["lid"], tbl["rid"])) == [(1, 10), (2, 11)]


# ── R-tree acceleration must not be applied to unsound predicates ─────────────


def test_python_join_st_disjoint():
    """st_disjoint must not be R-tree-accelerated: its true matches typically have
    NON-intersecting bboxes, which bbox candidate generation silently drops."""
    from daft.functions import st_disjoint

    left = daft.from_pydict({"lid": [1, 2], "lx": [0.0, 100.0], "ly": [0.0, 100.0]}).select(
        daft.col("lid"), st_point(daft.col("lx"), daft.col("ly")).alias("lg")
    )
    right = daft.from_pydict({"rid": [10], "rx": [0.0], "ry": [0.0]}).select(
        daft.col("rid"), st_point(daft.col("rx"), daft.col("ry")).alias("rg")
    )
    result = (
        left.join(right, on=st_disjoint(left["lg"], right["rg"]))
        .select("lid", "rid")
        .sort("lid")
        .to_pydict()
    )
    # lid=1 coincides with rid=10 (not disjoint); lid=2 is far away (disjoint).
    assert result["lid"] == [2]
    assert result["rid"] == [10]


def test_not_st_intersects_select():
    """Direct (non-join) regression test for the Not-over-ScalarFn field-name bug.

    Negating a spatial predicate over materialized, non-aliased geometry columns must
    compute the correct boolean result instead of raising `DaftCoreException`
    'Mismatch of expected expression name and name from computed series'. This pins the
    root fix (Not/IsNull/NotNull::to_field naming) independently of the join machinery
    exercised by `test_python_join_not_st_intersects` below.
    """
    df = daft.from_pydict(
        {
            "x": [1.0, 9.0],
            "y": [1.0, 9.0],
            "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((0 0,2 0,2 2,0 2,0 0))"],
        }
    ).select(
        st_point(daft.col("x"), daft.col("y")).alias("a"),
        st_geomfromtext(daft.col("wkt")).alias("b"),
    ).collect()

    result = df.select((~st_intersects(daft.col("a"), daft.col("b"))).alias("r")).to_pydict()
    # (1,1) is inside the polygon -> st_intersects True -> negated False.
    # (9,9) is outside the polygon -> st_intersects False -> negated True.
    assert result["r"] == [False, True]


@pytest.mark.timeout(30)
def test_python_join_not_st_intersects():
    """A negated spatial predicate must skip bbox-based R-tree acceleration."""
    left = daft.from_pydict({"lid": [1, 2], "lx": [1.0, 100.0], "ly": [1.0, 100.0]}).select(
        daft.col("lid"), st_point(daft.col("lx"), daft.col("ly")).alias("lg")
    )
    right = daft.from_pydict(
        {"rid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select(daft.col("rid"), st_geomfromtext(daft.col("wkt")).alias("rg"))
    result = (
        left.join(right, on=~st_intersects(left["lg"], right["rg"]))
        .select("lid", "rid")
        .sort("lid")
        .to_pydict()
    )
    # lid=1 is inside the polygon -> excluded by NOT; lid=2 is far outside -> included.
    assert result["lid"] == [2]
    assert result["rid"] == [10]


def test_python_join_or_composed_spatial_predicate():
    """An OR-composed predicate must skip acceleration: a pair failing the spatial
    branch (and its bbox test) can still satisfy the other OR branch."""
    left = daft.from_pydict({"lid": [1, 2], "lx": [1.0, 100.0], "ly": [1.0, 100.0]}).select(
        daft.col("lid"), st_point(daft.col("lx"), daft.col("ly")).alias("lg")
    )
    right = daft.from_pydict(
        {"rid": [10], "wkt": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"]}
    ).select(daft.col("rid"), st_geomfromtext(daft.col("wkt")).alias("rg"))
    result = (
        left.join(
            right,
            on=st_intersects(left["lg"], right["rg"]) | ((left["lid"] + 8) == right["rid"]),
        )
        .select("lid", "rid")
        .sort("lid")
        .to_pydict()
    )
    # lid=1 intersects; lid=2 does not intersect but satisfies lid+8 == rid (2+8=10).
    assert result["lid"] == [1, 2]
    assert result["rid"] == [10, 10]


def _fuzz_points_shapes():
    """Points and shapes chosen to catch R-tree pruning mistakes: points exactly
    on edges and corners, long diagonal slivers with huge bounding boxes, holes,
    multipolygons, lines, an empty polygon and nulls on both sides."""
    import random

    rng = random.Random(7)
    pids, pts = [], []
    for i in range(600):
        r = rng.random()
        if r < 0.6:
            pts.append(f"POINT({rng.uniform(-5, 105)} {rng.uniform(-5, 105)})")
        elif r < 0.95:
            pts.append(f"POINT({rng.randint(0, 100)} {rng.randint(0, 100)})")
        else:
            pts.append(None)
        pids.append(i)

    qids, shapes = [], []
    for j in range(120):
        k = rng.random()
        x, y = rng.randint(0, 95), rng.randint(0, 95)
        if k < 0.45:
            w, h = rng.randint(1, 10), rng.randint(1, 10)
            s = f"POLYGON(({x} {y},{x + w} {y},{x + w} {y + h},{x} {y + h},{x} {y}))"
        elif k < 0.6:
            s = f"POLYGON(({x} {y},{x + rng.randint(1, 8)} {y},{x} {y + rng.randint(1, 8)},{x} {y}))"
        elif k < 0.7:
            s = (
                f"POLYGON(({x} {y},{x + 6} {y},{x + 6} {y + 6},{x} {y + 6},{x} {y}),"
                f"({x + 2} {y + 2},{x + 4} {y + 2},{x + 4} {y + 4},{x + 2} {y + 4},{x + 2} {y + 2}))"
            )
        elif k < 0.8:
            s = (
                f"MULTIPOLYGON((({x} {y},{x + 2} {y},{x + 2} {y + 2},{x} {y + 2},{x} {y})),"
                f"(({x + 5} {y + 5},{x + 7} {y + 5},{x + 7} {y + 7},{x + 5} {y + 7},{x + 5} {y + 5})))"
            )
        elif k < 0.88:
            s = f"POLYGON((0 {y},100 {y + 0.5},100 {y + 1.5},0 {y + 1},0 {y}))"
        elif k < 0.93:
            s = f"LINESTRING({x} {y},{x + 5} {y + 5})"
        elif k < 0.96:
            s = "POLYGON EMPTY"
        else:
            s = None
        qids.append(j)
        shapes.append(s)

    points = (
        daft.from_pydict({"pid": pids, "pw": pts})
        .into_partitions(7)
        .select("pid", st_geomfromtext(daft.col("pw")).alias("pg"))
    )
    polys = (
        daft.from_pydict({"qid": qids, "qw": shapes})
        .into_partitions(3)
        .select("qid", st_geomfromtext(daft.col("qw")).alias("qg"))
    )
    polys2 = (
        daft.from_pydict({"rid": qids, "rw": shapes})
        .into_partitions(4)
        .select("rid", st_geomfromtext(daft.col("rw")).alias("rg"))
    )
    return points, polys, polys2


def _fuzz_case(name):
    from daft.functions import (
        st_contains,
        st_covered_by,
        st_covers,
        st_dwithin,
        st_touches,
        st_within,
    )

    points, polys, polys2 = _fuzz_points_shapes()
    p, q, r = daft.col("pg"), daft.col("qg"), daft.col("rg")
    pq = ["pid", "qid"]
    return {
        "contains": (points, polys, st_contains(q, p), pq),
        "covers": (points, polys, st_covers(q, p), pq),
        "intersects": (points, polys, st_intersects(p, q), pq),
        "within_polys_left": (polys, points, st_within(p, q), pq),
        "covered_by": (points, polys, st_covered_by(p, q), pq),
        "touches": (points, polys, st_touches(q, p), pq),
        "dwithin": (points, polys, st_dwithin(p, q, 1.5), pq),
        "and_both_sides": (points, polys, st_covers(q, p) & (daft.col("qid") < daft.col("pid") % 120), pq),
        "and_pushdown": (points, polys, st_covers(q, p) & (daft.col("pid") % 2 == 1), pq),
        "or_non_spatial": (points, polys, st_covers(q, p) | (daft.col("qid") == daft.col("pid")), pq),
        "poly_poly_intersects": (polys, polys2, st_intersects(q, r), ["qid", "rid"]),
        "poly_poly_contains": (polys2, polys, st_contains(r, q), ["qid", "rid"]),
    }[name]


@pytest.mark.skipif(
    os.environ.get("DAFT_RUNNER") != "ray",
    reason="BroadcastSpatialJoinNode only exists in the distributed (Ray) pipeline",
)
@pytest.mark.parametrize(
    "name",
    [
        "contains",
        "covers",
        "intersects",
        "within_polys_left",
        "covered_by",
        "touches",
        "dwithin",
        "and_both_sides",
        "and_pushdown",
        "or_non_spatial",
        "poly_poly_intersects",
        "poly_poly_contains",
    ],
)
def test_distributed_cross_join_spatial_where_matches_cross_join(name):
    """The broadcast R-tree plan must return exactly the rows of the plain
    CrossJoin + Filter it replaces, over multi-partition inputs with edge
    cases (boundary points, huge-bbox slivers, holes, empties, nulls)."""
    left, right, pred, keys = _fuzz_case(name)

    def run():
        df = left.join(right, how="cross").where(pred).select(*keys)
        d = df.to_pydict()
        return _plan_text(df), sorted(zip(*(d[k] for k in keys)))

    rtree_plan, rtree_rows = run()
    with daft.execution_config_ctx(broadcast_join_size_bytes_threshold=1):
        cross_plan, cross_rows = run()

    assert "BroadcastSpatialJoin" in rtree_plan
    assert "CrossJoin" in cross_plan
    assert len(rtree_rows) > 0
    assert rtree_rows == cross_rows
