from __future__ import annotations

import math

import pyarrow as pa
import pytest

import daft
import daft.functions
from daft.functions import st_touches, st_disjoint, st_dump, st_dumprings, st_equals, st_crosses, st_overlaps, st_geomfromtext, st_distance, st_buffer, st_area, st_isvalid, st_envelope, list_count


def _great_circle_distance(
    lat1: list[float | None],
    lon1: list[float | None],
    lat2: list[float | None],
    lon2: list[float | None],
) -> list[float | None]:
    df = daft.from_pydict({"lat1": lat1, "lon1": lon1, "lat2": lat2, "lon2": lon2})
    return df.select(
        daft.functions.great_circle_distance(df["lat1"], df["lon1"], df["lat2"], df["lon2"]).alias("distance")
    ).to_pydict()["distance"]


def _assert_distance_results(
    actual: list[float | None],
    expected: list[float | None],
) -> None:
    assert len(actual) == len(expected)
    for actual_value, expected_value in zip(actual, expected):
        if expected_value is None:
            assert actual_value is None
        else:
            assert actual_value == pytest.approx(expected_value, rel=1e-6)


@pytest.mark.parametrize(
    "lat1,lon1,lat2,lon2,expected",
    [
        pytest.param(
            [0.0, 10.0, 20.0],
            [0.0, 10.0, 20.0],
            [1.0, 11.0, 21.0],
            [1.0, 11.0, 21.0],
            [157249.38127194397, 155941.21480117142, 152354.11114794918],
            id="diagonal_one_degree_offsets",
        ),
        pytest.param([0.0], [0.0], [0.0], [0.0], [0.0], id="same_point_is_zero"),
        pytest.param(
            [0.0],
            [0.0],
            [0.0],
            [180.0],
            [math.pi * 6_371_000.0],
            id="antipodal_along_equator",
        ),
        pytest.param(
            [90.0],
            [0.0],
            [-90.0],
            [0.0],
            [math.pi * 6_371_000.0],
            id="pole_to_pole",
        ),
        pytest.param(
            [0.0],
            [0.0],
            [0.0],
            [1.0],
            [111194.92664455873],
            id="one_degree_along_equator",
        ),
        pytest.param(
            [0.0000001],
            [0.0],
            [-0.0000001],
            [179.9999999],
            [math.pi * 6_371_000.0],
            id="near_antipodal_does_not_nan",
        ),
        pytest.param(
            [None, 10.0, None],
            [0.0, None, 20.0],
            [1.0, 11.0, 21.0],
            [1.0, 11.0, None],
            [None, None, None],
            id="any_null_input_yields_null",
        ),
        pytest.param(
            [0.0, None],
            [0.0, None],
            [0.0, None],
            [0.0, None],
            [0.0, None],
            id="mixed_null_and_non_null_rows",
        ),
    ],
)
def test_great_circle_distance(
    lat1: list[float | None],
    lon1: list[float | None],
    lat2: list[float | None],
    lon2: list[float | None],
    expected: list[float | None],
) -> None:
    actual = _great_circle_distance(lat1, lon1, lat2, lon2)
    _assert_distance_results(actual, expected)


@pytest.mark.parametrize(
    "lat1,lon1,lat2,lon2,expected",
    [
        pytest.param([float("nan")], [0.0], [0.0], [1.0], [None], id="nan_lat1_yields_null"),
        pytest.param([0.0], [float("inf")], [0.0], [1.0], [None], id="inf_lon1_yields_null"),
        pytest.param([91.0], [0.0], [0.0], [1.0], [None], id="lat1_out_of_range_yields_null"),
        pytest.param([0.0], [181.0], [0.0], [1.0], [None], id="lon1_out_of_range_yields_null"),
        pytest.param([0.0], [0.0], [-91.0], [1.0], [None], id="lat2_out_of_range_yields_null"),
        pytest.param([0.0], [0.0], [0.0], [-181.0], [None], id="lon2_out_of_range_yields_null"),
        pytest.param(
            [0.0, 91.0, 0.0, float("nan")],
            [0.0, 0.0, 181.0, 0.0],
            [0.0, 0.0, 0.0, 0.0],
            [1.0, 1.0, 1.0, 1.0],
            [111194.92664455873, None, None, None],
            id="mixed_valid_and_invalid_rows",
        ),
    ],
)
def test_great_circle_distance_invalid_inputs_yield_null(
    lat1: list[float | None],
    lon1: list[float | None],
    lat2: list[float | None],
    lon2: list[float | None],
    expected: list[float | None],
) -> None:
    actual = _great_circle_distance(lat1, lon1, lat2, lon2)
    _assert_distance_results(actual, expected)


@pytest.mark.parametrize(
    "arrow_type,lat1,lon1,lat2,lon2,expected",
    [
        pytest.param(
            pa.int32(),
            [0],
            [0],
            [0],
            [1],
            111194.92664455873,
            id="int32_inputs_cast_to_float64",
        ),
        pytest.param(
            pa.float32(),
            [0.0],
            [0.0],
            [0.0],
            [1.0],
            111194.92664455873,
            id="float32_inputs_cast_to_float64",
        ),
    ],
)
def test_great_circle_distance_numeric_input_types(
    arrow_type: pa.DataType,
    lat1: list[int | float],
    lon1: list[int | float],
    lat2: list[int | float],
    lon2: list[int | float],
    expected: float,
) -> None:
    table = pa.table(
        {
            "lat1": pa.array(lat1, type=arrow_type),
            "lon1": pa.array(lon1, type=arrow_type),
            "lat2": pa.array(lat2, type=arrow_type),
            "lon2": pa.array(lon2, type=arrow_type),
        }
    )
    df = daft.from_arrow(table)
    actual: list[float | None] = df.select(
        daft.functions.great_circle_distance(df["lat1"], df["lon1"], df["lat2"], df["lon2"]).alias("distance")
    ).to_pydict()["distance"]
    assert actual[0] == pytest.approx(expected, rel=1e-6)


def test_great_circle_distance_sql_smoke() -> None:
    actual: list[float | None] = daft.sql(
        "SELECT great_circle_distance(0.0, 0.0, 0.0, 1.0) AS distance",
    ).to_pydict()["distance"]
    assert actual[0] == pytest.approx(111194.92664455873, rel=1e-6)


# ── Spatial predicate tests ──────────────────────────────────────────────────


def test_st_disjoint_and_touches():
    # two unit squares sharing an edge → touch, not disjoint
    a = "POLYGON((0 0,1 0,1 1,0 1,0 0))"
    b = "POLYGON((1 0,2 0,2 1,1 1,1 0))"
    df = daft.from_pydict({"a": [a], "b": [b]}).select(
        st_touches(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b"))).alias("t"),
        st_disjoint(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b"))).alias("d"),
    ).to_pydict()
    assert df["t"] == [True]
    assert df["d"] == [False]


def test_st_equals():
    a = "POINT(1 2)"
    df = daft.from_pydict({"a": [a]}).select(
        st_equals(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("a"))).alias("e"),
    ).to_pydict()
    assert df["e"] == [True]


def test_st_crosses():
    # A line that crosses the polygon boundary (enters the interior) → True
    line_crossing = "LINESTRING(-1 1, 3 1)"
    polygon = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    # A line entirely outside → False
    line_outside = "LINESTRING(5 5, 6 6)"
    df = daft.from_pydict({"line": [line_crossing, line_outside], "poly": [polygon, polygon]}).select(
        st_crosses(st_geomfromtext(daft.col("line")), st_geomfromtext(daft.col("poly"))).alias("c"),
    ).to_pydict()
    assert df["c"] == [True, False]


def test_geodesic_distance_meters():
    # Great-circle distance between two lon/lat points; planar vs spheroid differ massively.
    # POINT(0 0) = lon=0, lat=0; POINT(0 1) = lon=0, lat=1 (1° latitude difference).
    # Planar (Euclidean) distance is 1.0 (coordinate units).
    # WGS84 geodesic: geographiclib gives ~110574 m for 1° lat at equator.
    a = "POINT(0 0)"
    b = "POINT(0 1)"
    df = daft.from_pydict({"a": [a], "b": [b]}).select(
        st_distance(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b"))).alias("planar"),
        st_distance(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")), use_spheroid=True).alias("geo"),
    ).to_pydict()
    assert abs(df["planar"][0] - 1.0) < 1e-9      # planar = 1.0 (degrees)
    assert abs(df["geo"][0] - 110574.0) < 200.0   # geodesic meters, WGS84 (geo crate)


def test_geodesic_area_ignores_ring_winding():
    # A ~10 m x 11 m lot. Clockwise exteriors (ESRI/shapefile convention) used to
    # measure the rest of the globe (~5.1e14 m^2).
    ccw = "POLYGON((-85.9 33.76,-85.8999 33.76,-85.8999 33.7601,-85.9 33.7601,-85.9 33.76))"
    cw = "POLYGON((-85.9 33.76,-85.9 33.7601,-85.8999 33.7601,-85.8999 33.76,-85.9 33.76))"
    # 0.002 deg square with a 0.001 deg hole; the hole is wound counter-clockwise
    # (same as the exterior), so it must still be subtracted.
    holed = (
        "POLYGON((-85.9 33.76,-85.898 33.76,-85.898 33.762,-85.9 33.762,-85.9 33.76),"
        "(-85.8995 33.7605,-85.8985 33.7605,-85.8985 33.7615,-85.8995 33.7615,-85.8995 33.7605))"
    )
    solid = "POLYGON((-85.9 33.76,-85.898 33.76,-85.898 33.762,-85.9 33.762,-85.9 33.76))"
    hole = "POLYGON((-85.8995 33.7605,-85.8985 33.7605,-85.8985 33.7615,-85.8995 33.7615,-85.8995 33.7605))"
    # The same lot twice, 0.001 deg apart: one part counter-clockwise, one clockwise.
    multi = (
        "MULTIPOLYGON(((-85.9 33.76,-85.8999 33.76,-85.8999 33.7601,-85.9 33.7601,-85.9 33.76)),"
        "((-85.899 33.76,-85.899 33.7601,-85.8989 33.7601,-85.8989 33.76,-85.899 33.76)))"
    )
    df = daft.from_pydict({"g": [ccw, cw, holed, solid, hole, multi]})
    a = df.select(st_area(st_geomfromtext(daft.col("g")), use_spheroid=True).alias("a")).to_pydict()["a"]
    assert 90 < a[0] < 115
    assert a[1] == pytest.approx(a[0], rel=1e-9)
    assert a[2] == pytest.approx(a[3] - a[4], rel=1e-9)
    assert a[5] == pytest.approx(2 * a[0], rel=1e-9)


def test_st_overlaps():
    # Two partially overlapping same-dimension polygons → True
    poly_a = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    poly_b = "POLYGON((1 1,3 1,3 3,1 3,1 1))"
    # poly_a fully contains poly_small — not an overlap (containment) → False
    poly_small = "POLYGON((0.5 0.5,1 0.5,1 1,0.5 1,0.5 0.5))"
    df = daft.from_pydict({"a": [poly_a, poly_a], "b": [poly_b, poly_small]}).select(
        st_overlaps(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b"))).alias("o"),
    ).to_pydict()
    assert df["o"] == [True, False]


def test_st_dump_schema_and_python_sql_explode() -> None:
    from daft.functions import st_astext

    df = daft.from_pydict(
        {
            "g": [
                "MULTIPOINT((0 0),(1 1))",
                "GEOMETRYCOLLECTION(POINT(2 2),MULTIPOINT((3 3),(4 4)))",
            ]
        }
    )
    dumped = df.select(st_dump(st_geomfromtext(daft.col("g"))).alias("parts"))

    assert dumped.schema()["parts"].dtype == daft.DataType.list(
        daft.DataType.struct({
            "path": daft.DataType.list(daft.DataType.int64()),
            "geom": daft.DataType.geometry(),
        })
    )

    py = (
        dumped.explode(daft.col("parts"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("parts").get("geom")).alias("wkt"),
            daft.col("parts").get("path").alias("path"),
        )
        .to_pydict()
    )
    sql = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext(g))), 'geom')) AS wkt, "
        "struct_get(explode(st_dump(st_geomfromtext(g))), 'path') AS path FROM df"
    ).to_pydict()

    expected = [
        "POINT(0 0)",
        "POINT(1 1)",
        "POINT(2 2)",
        "POINT(3 3)",
        "POINT(4 4)",
    ]
    expected_paths = [[1], [2], [1], [2, 1], [2, 2]]
    assert py["wkt"] == expected
    assert py["path"] == expected_paths
    assert sql["wkt"] == expected
    assert sql["path"] == expected_paths


def test_st_dump_postgis_multipolygon_scenario() -> None:
    """PostGIS-style ST_Dump scenario: MultiPolygon should dump into one Polygon per part."""
    from daft.functions import st_astext

    wkt = (
        "MULTIPOLYGON("
        "((0 0,0 9,9 9,9 0,0 0)),"
        "((10 10,10 19,19 19,19 10,10 10))"
        ")"
    )
    df = daft.from_pydict({"g": [wkt]}).select(
        st_dump(st_geomfromtext(daft.col("g"))).alias("parts")
    )

    exploded = (
        df.explode(daft.col("parts"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("parts").get("geom")).alias("wkt"),
            daft.col("parts").get("path").alias("path"),
        )
        .to_pydict()
    )
    assert exploded["wkt"] == [
        "POLYGON((0 0,0 9,9 9,9 0,0 0))",
        "POLYGON((10 10,10 19,19 19,19 10,10 10))",
    ]
    assert exploded["path"] == [[1], [2]]


def test_st_dump_sql_postgis_multipolygon_primary_example() -> None:
    """PostGIS-style SQL scenario: ST_Dump over MultiPolygon returns path and polygon members."""
    out = daft.sql(
        "SELECT "
        "struct_get(explode(st_dump(st_geomfromtext('MULTIPOLYGON(((0 0, 0 2, 2 2, 2 0, 0 0)), ((10 10, 10 12, 12 12, 12 10, 10 10)))'))), 'path') AS path, "
        "st_astext(struct_get(explode(st_dump(st_geomfromtext('MULTIPOLYGON(((0 0, 0 2, 2 2, 2 0, 0 0)), ((10 10, 10 12, 12 12, 12 10, 10 10)))'))), 'geom')) AS single_geom"
    ).to_pydict()
    assert out["path"] == [[1], [2]]
    assert out["single_geom"] == [
        "POLYGON((0 0,0 2,2 2,2 0,0 0))",
        "POLYGON((10 10,10 12,12 12,12 10,10 10))",
    ]


def test_st_dump_postgis_geometry_collection_scenario() -> None:
    """PostGIS-style ST_Dump scenario: GeometryCollection should be flattened."""
    from daft.functions import st_astext

    gc = (
        "GEOMETRYCOLLECTION("
        "POINT(1 2),"
        "LINESTRING(0 0,2 2),"
        "MULTIPOINT((3 3),(4 4))"
        ")"
    )
    df = daft.from_pydict({"g": [gc]}).select(
        st_dump(st_geomfromtext(daft.col("g"))).alias("parts")
    )
    exploded = (
        df.explode(daft.col("parts"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("parts").get("geom")).alias("wkt"),
            daft.col("parts").get("path").alias("path"),
        )
        .to_pydict()
    )
    assert exploded["wkt"] == [
        "POINT(1 2)",
        "LINESTRING(0 0,2 2)",
        "POINT(3 3)",
        "POINT(4 4)",
    ]
    assert exploded["path"] == [[1], [2], [3, 1], [3, 2]]


def test_st_dump_atomic_geometry_returns_singleton_list() -> None:
    """Atomic geometries should return a one-item list with the same geometry."""
    from daft.functions import st_astext

    df = daft.from_pydict({"g": ["POINT(7 8)"]}).select(
        st_dump(st_geomfromtext(daft.col("g"))).alias("parts")
    )
    exploded = (
        df.explode(daft.col("parts"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("parts").get("geom")).alias("wkt"),
            daft.col("parts").get("path").alias("path"),
        )
        .to_pydict()
    )
    assert exploded["wkt"] == ["POINT(7 8)"]
    assert exploded["path"] == [[]]


def test_st_dump_geometry_collection_nested_members_are_flattened() -> None:
    """Nested geometry members should flatten into a single list in traversal order."""
    from daft.functions import st_astext

    gc = "GEOMETRYCOLLECTION(POINT(1 1),MULTIPOINT((2 2),(3 3)))"
    df = daft.from_pydict({"g": [gc]}).select(
        st_dump(st_geomfromtext(daft.col("g"))).alias("parts")
    )
    exploded = (
        df.explode(daft.col("parts"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("parts").get("geom")).alias("wkt"),
            daft.col("parts").get("path").alias("path"),
        )
        .to_pydict()
    )
    assert exploded["wkt"] == ["POINT(1 1)", "POINT(2 2)", "POINT(3 3)"]
    assert exploded["path"] == [[1], [2, 1], [2, 2]]


def test_st_dump_failure_invalid_input_type() -> None:
    """st_dump expects Geometry/Binary and should fail on Utf8 directly."""
    df = daft.from_pydict({"g": ["POINT(0 0)"]})
    with pytest.raises(Exception, match="Geometry or Binary"):
        df.select(st_dump(daft.col("g"))).collect()


def test_st_dump_failure_unparseable_geometry_yields_null() -> None:
    """Unparseable WKT should flow through as null geometry and produce null list output."""
    df = daft.from_pydict({"g": ["POINT(0 0)", "NOT_A_GEOMETRY"]}).select(
        st_dump(st_geomfromtext(daft.col("g"))).alias("parts")
    ).to_pydict()
    assert df["parts"][0] is not None
    assert df["parts"][1] is None


def test_st_dumprings_schema_and_python_sql_explode() -> None:
    from daft.functions import st_astext

    df = daft.from_pydict(
        {
            "g": [
                "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))",
            ]
        }
    )
    dumped = df.select(st_dumprings(st_geomfromtext(daft.col("g"))).alias("rings"))

    assert dumped.schema()["rings"].dtype == daft.DataType.list(
        daft.DataType.struct({
            "path": daft.DataType.list(daft.DataType.int64()),
            "geom": daft.DataType.geometry(),
        })
    )

    py = (
        dumped.explode(daft.col("rings"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("rings").get("geom")).alias("wkt"),
            daft.col("rings").get("path").alias("path"),
        )
        .to_pydict()
    )
    sql = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dumprings(st_geomfromtext(g))), 'geom')) AS wkt, "
        "struct_get(explode(st_dumprings(st_geomfromtext(g))), 'path') AS path FROM df"
    ).to_pydict()

    expected = [
        "POLYGON((0 0,4 0,4 4,0 4,0 0))",
        "POLYGON((1 1,1 2,2 2,2 1,1 1))",
    ]
    expected_paths = [[0], [1]]
    assert py["wkt"] == expected
    assert py["path"] == expected_paths
    assert sql["wkt"] == expected
    assert sql["path"] == expected_paths


def test_st_dumprings_postgis_polygon_with_holes() -> None:
    """PostGIS ST_DumpRings scenario with two holes should return three rings."""
    from daft.functions import st_astext

    poly = (
        "POLYGON("
        "(0 0,0 10,10 10,10 0,0 0),"
        "(1 1,1 9,9 9,9 1,1 1),"
        "(2 2,2 4,4 4,4 2,2 2)"
        ")"
    )
    df = daft.from_pydict({"g": [poly]}).select(
        st_dumprings(st_geomfromtext(daft.col("g"))).alias("rings")
    )

    exploded = (
        df.explode(daft.col("rings"), ignore_empty_and_null=True)
        .select(
            st_astext(daft.col("rings").get("geom")).alias("wkt"),
            daft.col("rings").get("path").alias("path"),
        )
        .to_pydict()
    )
    assert exploded["wkt"] == [
        "POLYGON((0 0,0 10,10 10,10 0,0 0))",
        "POLYGON((1 1,1 9,9 9,9 1,1 1))",
        "POLYGON((2 2,2 4,4 4,4 2,2 2))",
    ]
    assert exploded["path"] == [[0], [1], [2]]


def test_st_dumprings_failure_non_polygon_returns_null() -> None:
    df = daft.from_pydict({"g": ["POINT(0 0)"]}).select(
        st_dumprings(st_geomfromtext(daft.col("g"))).alias("rings")
    ).to_pydict()
    assert df["rings"] == [None]


def test_st_dumprings_failure_multipolygon_returns_null_per_standard() -> None:
    """Per PostGIS docs, ST_DumpRings is Polygon-only; MultiPolygon should fail (null in Daft)."""
    multipoly = "MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)))"
    df = daft.from_pydict({"g": [multipoly]}).select(
        st_dumprings(st_geomfromtext(daft.col("g"))).alias("rings")
    ).to_pydict()
    assert df["rings"] == [None]


def test_st_dumprings_failure_invalid_input_type() -> None:
    """st_dumprings expects Geometry/Binary and should fail on Utf8 directly."""
    df = daft.from_pydict({"g": ["POLYGON((0 0,1 0,1 1,0 1,0 0))"]})
    with pytest.raises(Exception, match="Geometry or Binary"):
        df.select(st_dumprings(daft.col("g"))).collect()


def test_st_dump_sql_direct_execution() -> None:
    """SQL-first check: st_dump should work with direct SQL literals and explode."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('MULTIPOINT((0 0),(1 1))'))), 'geom')) AS wkt, "
        "struct_get(explode(st_dump(st_geomfromtext('MULTIPOINT((0 0),(1 1))'))), 'path') AS path"
    ).to_pydict()
    assert out["wkt"] == ["POINT(0 0)", "POINT(1 1)"]
    assert out["path"] == [[1], [2]]


def test_st_dumprings_sql_direct_execution() -> None:
    """SQL-first check: st_dumprings should return exterior then interior rings."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dumprings(st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))'))), 'geom')) AS wkt, "
        "struct_get(explode(st_dumprings(st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))'))), 'path') AS path"
    ).to_pydict()
    assert out["wkt"] == [
        "POLYGON((0 0,4 0,4 4,0 4,0 0))",
        "POLYGON((1 1,1 2,2 2,2 1,1 1))",
    ]
    assert out["path"] == [[0], [1]]


def test_st_dumprings_sql_non_polygon_returns_null() -> None:
    """SQL-first check: st_dumprings is Polygon-only, so Point input returns null."""
    out = daft.sql(
        "SELECT st_dumprings(st_geomfromtext('POINT(0 0)')) AS rings"
    ).to_pydict()
    assert out["rings"] == [None]


@pytest.mark.xfail(reason="Daft does not yet parse COMPOUNDCURVE/CIRCULARSTRING into dump-able geometry parts")
def test_st_dump_sql_postgis_compoundcurve_example() -> None:
    """PostGIS example: ST_Dump over COMPOUNDCURVE should emit two components."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('COMPOUNDCURVE(CIRCULARSTRING(0 0,1 1,1 0),(1 0,0 1))'))), 'geom')) AS geom"
    ).to_pydict()
    assert out["geom"] == [
        "CIRCULARSTRING(0 0,1 1,1 0)",
        "LINESTRING(1 0,0 1)",
    ]


@pytest.mark.xfail(reason="Daft does not yet parse POLYHEDRALSURFACE for ST_Dump")
def test_st_dump_sql_postgis_polyhedralsurface_example() -> None:
    """PostGIS example: ST_Dump over POLYHEDRALSURFACE should emit six polygon faces."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('POLYHEDRALSURFACE(((0 0 0,0 0 1,0 1 1,0 1 0,0 0 0)),((0 0 0,0 1 0,1 1 0,1 0 0,0 0 0)),((0 0 0,1 0 0,1 0 1,0 0 1,0 0 0)),((1 1 0,1 1 1,1 0 1,1 0 0,1 1 0)),((0 1 0,0 1 1,1 1 1,1 1 0,0 1 0)),((0 0 1,1 0 1,1 1 1,0 1 1,0 0 1)))'))), 'geom')) AS geom_ewkt"
    ).to_pydict()
    assert out["geom_ewkt"] == [
        "POLYGON((0 0 0,0 0 1,0 1 1,0 1 0,0 0 0))",
        "POLYGON((0 0 0,0 1 0,1 1 0,1 0 0,0 0 0))",
        "POLYGON((0 0 0,1 0 0,1 0 1,0 0 1,0 0 0))",
        "POLYGON((1 1 0,1 1 1,1 0 1,1 0 0,1 1 0))",
        "POLYGON((0 1 0,0 1 1,1 1 1,1 1 0,0 1 0))",
        "POLYGON((0 0 1,1 0 1,1 1 1,0 1 1,0 0 1))",
    ]


@pytest.mark.xfail(reason="Daft does not yet parse TIN for ST_Dump")
def test_st_dump_sql_postgis_tin_example() -> None:
    """PostGIS example: ST_Dump over TIN should emit triangle primitives."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('TIN (((0 0 0,0 0 1,0 1 0,0 0 0)),((0 0 0,0 1 0,1 1 0,0 0 0)))'))), 'geom')) AS wkt"
    ).to_pydict()
    assert out["wkt"] == [
        "TRIANGLE((0 0 0,0 0 1,0 1 0,0 0 0))",
        "TRIANGLE((0 0 0,0 1 0,1 1 0,0 0 0))",
    ]


def test_st_dump_sql_postgis_supported_multilinestring_components() -> None:
    """Daft-supported subset of PostGIS scenario: ST_Dump over MULTILINESTRING emits components."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('MULTILINESTRING((0 0,2 2),(2 0,0 2))'))), 'geom')) AS geom, "
        "struct_get(explode(st_dump(st_geomfromtext('MULTILINESTRING((0 0,2 2),(2 0,0 2))'))), 'path') AS path"
    ).to_pydict()
    assert out["geom"] == [
        "LINESTRING(0 0,2 2)",
        "LINESTRING(2 0,0 2)",
    ]
    assert out["path"] == [[1], [2]]


def test_st_dump_sql_postgis_supported_multipoint_components() -> None:
    """Daft-supported subset of PostGIS scenario: ST_Dump over MULTIPOINT emits points."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dump(st_geomfromtext('MULTIPOINT((10 40),(40 30),(20 20),(30 10))'))), 'geom')) AS geom, "
        "struct_get(explode(st_dump(st_geomfromtext('MULTIPOINT((10 40),(40 30),(20 20),(30 10))'))), 'path') AS path"
    ).to_pydict()
    assert out["geom"] == [
        "POINT(10 40)",
        "POINT(40 30)",
        "POINT(20 20)",
        "POINT(30 10)",
    ]
    assert out["path"] == [[1], [2], [3], [4]]


def test_st_dumprings_sql_postgis_primary_example() -> None:
    """PostGIS ST_DumpRings example adapted to Daft's List[Struct{path,geom}] output."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dumprings(st_geomfromtext('POLYGON ((1 9,9 9,9 1,1 1,1 9),(2 2,2 3,3 3,3 2,2 2),(4 2,4 4,6 4,6 2,4 2))'))), 'geom')) AS geom, "
        "struct_get(explode(st_dumprings(st_geomfromtext('POLYGON ((1 9,9 9,9 1,1 1,1 9),(2 2,2 3,3 3,3 2,2 2),(4 2,4 4,6 4,6 2,4 2))'))), 'path') AS path"
    ).to_pydict()
    assert out["geom"] == [
        "POLYGON((1 9,9 9,9 1,1 1,1 9))",
        "POLYGON((2 2,2 3,3 3,3 2,2 2))",
        "POLYGON((4 2,4 4,6 4,6 2,4 2))",
    ]
    assert out["path"] == [[0], [1], [2]]


def test_st_dumprings_sql_postgis_projection_example_equivalent() -> None:
    """Projection-style PostGIS ST_DumpRings use case, translated to Daft's explode/struct_get SQL form."""
    out = daft.sql(
        "SELECT "
        "struct_get(explode(st_dumprings(st_geomfromtext('POLYGON ((1 9,9 9,9 1,1 1,1 9),(2 2,2 3,3 3,3 2,2 2),(4 2,4 4,6 4,6 2,4 2))'))), 'path') AS path, "
        "st_astext(struct_get(explode(st_dumprings(st_geomfromtext('POLYGON ((1 9,9 9,9 1,1 1,1 9),(2 2,2 3,3 3,3 2,2 2),(4 2,4 4,6 4,6 2,4 2))'))), 'geom')) AS geom"
    ).to_pydict()
    assert out["path"] == [[0], [1], [2]]
    assert out["geom"] == [
        "POLYGON((1 9,9 9,9 1,1 1,1 9))",
        "POLYGON((2 2,2 3,3 3,3 2,2 2))",
        "POLYGON((4 2,4 4,6 4,6 2,4 2))",
    ]


def test_st_dumprings_sql_postgis_close_holes_scenario() -> None:
    """PostGIS close-hole scenario adapted to Daft: holes are within distance 1.0 of shell."""
    query = """
        WITH dumped AS (
            SELECT explode(st_dumprings(st_geomfromtext('POLYGON ((
                0 0, 10 0, 10 10, 0 10, 0 0
            ), (
                1 1, 1 2, 2 2, 2 1, 1 1
            ), (
                8.5 1, 8.5 2, 9.5 2, 9.5 1, 8.5 1
            ))'))) AS item
        ),
        rings AS (
            SELECT
                struct_get(item, 'path') AS ring_path,
                st_astext(struct_get(item, 'geom')) AS ring_wkt
            FROM dumped
            ORDER BY ring_path[0]
        )
        SELECT
            st_dwithin(
                st_geomfromtext((SELECT ring_wkt FROM rings LIMIT 1)),
                st_geomfromtext((SELECT ring_wkt FROM rings LIMIT 1 OFFSET 1)),
                1.0
            ) AS hole1_close,
            st_dwithin(
                st_geomfromtext((SELECT ring_wkt FROM rings LIMIT 1)),
                st_geomfromtext((SELECT ring_wkt FROM rings LIMIT 1 OFFSET 2)),
                1.0
            ) AS hole2_close
    """
    out = daft.sql(query).to_pydict()
    assert out["hole1_close"] == [True]
    assert out["hole2_close"] == [True]


def test_st_dumprings_sql_postgis_supported_polygon_rings() -> None:
    """Daft-supported subset of PostGIS scenario: ST_DumpRings returns exterior and interior rings."""
    out = daft.sql(
        "SELECT st_astext(struct_get(explode(st_dumprings(st_geomfromtext('POLYGON((0 0,8 0,8 8,0 8,0 0),(1 1,1 3,3 3,3 1,1 1),(5 5,5 6,6 6,6 5,5 5))'))), 'geom')) AS geom, "
        "struct_get(explode(st_dumprings(st_geomfromtext('POLYGON((0 0,8 0,8 8,0 8,0 0),(1 1,1 3,3 3,3 1,1 1),(5 5,5 6,6 6,6 5,5 5))'))), 'path') AS path"
    ).to_pydict()
    assert out["geom"] == [
        "POLYGON((0 0,8 0,8 8,0 8,0 0))",
        "POLYGON((1 1,1 3,3 3,3 1,1 1))",
        "POLYGON((5 5,5 6,6 6,6 5,5 5))",
    ]
    assert out["path"] == [[0], [1], [2]]


def test_sql_geodesic_distance():
    # Verify the SQL path exercises geodesic distance via SQLStMeasureBinary.
    # POINT(0 0) = lon=0,lat=0; POINT(0 1) = lon=0,lat=1 (1 degree latitude apart).
    # Planar Euclidean distance = 1.0 coordinate unit.
    # WGS84 geodesic distance ≈ 110574 m (geo crate / geographiclib value at equator).
    base = daft.from_pydict({"a": ["POINT(0 0)"], "b": ["POINT(0 1)"]})  # noqa: F841
    geo_out = daft.sql(
        "SELECT st_distance(st_geomfromtext(a), st_geomfromtext(b), true) AS d FROM base"
    ).to_pydict()
    assert abs(geo_out["d"][0] - 110574.0) < 300.0, f"geodesic SQL distance: {geo_out['d'][0]}"

    planar_out = daft.sql(
        "SELECT st_distance(st_geomfromtext(a), st_geomfromtext(b)) AS d FROM base"
    ).to_pydict()
    assert abs(planar_out["d"][0] - 1.0) < 1e-9, f"planar SQL distance: {planar_out['d'][0]}"


def test_sql_geodesic_length():
    # Verify SQL path for st_length with use_spheroid=true.
    # A linestring spanning 1 degree of latitude should have geodesic length ~110574 m.
    # Planar length = 1.0 coordinate unit.
    ls = daft.from_pydict({"geom": ["LINESTRING(0 0, 0 1)"]})  # noqa: F841
    geo_out = daft.sql(
        "SELECT st_length(st_geomfromtext(geom), true) AS l FROM ls"
    ).to_pydict()
    assert abs(geo_out["l"][0] - 110574.0) < 300.0, f"geodesic SQL length: {geo_out['l'][0]}"

    planar_out = daft.sql(
        "SELECT st_length(st_geomfromtext(geom)) AS l FROM ls"
    ).to_pydict()
    assert abs(planar_out["l"][0] - 1.0) < 1e-9, f"planar SQL length: {planar_out['l'][0]}"


def test_geodesic_length_polygon_returns_zero():
    # Verify geodesic st_length returns 0.0 for polygons, matching the planar branch.
    # Users needing geodesic perimeter of polygons should use st_area (GeodesicArea).
    poly = "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"
    df = daft.from_pydict({"g": [poly]}).select(
        st_geomfromtext(daft.col("g")).alias("geom")
    )
    import daft.functions as F
    result = df.select(
        F.st_length(daft.col("geom")).alias("planar"),
        F.st_length(daft.col("geom"), use_spheroid=True).alias("geodesic"),
    ).to_pydict()
    assert result["planar"][0] == 0.0, f"planar polygon length should be 0.0, got {result['planar'][0]}"
    assert result["geodesic"][0] == 0.0, f"geodesic polygon length should be 0.0, got {result['geodesic'][0]}"


# ── st_point / st_makeline tests ────────────────────────────────────────────


def test_st_point_roundtrip():
    from daft.functions import st_point, st_x, st_y
    df = daft.from_pydict({"x": [3.0], "y": [4.0]}).select(
        st_x(st_point(daft.col("x"), daft.col("y"))).alias("px"),
        st_y(st_point(daft.col("x"), daft.col("y"))).alias("py"),
    ).to_pydict()
    assert df["px"] == [3.0] and df["py"] == [4.0]


def test_st_point_null_propagation():
    from daft.functions import st_point, st_x, st_y
    df = daft.from_pydict({"x": [1.0, None, 3.0], "y": [2.0, 2.0, None]}).select(
        st_x(st_point(daft.col("x"), daft.col("y"))).alias("px"),
        st_y(st_point(daft.col("x"), daft.col("y"))).alias("py"),
    ).to_pydict()
    assert df["px"] == [1.0, None, None]
    assert df["py"] == [2.0, None, None]


def test_st_point_sql():
    result = daft.sql("SELECT st_x(st_point(3.0, 4.0)) AS px, st_y(st_point(3.0, 4.0)) AS py").to_pydict()
    assert result["px"] == [3.0]
    assert result["py"] == [4.0]


def test_st_point_scalar_broadcast():
    from daft import lit
    from daft.functions import st_point, st_x, st_y
    # column x, literal y
    df = daft.from_pydict({"x": [1.0, 2.0, 3.0]}).select(
        st_x(st_point(daft.col("x"), lit(9.0))).alias("px"),
        st_y(st_point(daft.col("x"), lit(9.0))).alias("py"),
    ).to_pydict()
    assert df["px"] == [1.0, 2.0, 3.0]
    assert df["py"] == [9.0, 9.0, 9.0]
    # literal x, column y
    df2 = daft.from_pydict({"y": [10.0, 20.0, 30.0]}).select(
        st_x(st_point(lit(5.0), daft.col("y"))).alias("px"),
        st_y(st_point(lit(5.0), daft.col("y"))).alias("py"),
    ).to_pydict()
    assert df2["px"] == [5.0, 5.0, 5.0]
    assert df2["py"] == [10.0, 20.0, 30.0]


def test_st_makeline_basic():
    from daft.functions import st_makeline, st_geomfromtext, st_astext, st_length
    df = daft.from_pydict({"a": ["POINT(0 0)"], "b": ["POINT(1 1)"]}).select(
        st_makeline(
            st_geomfromtext(daft.col("a")),
            st_geomfromtext(daft.col("b")),
        ).alias("line"),
    )
    result = df.select(
        st_astext(daft.col("line")).alias("wkt"),
        st_length(daft.col("line")).alias("len"),
    ).to_pydict()
    assert "LINESTRING" in result["wkt"][0]
    assert result["len"][0] > 0.0


def test_st_makeline_non_point_returns_null():
    from daft.functions import st_makeline, st_geomfromtext, st_astext
    # st_makeline of two polygons should return null
    df = daft.from_pydict({"a": ["POLYGON((0 0,1 0,1 1,0 1,0 0))"], "b": ["POLYGON((2 2,3 2,3 3,2 3,2 2))"]}).select(
        st_makeline(
            st_geomfromtext(daft.col("a")),
            st_geomfromtext(daft.col("b")),
        ).alias("line"),
    ).to_pydict()
    assert df["line"] == [None]


def test_st_makeline_sql():
    result = daft.sql(
        "SELECT st_astext(st_makeline(st_geomfromtext('POINT(0 0)'), st_geomfromtext('POINT(3 4)'))) AS wkt"
    ).to_pydict()
    assert "LINESTRING" in result["wkt"][0]


# ── st_buffer tests ──────────────────────────────────────────────────────────


def test_st_buffer_point_area_approx_pi():
    """Buffer of radius-1 around a point is a 32-segment circle, as PostGIS (quad_segs=8)."""
    df = daft.from_pydict({"w": ["POINT(0 0)"]})
    geom = st_geomfromtext(daft.col("w"))
    result = df.select(st_area(st_buffer(geom, 1.0)).alias("a")).to_pydict()
    area = result["a"][0]
    assert area == pytest.approx(16 * math.sin(2 * math.pi / 32), abs=1e-3)


def test_st_buffer_point_area_approx_pi_sql():
    """SQL: buffer of radius-1 around a point should have area ≈ π."""
    df = daft.from_pydict({"w": ["POINT(0 0)"]})
    result = daft.sql(
        "SELECT st_area(st_buffer(st_geomfromtext(w), 1.0)) AS a FROM df"
    ).to_pydict()
    area = result["a"][0]
    assert area == pytest.approx(16 * math.sin(2 * math.pi / 32), abs=1e-3)


def test_st_buffer_polygon_expands():
    """Buffer of a unit-square polygon should produce a larger geometry."""
    df = daft.from_pydict({"w": ["POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"]})
    geom = st_geomfromtext(daft.col("w"))
    result = df.select(st_area(st_buffer(geom, 1.0)).alias("a")).to_pydict()
    area = result["a"][0]
    # Area must be larger than the unit square (area=1)
    assert area > 1.0, f"Buffered polygon area {area} should exceed unit square area"


# ── st_isvalid tests ─────────────────────────────────────────────────────────


def test_st_isvalid_simple_square():
    """A simple square polygon is valid."""
    df = daft.from_pydict({"w": ["POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"]})
    result = df.select(st_isvalid(st_geomfromtext(daft.col("w"))).alias("v")).to_pydict()
    assert result["v"][0] is True


def test_st_isvalid_bowtie_false():
    """A bowtie (self-intersecting) polygon is invalid."""
    # Ring: (0,0)→(2,2)→(2,0)→(0,2)→(0,0) — edges cross at (1,1)
    df = daft.from_pydict({"w": ["POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))"]})
    result = df.select(st_isvalid(st_geomfromtext(daft.col("w"))).alias("v")).to_pydict()
    assert result["v"][0] is False


def test_union_area():
    """Union area = 4+4-1=7; intersection area = 1 for two overlapping 2×2 squares."""
    from daft.functions import st_union, st_intersection
    a = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    b = "POLYGON((1 1,3 1,3 3,1 3,1 1))"
    df = daft.from_pydict({"a": [a], "b": [b]}).select(
        st_area(st_union(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("u"),
        st_area(st_intersection(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("i"),
    ).to_pydict()
    assert abs(df["u"][0] - 7.0) < 1e-6, f"union area: {df['u'][0]}"
    assert abs(df["i"][0] - 1.0) < 1e-6, f"intersection area: {df['i'][0]}"


def test_difference_symdifference_area():
    """difference = 3 (A minus overlap); symdifference = 6 (total minus 2*overlap)."""
    from daft.functions import st_difference, st_symdifference
    a = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    b = "POLYGON((1 1,3 1,3 3,1 3,1 1))"
    df = daft.from_pydict({"a": [a], "b": [b]}).select(
        st_area(st_difference(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("d"),
        st_area(st_symdifference(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("sd"),
    ).to_pydict()
    assert abs(df["d"][0] - 3.0) < 1e-6, f"difference area: {df['d'][0]}"
    assert abs(df["sd"][0] - 6.0) < 1e-6, f"symdifference area: {df['sd'][0]}"


def _star(n, r1, r2, dx, dy=0.0):
    pts = [
        (dx + (r1 if i % 2 else r2) * math.cos(2 * math.pi * i / n), dy + (r1 if i % 2 else r2) * math.sin(2 * math.pi * i / n))
        for i in range(n)
    ]
    pts.append(pts[0])
    return "POLYGON((" + ",".join(f"{x!r} {y!r}" for x, y in pts) + "))"


def test_overlays_of_densely_crossing_boundaries_are_valid_and_consistent():
    """Two 3000-vertex lon/lat stars whose boundaries cross thousands of times:
    the path that indexes the many crossing points and noded pieces. Results
    are valid and their areas satisfy the set identities."""
    from daft.functions import st_difference, st_intersection, st_symdifference, st_union

    df = daft.from_pydict(
        {"a": [_star(3000, 0.01, 0.009, -73.98, 40.75)], "b": [_star(3000, 0.01, 0.009, -73.977, 40.751)]}
    ).select(st_geomfromtext(daft.col("a")).alias("a"), st_geomfromtext(daft.col("b")).alias("b"))
    a, b = daft.col("a"), daft.col("b")
    ops = {"i": st_intersection, "u": st_union, "d": st_difference, "s": st_symdifference}
    out = df.select(
        st_area(a).alias("A"),
        st_area(b).alias("B"),
        *[st_area(f(a, b)).alias(k) for k, f in ops.items()],
        *[st_isvalid(f(a, b)).alias("valid_" + k) for k, f in ops.items()],
    ).to_pydict()
    v = {k: x[0] for k, x in out.items()}
    assert all(v["valid_" + k] for k in ops)
    assert v["u"] == pytest.approx(v["A"] + v["B"] - v["i"], rel=1e-9)
    assert v["d"] == pytest.approx(v["A"] - v["i"], rel=1e-9)
    assert v["s"] == pytest.approx(v["u"] - v["i"], rel=1e-9)
    assert 0 < v["i"] < v["A"]


def test_intersection_of_touching_polygons_splits_shared_edge_at_nodes():
    """B has an extra vertex on the shared edge; the edge is split there, as GEOS does."""
    from daft.functions import st_astext, st_intersection, st_length

    df = daft.from_pydict(
        {"a": ["POLYGON((0 0,2 0,2 2,0 2,0 0))"], "b": ["POLYGON((2 0.5,3 0.5,3 1.5,2 1.5,2 1,2 0.5))"]}
    ).select(st_geomfromtext(daft.col("a")).alias("a"), st_geomfromtext(daft.col("b")).alias("b"))
    x = st_intersection(daft.col("a"), daft.col("b"))
    out = df.select(st_astext(x).alias("wkt"), st_length(x).alias("len")).to_pydict()
    assert out["wkt"] == ["MULTILINESTRING((2 0.5,2 1),(2 1,2 1.5))"]
    assert out["len"] == [1.0]


def test_overlay_point_union_is_multipoint():
    """Overlays accept non-polygon inputs, as PostGIS does: two points union to a MultiPoint."""
    from daft.functions import st_union, st_astext
    df = daft.from_pydict({"a": ["POINT(0 0)"], "b": ["POINT(1 1)"]}).select(
        st_astext(st_union(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("u"),
    ).to_pydict()
    assert df["u"] == ["MULTIPOINT((0 0),(1 1))"]


def test_overlay_sql_parity():
    """SQL overlay results match Python for union, intersection, difference, and symdifference."""
    from daft.functions import st_union, st_intersection, st_difference, st_symdifference
    a_wkt = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    b_wkt = "POLYGON((1 1,3 1,3 3,1 3,1 1))"
    df = daft.from_pydict({"a": [a_wkt], "b": [b_wkt]})  # noqa: F841
    py = daft.from_pydict({"a": [a_wkt], "b": [b_wkt]}).select(
        st_area(st_union(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("u"),
        st_area(st_intersection(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("i"),
        st_area(st_difference(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("d"),
        st_area(st_symdifference(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")))).alias("sd"),
    ).to_pydict()
    sql = daft.sql(
        "SELECT st_area(st_union(st_geomfromtext(a), st_geomfromtext(b))) AS u, "
        "st_area(st_intersection(st_geomfromtext(a), st_geomfromtext(b))) AS i, "
        "st_area(st_difference(st_geomfromtext(a), st_geomfromtext(b))) AS d, "
        "st_area(st_symdifference(st_geomfromtext(a), st_geomfromtext(b))) AS sd FROM df"
    ).to_pydict()
    assert abs(py["u"][0] - sql["u"][0]) < 1e-6, f"union parity: py={py['u'][0]} sql={sql['u'][0]}"
    assert abs(py["i"][0] - sql["i"][0]) < 1e-6, f"intersection parity: py={py['i'][0]} sql={sql['i'][0]}"
    assert abs(py["d"][0] - sql["d"][0]) < 1e-6, f"difference parity: py={py['d'][0]} sql={sql['d'][0]}"
    assert abs(py["sd"][0] - sql["sd"][0]) < 1e-6, f"symdifference parity: py={py['sd'][0]} sql={sql['sd'][0]}"


# ── st_envelope / st_convexhull / st_simplify tests ─────────────────────────


def test_envelope_is_bbox():
    """st_envelope of a linestring should be a polygon containing 'POLYGON'."""
    from daft.functions import st_astext
    g = "LINESTRING(0 0, 2 3, 1 1)"
    df = daft.from_pydict({"g": [g]}).select(
        st_astext(st_envelope(st_geomfromtext(daft.col("g")))).alias("e")
    ).to_pydict()
    assert "POLYGON" in df["e"][0].upper()
    # Verify envelope has correct extent: input spans (0,0) to (2,3), so area = 2 * 3 = 6.0
    area = daft.from_pydict({"g": [g]}).select(
        st_area(st_envelope(st_geomfromtext(daft.col("g")))).alias("a")
    ).to_pydict()
    assert abs(area["a"][0] - 6.0) < 1e-9


def test_envelope_sql_parity():
    """SQL st_envelope should return a polygon matching Python."""
    from daft.functions import st_envelope, st_astext
    df = daft.from_pydict({"g": ["LINESTRING(0 0, 2 3, 1 1)"]})
    py_result = df.select(
        st_astext(st_envelope(st_geomfromtext(daft.col("g")))).alias("e")
    ).to_pydict()
    sql_result = daft.sql("SELECT st_astext(st_envelope(st_geomfromtext(g))) AS e FROM df").to_pydict()
    assert "POLYGON" in py_result["e"][0].upper()
    assert py_result["e"][0] == sql_result["e"][0]


# ── st_boundary ─────────────────────────────────────────────────────────────

# A lon/lat parcel with a hole: outer -73.99..-73.97 x 40.74..40.76, hole
# -73.982..-73.978 x 40.748..40.752.
_PARCEL_WITH_HOLE = (
    "POLYGON((-73.99 40.74,-73.97 40.74,-73.97 40.76,-73.99 40.76,-73.99 40.74),"
    "(-73.982 40.748,-73.978 40.748,-73.978 40.752,-73.982 40.752,-73.982 40.748))"
)


def _edge_distance(points, polygon=_PARCEL_WITH_HOLE):
    from daft.functions import st_boundary

    df = daft.from_pydict({"p": points, "g": [polygon] * len(points)})
    return df.select(
        st_distance(
            st_geomfromtext(daft.col("p")),
            st_boundary(st_geomfromtext(daft.col("g"))),
            use_spheroid=True,
        ).alias("d"),
        st_distance(st_geomfromtext(daft.col("p")), st_geomfromtext(daft.col("g"))).alias("inside"),
    ).to_pydict()


def _metres(a, b):
    df = daft.from_pydict({"a": [a], "b": [b]})
    return df.select(
        st_distance(st_geomfromtext(daft.col("a")), st_geomfromtext(daft.col("b")), use_spheroid=True).alias("d")
    ).to_pydict()["d"][0]


def test_boundary_gives_metre_distance_to_nearest_edge_from_inside():
    # Inside, 0.0025° of longitude west of the east edge; the hole is 0.0055° away.
    out = _edge_distance(["POINT(-73.9725 40.75)"])
    assert out["inside"] == [0.0]  # why st_boundary is needed
    want = _metres("POINT(-73.9725 40.75)", "POINT(-73.97 40.75)")
    assert 200 < want < 225
    assert out["d"][0] == pytest.approx(want, rel=1e-4)


def test_boundary_counts_holes_as_edges():
    # 0.0005° west of the hole's west edge; the outer ring is >= 0.0075° away.
    out = _edge_distance(["POINT(-73.9825 40.75)"])
    want = _metres("POINT(-73.9825 40.75)", "POINT(-73.982 40.75)")
    assert 35 < want < 50
    assert out["d"][0] == pytest.approx(want, rel=1e-4)


def test_boundary_point_on_edge_is_zero():
    out = _edge_distance(["POINT(-73.97 40.75)", "POINT(-73.98 40.748)", "POINT(-73.99 40.74)"])
    assert out["d"] == [0.0, 0.0, 0.0]


def test_boundary_rings_and_nulls():
    from daft.functions import st_astext, st_boundary

    wkts = [
        "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 1))",
        "POLYGON((0 0,1 0,1 1,0 0))",
        "MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5),(5.2 5.1,5.8 5.1,5.8 5.7,5.2 5.1)))",
        "POINT(1 1)",
        "LINESTRING(0 0,1 1)",
        "POLYGON EMPTY",
        None,
    ]
    df = daft.from_pydict({"g": wkts})
    got = df.select(st_astext(st_boundary(st_geomfromtext(daft.col("g")))).alias("b")).to_pydict()["b"]
    assert got == [
        "MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 1))",
        "MULTILINESTRING((0 0,1 0,1 1,0 0))",
        "MULTILINESTRING((0 0,1 0,1 1,0 0),(5 5,6 5,6 6,5 5),(5.2 5.1,5.8 5.1,5.8 5.7,5.2 5.1))",
        None,
        None,
        None,
        None,
    ]
    sql = daft.sql("SELECT st_astext(st_boundary(st_geomfromtext(g))) AS b FROM df").to_pydict()["b"]
    assert sql == got


def test_boundary_unparseable_wkb_is_null():
    from daft.functions import st_boundary

    df = daft.from_pydict({"g": [b"\x00\x01\x02", None]})
    assert df.select(st_boundary(daft.col("g")).alias("b")).to_pydict()["b"] == [None, None]


def test_st_bbox_sql_parity():
    """SQL st_bbox should return the same bounding-box struct as Python."""
    from daft.functions import st_bbox
    df = daft.from_pydict({"g": ["POLYGON((0 0, 4 0, 4 3, 0 3, 0 0))"]})
    py_result = df.select(
        st_bbox(st_geomfromtext(daft.col("g"))).alias("b")
    ).to_pydict()
    sql_result = daft.sql("SELECT st_bbox(st_geomfromtext(g)) AS b FROM df").to_pydict()
    assert py_result["b"][0] == {"min_x": 0.0, "min_y": 0.0, "max_x": 4.0, "max_y": 3.0}
    assert py_result["b"][0] == sql_result["b"][0]


def test_st_perimeter_polygon_and_sql_parity():
    """st_perimeter sums all ring lengths; SQL and Python must agree."""
    from daft.functions import st_perimeter
    # 4x3 rectangle → perimeter = 2*(4+3) = 14.0
    df = daft.from_pydict({"g": ["POLYGON((0 0, 4 0, 4 3, 0 3, 0 0))"]})
    py = df.select(st_perimeter(st_geomfromtext(daft.col("g"))).alias("p")).to_pydict()
    sql = daft.sql("SELECT st_perimeter(st_geomfromtext(g)) AS p FROM df").to_pydict()
    assert abs(py["p"][0] - 14.0) < 1e-9
    assert py["p"][0] == sql["p"][0]


def test_st_perimeter_non_areal_is_zero_and_geodesic_differs():
    """Non-areal geometries return 0.0; geodesic perimeter is in meters (much larger)."""
    from daft.functions import st_perimeter
    df = daft.from_pydict({"line": ["LINESTRING(0 0, 1 1)"], "poly": ["POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"]})
    out = df.select(
        st_perimeter(st_geomfromtext(daft.col("line"))).alias("line_p"),
        st_perimeter(st_geomfromtext(daft.col("poly"))).alias("planar"),
        st_perimeter(st_geomfromtext(daft.col("poly")), use_spheroid=True).alias("geodesic"),
    ).to_pydict()
    assert out["line_p"][0] == 0.0
    assert abs(out["planar"][0] - 4.0) < 1e-9
    # 1 degree ≈ 111 km, so a 1°x1° box perimeter is hundreds of thousands of meters
    assert out["geodesic"][0] > 100_000.0


def test_st_pointonsurface_lies_on_geometry_and_sql_parity():
    """st_pointonsurface returns a Point that intersects the input geometry."""
    from daft.functions import st_pointonsurface, st_geometrytype, st_intersects, st_astext
    g = "POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))"
    df = daft.from_pydict({"g": [g]})
    geom = st_geomfromtext(daft.col("g"))
    out = df.select(
        st_geometrytype(st_pointonsurface(geom)).alias("t"),
        st_intersects(geom, st_pointonsurface(geom)).alias("on_surface"),
        st_astext(st_pointonsurface(geom)).alias("wkt"),
    ).to_pydict()
    assert out["t"][0] == "Point"
    assert out["on_surface"][0] is True
    sql = daft.sql("SELECT st_astext(st_pointonsurface(st_geomfromtext(g))) AS wkt FROM df").to_pydict()
    assert out["wkt"][0] == sql["wkt"][0]


def test_st_makevalid_repairs_bowtie_and_sql_parity():
    """st_makevalid turns a self-intersecting bowtie into a valid geometry."""
    from daft.functions import st_makevalid, st_isvalid, st_area
    # Self-intersecting "bowtie" polygon — invalid per OGC rules
    bowtie = "POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))"
    df = daft.from_pydict({"g": [bowtie]})
    geom = st_geomfromtext(daft.col("g"))
    out = df.select(
        st_isvalid(geom).alias("before"),
        st_isvalid(st_makevalid(geom)).alias("after"),
        st_area(st_makevalid(geom)).alias("area"),
    ).to_pydict()
    assert out["before"][0] is False
    assert out["after"][0] is True
    assert out["area"][0] > 0.0
    # SQL parity: the repair is geometrically equivalent, but geo's RepairPolygon
    # does not emit a canonical ring vertex order, so compare area (rotation-
    # invariant) and validity rather than the exact WKT string.
    sql = daft.sql(
        "SELECT st_isvalid(st_makevalid(st_geomfromtext(g))) AS v, "
        "st_area(st_makevalid(st_geomfromtext(g))) AS a FROM df"
    ).to_pydict()
    assert sql["v"][0] is True
    assert abs(sql["a"][0] - out["area"][0]) < 1e-9


def test_st_makevalid_passes_through_non_polygon():
    """Non-polygonal geometries are returned unchanged by st_makevalid."""
    from daft.functions import st_makevalid, st_astext
    df = daft.from_pydict({"g": ["POINT(1 2)"]})
    geom = st_geomfromtext(daft.col("g"))
    out = df.select(st_astext(st_makevalid(geom)).alias("w")).to_pydict()
    assert "POINT" in out["w"][0].upper()
    assert "1" in out["w"][0] and "2" in out["w"][0]


def _rect_ring(w, h, x0=-77.03, y0=38.90):
    return f"(({x0} {y0},{x0 + w} {y0},{x0 + w} {y0 + h},{x0} {y0 + h},{x0} {y0}))"


# Small valid polygons in EPSG:4326 degrees. geo's MakeValid snaps vertices within an
# absolute 1e-4 units (~10 m), which used to collapse these to MULTIPOLYGON EMPTY.
_SMALL_VALID_POLYGONS = {
    "square_1e-4": _rect_ring(1e-4, 1e-4),
    "square_6e-5": _rect_ring(6e-5, 6e-5),
    "lot_17x6m": _rect_ring(203e-6, 57.5e-6),
    "lot_35x13m": _rect_ring(406e-6, 115e-6),
    "lot_at_origin": _rect_ring(203e-6, 57.5e-6, 0.0, 0.0),
    "square_1m": _rect_ring(1e-5, 1e-5),
    "lot_projected_metres": _rect_ring(17.0, 6.0, 500_000.0, 4_300_000.0),
}


@pytest.mark.parametrize("ring", list(_SMALL_VALID_POLYGONS.values()), ids=list(_SMALL_VALID_POLYGONS))
def test_st_makevalid_returns_small_valid_polygon_unchanged(ring):
    """A valid polygon comes back unchanged, as PostGIS ST_MakeValid does."""
    from daft.functions import st_makevalid, st_astext, st_normalize

    df = daft.from_pydict({"g": [f"POLYGON{ring}"], "expected": [f"POLYGON{ring}"]})
    out = df.select(
        list_count(st_dump(st_makevalid(st_geomfromtext(daft.col("g"))))).alias("parts"),
        st_astext(st_normalize(st_makevalid(st_geomfromtext(daft.col("g"))))).alias("got"),
        st_astext(st_normalize(st_geomfromtext(daft.col("expected")))).alias("want"),
    ).to_pydict()
    assert out["parts"] == [1]
    assert out["got"] == out["want"]


def test_st_makevalid_does_not_move_vertices_of_valid_polygon():
    """A ~3 m bump on a ~90 m parcel used to be snapped away (1.5% area loss)."""
    from daft.functions import st_makevalid

    wkt = "POLYGON((-77.0 38.9,-76.999 38.9,-76.999 38.901,-76.99905 38.90103,-77.0 38.901,-77.0 38.9))"
    df = daft.from_pydict({"g": [wkt]})
    geom = st_geomfromtext(daft.col("g"))
    out = df.select(st_area(geom).alias("before"), st_area(st_makevalid(geom)).alias("after")).to_pydict()
    assert out["after"][0] == out["before"][0]


def _staircase(steps, x0, y0, s):
    """A raster-traced blob: a staircase up a diagonal and back, with each
    step's corner repeated (as raster tracers emit), so ~6*steps vertices."""
    up = []
    x, y = x0, y0
    for _ in range(steps):
        up += [(x, y), (x + s, y)]
        x += s
        up += [(x, y + s)]
        y += s
    pts = up + [(px + 3 * s, py - 3 * s) for px, py in reversed(up)]
    pts.append(pts[0])
    return "POLYGON((" + ",".join(f"{a!r} {b!r}" for a, b in pts) + "))"


_VALID_FOR_MAKEVALID = {
    "holes": "POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1),(5 5,6 5,6 6,5 6,5 5))",
    "repeated_points": "POLYGON((0 0,4 0,4 0,4 4,0 4,0 4,0 0))",
    "island_in_lake": "MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))",
    # OGC-valid; the fast validity screen leaves touching rings to the repair.
    "hole_touching_shell": "POLYGON((0 0,4 0,4 4,0 4,0 0),(0 0,1 1,2 1,0 0))",
    "raster_staircase_15k": _staircase(5000, -85.92, 33.76, 1e-6),
}


@pytest.mark.parametrize("wkt", list(_VALID_FOR_MAKEVALID.values()), ids=list(_VALID_FOR_MAKEVALID))
def test_st_makevalid_returns_valid_input_byte_for_byte(wkt):
    """Valid input, repeated points included, comes back exactly as given
    (PostGIS: "already-valid inputs are returned without further alteration")."""
    from daft.functions import st_makevalid

    binary = daft.DataType.binary()
    df = daft.from_pydict({"g": [wkt]}).select(st_geomfromtext(daft.col("g")).alias("g"))
    out = df.select(
        daft.col("g").cast(binary).alias("before"),
        st_makevalid(daft.col("g")).alias("after").cast(binary).alias("after"),
        st_isvalid(daft.col("g")).alias("valid"),
    ).to_pydict()
    assert out["valid"] == [True]
    assert out["after"] == out["before"]


@pytest.mark.parametrize(
    "wkt,area",
    [
        # The inner hole lies in the outer one, so it becomes an island.
        ("POLYGON((0 0,9 0,9 9,0 9,0 0),(1 1,8 1,8 8,1 8,1 1),(3 3,4 3,4 4,3 3))", 32.5),
        ("MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((1 1,3 1,3 3,1 3,1 1)))", None),
        ("POLYGON((0 0,4 0,4 4,0 4,0 0),(5 5,6 5,6 6,5 5))", None),
    ],
    ids=["nested_holes", "overlapping_parts", "hole_outside_shell"],
)
def test_st_makevalid_still_repairs_invalid_input(wkt, area):
    from daft.functions import st_makevalid

    df = daft.from_pydict({"g": [wkt]}).select(st_geomfromtext(daft.col("g")).alias("g"))
    out = df.select(
        st_isvalid(daft.col("g")).alias("before"),
        st_isvalid(st_makevalid(daft.col("g"))).alias("after"),
        st_area(st_makevalid(daft.col("g"))).alias("area"),
    ).to_pydict()
    assert out["before"] == [False]
    assert out["after"] == [True]
    if area is not None:
        assert out["area"][0] == pytest.approx(area)


def test_st_makevalid_valid_multipolygon_passes_through():
    from daft.functions import st_makevalid, st_astext, st_normalize

    mp = f"MULTIPOLYGON({_rect_ring(6e-5, 6e-5)},{_rect_ring(6e-5, 6e-5, -77.0299, 38.90)})"
    df = daft.from_pydict({"g": [mp]})
    geom = st_geomfromtext(daft.col("g"))
    out = df.select(
        st_astext(st_normalize(st_makevalid(geom))).alias("got"),
        st_astext(st_normalize(geom)).alias("want"),
    ).to_pydict()
    assert out["got"] == out["want"]


@pytest.mark.parametrize(
    "wkt,side",
    [
        pytest.param(
            "POLYGON((-77.04 38.9,-77.03994 38.90006,-77.03994 38.9,-77.04 38.90006,-77.04 38.9))", 6e-5, id="bowtie_6m"
        ),
        pytest.param(
            "POLYGON((-77.000 38.900,-76.999 38.901,-76.999 38.900,-77.000 38.901,-77.000 38.900))",
            1e-3,
            id="bowtie_90m",
        ),
        pytest.param("POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))", 4.0, id="bowtie_projected"),
    ],
)
def test_st_makevalid_repairs_small_bowtie(wkt, side):
    """Bowties of any size are repaired into two triangles (the 6 m one used to become empty)."""
    from daft.functions import st_makevalid

    df = daft.from_pydict({"g": [wkt]})
    fixed = st_makevalid(st_geomfromtext(daft.col("g")))
    out = df.select(
        list_count(st_dump(fixed)).alias("parts"), st_isvalid(fixed).alias("valid"), st_area(fixed).alias("area")
    ).to_pydict()
    assert out["parts"] == [2]
    assert out["valid"] == [True]
    assert out["area"][0] == pytest.approx(side * side / 2, rel=1e-9)


def test_st_makevalid_bowtie_90m_matches_postgis():
    """PostGIS ST_MakeValid splits this bowtie into exactly these two triangles."""
    from daft.functions import st_makevalid, st_astext, st_normalize

    bowtie = "POLYGON((-77.000 38.900,-76.999 38.901,-76.999 38.900,-77.000 38.901,-77.000 38.900))"
    expected = (
        "MULTIPOLYGON(((-77.0 38.9,-77.0 38.901,-76.9995 38.9005,-77.0 38.9)),"
        "((-76.999 38.9,-76.9995 38.9005,-76.999 38.901,-76.999 38.9)))"
    )
    df = daft.from_pydict({"g": [bowtie], "e": [expected]})
    out = df.select(
        st_astext(st_normalize(st_makevalid(st_geomfromtext(daft.col("g"))))).alias("got"),
        st_astext(st_normalize(st_geomfromtext(daft.col("e")))).alias("want"),
    ).to_pydict()
    assert out["got"] == out["want"]


def test_st_makevalid_overlapping_small_multipolygon_is_repaired():
    """An invalid MultiPolygon of two overlapping ~5 m squares is repaired, not emptied.

    geo rebuilds faces from the noded linework with even-odd parity, so the overlap
    is dropped - the same result as PostGIS ST_MakeValid's default 'linework' method.
    """
    from daft.functions import st_makevalid

    mp = f"MULTIPOLYGON({_rect_ring(6e-5, 6e-5)},{_rect_ring(6e-5, 6e-5, -77.03 + 3e-5, 38.90)})"
    df = daft.from_pydict({"g": [mp]})
    geom = st_geomfromtext(daft.col("g"))
    fixed = st_makevalid(geom)
    out = df.select(
        st_isvalid(geom).alias("before"),
        st_isvalid(fixed).alias("after"),
        list_count(st_dump(fixed)).alias("parts"),
        st_area(fixed).alias("area"),
    ).to_pydict()
    assert out["before"] == [False]
    assert out["after"] == [True]
    assert out["parts"] == [2]
    assert out["area"][0] == pytest.approx(2 * 3e-5 * 6e-5, rel=1e-6)


def test_st_makevalid_drops_zero_area_ring():
    """A collinear (zero-area) ring has no areal repair, so it becomes an empty MultiPolygon."""
    from daft.functions import st_makevalid

    df = daft.from_pydict({"g": ["POLYGON((-76.998 38.900,-76.997 38.900,-76.996 38.900,-76.998 38.900))"]})
    out = df.select(list_count(st_dump(st_makevalid(st_geomfromtext(daft.col("g"))))).alias("parts")).to_pydict()
    assert out["parts"] == [0]


def test_st_normalize_ring_orientation_and_start_vertex_invariant():
    """st_normalize produces identical WKT for polygons differing only in ring winding/start vertex."""
    from daft.functions import st_normalize, st_astext
    cw = "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"
    ccw_diff_start = "POLYGON((10 10, 0 10, 0 0, 10 0, 10 10))"
    df = daft.from_pydict({"g": [cw, ccw_diff_start]})
    out = df.select(st_astext(st_normalize(st_geomfromtext(daft.col("g")))).alias("n")).to_pydict()
    assert out["n"][0] == out["n"][1]


def test_st_normalize_multipolygon_part_order_invariant():
    """st_normalize sorts multi-part members so ordering differences don't affect output."""
    from daft.functions import st_normalize, st_astext
    a = "MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)),((10 10,10 11,11 11,11 10,10 10)))"
    b = "MULTIPOLYGON(((10 10,10 11,11 11,11 10,10 10)),((0 0,0 1,1 1,1 0,0 0)))"
    df = daft.from_pydict({"g": [a, b]})
    out = df.select(st_astext(st_normalize(st_geomfromtext(daft.col("g")))).alias("n")).to_pydict()
    assert out["n"][0] == out["n"][1]


def test_st_normalize_detects_actual_change():
    """st_normalize still produces different output for genuinely different geometries."""
    from daft.functions import st_normalize, st_astext
    a = "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"
    b = "POLYGON((0 0, 0 5, 10 10, 10 0, 0 0))"
    df = daft.from_pydict({"g": [a, b]})
    out = df.select(st_astext(st_normalize(st_geomfromtext(daft.col("g")))).alias("n")).to_pydict()
    assert out["n"][0] != out["n"][1]


def test_st_normalize_enables_stable_hash_across_representations():
    """Hashing the normalized WKT is stable across orientation/start-vertex variants."""
    from daft.functions import st_normalize, st_astext, md5
    variants = [
        "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))",
        "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))",
        "POLYGON((10 10, 0 10, 0 0, 10 0, 10 10))",
    ]
    df = daft.from_pydict({"g": variants})
    out = df.select(md5(st_astext(st_normalize(st_geomfromtext(daft.col("g"))))).alias("h")).to_pydict()
    assert out["h"][0] == out["h"][1] == out["h"][2]


def test_st_normalize_sql_parity():
    """SQL st_normalize should match Python."""
    from daft.functions import st_normalize, st_astext
    df = daft.from_pydict({"g": ["POLYGON((10 10, 0 10, 0 0, 10 0, 10 10))"]})
    py_result = df.select(st_astext(st_normalize(st_geomfromtext(daft.col("g")))).alias("n")).to_pydict()
    sql_result = daft.sql("SELECT st_astext(st_normalize(st_geomfromtext(g))) AS n FROM df").to_pydict()
    assert py_result["n"][0] == sql_result["n"][0]


def _geom_hash(wkt_a, wkt_b, *, normalize):
    """md5 hash of (optionally normalized) geometry WKT for a pair of WKT strings."""
    from daft.functions import st_normalize, st_astext, md5
    df = daft.from_pydict({"g": [wkt_a, wkt_b]})
    geom = st_geomfromtext(daft.col("g"))
    if normalize:
        geom = st_normalize(geom)
    out = df.select(md5(st_astext(geom)).alias("h")).to_pydict()
    return out["h"][0], out["h"][1]


# Regression coverage for a real bug: a downstream pipeline (e.g. Regrid parcel
# ingestion) derives an entity_id/entity_fields_hash from a parcel's geometry
# column. Re-serializing the *same* polygon starting from a different vertex /
# ring order (no coordinate change) used to change the hash, so entity-id joins
# treated it as "old entity removed + new entity added" instead of a no-op.
def test_st_normalize_fixes_entity_hash_instability_on_pure_ring_rotation():
    """Without st_normalize, hashing a rotated-ring duplicate is unstable; with it, stable."""
    v1 = "MULTIPOLYGON(((0 0, 1 0, 1 1, 0 1, 0 0)))"
    v2 = "MULTIPOLYGON(((1 1, 0 1, 0 0, 1 0, 1 1)))"  # same square, different start vertex

    raw_a, raw_b = _geom_hash(v1, v2, normalize=False)
    assert raw_a != raw_b, "sanity check: raw WKT hashing is expected to be rotation-sensitive"

    norm_a, norm_b = _geom_hash(v1, v2, normalize=True)
    assert norm_a == norm_b, "st_normalize should make entity hashing invariant to ring rotation"


def test_st_normalize_does_not_paper_over_a_genuine_extra_vertex():
    """A real-world vintage pair with rotation *and* a genuine extra vertex still hashes
    differently after st_normalize - normalization is not a substitute for tolerance-based
    geometry matching, which is tracked as a separate, harder problem."""
    v_old = (
        "MULTIPOLYGON(((-100.00307149999999 35.204668999999996,-100.00022249999999 35.2046925,"
        "-100.000248 35.2191475,-100.0055555 35.2192175,-100.0056575 35.219181999999996,"
        "-100.005755 35.219063999999996,-100.00588549999999 35.212011,-100.005952 35.211921499999995,"
        "-100.005952 35.211845,-100.0059465 35.2046455,-100.00307149999999 35.204668999999996)),"
        "((-100.005746 35.219271,-100.00558149999999 35.2193275,-100.000247 35.2192575,"
        "-100.000197 35.222915,-100.001307 35.223853999999996,-100.0030285 35.225123499999995,"
        "-100.0036375 35.225532,-100.003909 35.2257035,-100.0042175 35.225871999999995,"
        "-100.00446649999999 35.225974,-100.0045765 35.226014,-100.004849 35.2261245,"
        "-100.0048365 35.226431999999996,-100.005665 35.2267475,-100.00567 35.226077499999995,"
        "-100.00567249999999 35.2257435,-100.005746 35.219271)))"
    )
    v_new = (
        "MULTIPOLYGON(((-100.005952 35.211845,-100.0059465 35.2046455,-100.00307149999999 35.204668999999996,"
        "-100.00022249999999 35.2046925,-100.000248 35.2191475,-100.0055555 35.2192175,"
        "-100.0056575 35.219181999999996,-100.005755 35.219063999999996,-100.00588549999999 35.212011,"
        "-100.005952 35.211921499999995,-100.005952 35.211845)),"
        "((-100.00567249999999 35.2257435,-100.00581799999999 35.2191835,-100.005746 35.219271,"
        "-100.00558149999999 35.2193275,-100.000247 35.2192575,-100.000197 35.222915,"
        "-100.001307 35.223853999999996,-100.0030285 35.225123499999995,-100.0036375 35.225532,"
        "-100.003909 35.2257035,-100.0042175 35.225871999999995,-100.00446649999999 35.225974,"
        "-100.0045765 35.226014,-100.004849 35.2261245,-100.0048365 35.226431999999996,"
        "-100.005665 35.2267475,-100.00567 35.226077499999995,-100.00567249999999 35.2257435)))"
    )
    norm_a, norm_b = _geom_hash(v_old, v_new, normalize=True)
    assert norm_a != norm_b


def test_convexhull_triangle():
    """Convex hull of a concave set of points should be the outer triangle."""
    from daft.functions import st_convexhull, st_astext, st_geometrytype
    # A set of 4 points where one is inside the triangle of the other 3
    g = "MULTIPOINT(0 0, 4 0, 2 3, 2 1)"
    df = daft.from_pydict({"g": [g]}).select(
        st_geometrytype(st_convexhull(st_geomfromtext(daft.col("g")))).alias("t"),
        st_astext(st_convexhull(st_geomfromtext(daft.col("g")))).alias("wkt"),
    ).to_pydict()
    assert df["t"][0] == "Polygon"
    # Hull should be a triangle: (0 0), (4 0), (2 3) — inner point (2,1) excluded
    assert "2 1" not in df["wkt"][0]


def test_convexhull_sql_parity():
    """SQL st_convexhull should match Python."""
    from daft.functions import st_convexhull, st_astext
    df = daft.from_pydict({"g": ["MULTIPOINT(0 0, 4 0, 2 3, 2 1)"]})
    py_result = df.select(
        st_astext(st_convexhull(st_geomfromtext(daft.col("g")))).alias("h")
    ).to_pydict()
    sql_result = daft.sql("SELECT st_astext(st_convexhull(st_geomfromtext(g))) AS h FROM df").to_pydict()
    assert py_result["h"][0] == sql_result["h"][0]


def test_simplify_reduces_vertices():
    """st_simplify with large tolerance should reduce a near-collinear linestring."""
    from daft.functions import st_simplify, st_astext
    # A linestring with a near-collinear middle point: (0,0)→(1,0.01)→(2,0) - small deviation
    g = "LINESTRING(0 0, 1 0.01, 2 0)"
    df = daft.from_pydict({"g": [g]}).select(
        st_astext(st_simplify(st_geomfromtext(daft.col("g")), 0.1)).alias("s")
    ).to_pydict()
    # With tolerance=0.1, the middle point (deviation 0.01) should be removed
    simplified = df["s"][0]
    assert simplified is not None
    # Result should be just the endpoints: LINESTRING(0 0, 2 0)
    assert "1 0.01" not in simplified


def test_simplify_sql_parity():
    """SQL st_simplify should match Python result."""
    from daft.functions import st_simplify, st_astext
    df = daft.from_pydict({"g": ["LINESTRING(0 0, 1 0.01, 2 0)"]})
    py_result = df.select(
        st_astext(st_simplify(st_geomfromtext(daft.col("g")), 0.1)).alias("s")
    ).to_pydict()
    sql_result = daft.sql(
        "SELECT st_astext(st_simplify(st_geomfromtext(g), 0.1)) AS s FROM df"
    ).to_pydict()
    assert py_result["s"][0] == sql_result["s"][0]


def test_st_isvalid_sql_parity():
    """SQL st_isvalid should match Python result for both valid and invalid geometries."""
    df = daft.from_pydict({
        "w": [
            "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))",   # valid square
            "POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))",   # bowtie → invalid
        ]
    })
    # Python
    py_result = df.select(
        st_isvalid(st_geomfromtext(daft.col("w"))).alias("v")
    ).to_pydict()
    # SQL
    sql_result = daft.sql(
        "SELECT st_isvalid(st_geomfromtext(w)) AS v FROM df"
    ).to_pydict()
    assert py_result["v"] == [True, False]
    assert sql_result["v"] == [True, False]


def test_geojson_roundtrip():
    """Test GeoJSON round-trip: parse GeoJSON to geometry and back to GeoJSON."""
    from daft.functions import st_geomfromgeojson, st_geojsonfromgeom
    # A simple GeoJSON point
    geojson_point = '{"type":"Point","coordinates":[1,2]}'
    df = daft.from_pydict({"g": [geojson_point]}).select(
        st_geojsonfromgeom(st_geomfromgeojson(daft.col("g"))).alias("out")
    ).to_pydict()
    # Result should be valid GeoJSON with Point type
    result = df["out"][0]
    assert result is not None
    assert "Point" in result
    assert "1" in result and "2" in result


def test_geojson_to_wkt():
    """Test that st_geomfromgeojson parses GeoJSON and st_astext returns WKT."""
    from daft.functions import st_geomfromgeojson, st_astext
    geojson_point = '{"type":"Point","coordinates":[1,2]}'
    df = daft.from_pydict({"g": [geojson_point]}).select(
        st_astext(st_geomfromgeojson(daft.col("g"))).alias("out")
    ).to_pydict()
    result = df["out"][0]
    assert result is not None
    assert result.upper().startswith("POINT")


# ── Python⇄SQL parity sweep ──────────────────────────────────────────────────


def test_python_sql_parity():
    """Comprehensive Python⇄SQL parity sweep across all spatial function families.

    For each family (predicate, overlay op, geodesic measure, processing op,
    constructor) we compute the same result via both the Python DataFrame API
    and via daft.sql(), then assert they are equal.
    """
    from daft.functions import (
        st_contains,
        st_union,
        st_distance,
        st_simplify,
        st_point,
        st_x,
        st_y,
        st_astext,
        st_area,
    )

    poly_wkt = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    point_wkt = "POINT(1 1)"
    poly_b_wkt = "POLYGON((1 1,3 1,3 3,1 3,1 1))"
    # Line for simplify: near-collinear middle point should be dropped at tolerance=0.1
    line_wkt = "LINESTRING(0 0, 1 0.01, 2 0)"

    # ── 1. Predicate: st_contains ─────────────────────────────────────────────
    base_pred = daft.from_pydict({"a": [poly_wkt], "b": [point_wkt]})  # noqa: F841
    py_pred = daft.from_pydict({"a": [poly_wkt], "b": [point_wkt]}).select(
        st_contains(
            st_geomfromtext(daft.col("a")),
            st_geomfromtext(daft.col("b")),
        ).alias("c")
    ).to_pydict()
    sql_pred = daft.sql(
        "SELECT st_contains(st_geomfromtext(a), st_geomfromtext(b)) AS c FROM base_pred"
    ).to_pydict()
    assert py_pred["c"] == [True], f"predicate py: {py_pred['c']}"
    assert sql_pred["c"] == [True], f"predicate sql: {sql_pred['c']}"
    assert py_pred["c"] == sql_pred["c"], "predicate parity failed"

    # ── 2. Overlay op: st_union area ─────────────────────────────────────────
    base_overlay = daft.from_pydict({"a": [poly_wkt], "b": [poly_b_wkt]})  # noqa: F841
    py_overlay = daft.from_pydict({"a": [poly_wkt], "b": [poly_b_wkt]}).select(
        st_area(st_union(
            st_geomfromtext(daft.col("a")),
            st_geomfromtext(daft.col("b")),
        )).alias("u")
    ).to_pydict()
    sql_overlay = daft.sql(
        "SELECT st_area(st_union(st_geomfromtext(a), st_geomfromtext(b))) AS u FROM base_overlay"
    ).to_pydict()
    assert abs(py_overlay["u"][0] - 7.0) < 1e-6, f"overlay py area: {py_overlay['u'][0]}"
    assert abs(sql_overlay["u"][0] - 7.0) < 1e-6, f"overlay sql area: {sql_overlay['u'][0]}"
    assert abs(py_overlay["u"][0] - sql_overlay["u"][0]) < 1e-6, (
        f"overlay parity: py={py_overlay['u'][0]} sql={sql_overlay['u'][0]}"
    )

    # ── 3. Geodesic measure with use_spheroid=True: st_distance ──────────────
    # POINT(0 0) lon=0,lat=0 and POINT(0 1) lon=0,lat=1 → ~110574 m WGS84
    base_geo = daft.from_pydict({"a": ["POINT(0 0)"], "b": ["POINT(0 1)"]})  # noqa: F841
    py_geo = daft.from_pydict({"a": ["POINT(0 0)"], "b": ["POINT(0 1)"]}).select(
        st_distance(
            st_geomfromtext(daft.col("a")),
            st_geomfromtext(daft.col("b")),
            use_spheroid=True,
        ).alias("d")
    ).to_pydict()
    sql_geo = daft.sql(
        "SELECT st_distance(st_geomfromtext(a), st_geomfromtext(b), true) AS d FROM base_geo"
    ).to_pydict()
    assert abs(py_geo["d"][0] - 110574.0) < 300.0, f"geodesic py: {py_geo['d'][0]}"
    assert abs(py_geo["d"][0] - sql_geo["d"][0]) < 1.0, (
        f"geodesic parity: py={py_geo['d'][0]} sql={sql_geo['d'][0]}"
    )

    # ── 4. Processing op: st_simplify ────────────────────────────────────────
    base_proc = daft.from_pydict({"g": [line_wkt]})  # noqa: F841
    py_proc = daft.from_pydict({"g": [line_wkt]}).select(
        st_astext(st_simplify(st_geomfromtext(daft.col("g")), 0.1)).alias("s")
    ).to_pydict()
    sql_proc = daft.sql(
        "SELECT st_astext(st_simplify(st_geomfromtext(g), 0.1)) AS s FROM base_proc"
    ).to_pydict()
    assert py_proc["s"][0] is not None, "simplify py returned null"
    assert "1 0.01" not in py_proc["s"][0], f"simplify py did not reduce: {py_proc['s'][0]}"
    assert sql_proc["s"][0] is not None, "simplify sql returned null"
    assert "1 0.01" not in sql_proc["s"][0], f"simplify sql did not reduce: {sql_proc['s'][0]}"
    assert py_proc["s"][0] == sql_proc["s"][0], (
        f"processing parity: py={py_proc['s'][0]} sql={sql_proc['s'][0]}"
    )

    # ── 5. Constructor: st_point → st_x / st_y ───────────────────────────────
    base_ctor = daft.from_pydict({"x": [3.0], "y": [4.0]})  # noqa: F841
    py_ctor = daft.from_pydict({"x": [3.0], "y": [4.0]}).select(
        st_x(st_point(daft.col("x"), daft.col("y"))).alias("px"),
        st_y(st_point(daft.col("x"), daft.col("y"))).alias("py_coord"),
    ).to_pydict()
    sql_ctor = daft.sql(
        "SELECT st_x(st_point(x, y)) AS px, st_y(st_point(x, y)) AS py_coord FROM base_ctor"
    ).to_pydict()
    assert py_ctor["px"] == [3.0], f"constructor py x: {py_ctor['px']}"
    assert py_ctor["py_coord"] == [4.0], f"constructor py y: {py_ctor['py_coord']}"
    assert py_ctor["px"] == sql_ctor["px"], (
        f"constructor parity x: py={py_ctor['px']} sql={sql_ctor['px']}"
    )
    assert py_ctor["py_coord"] == sql_ctor["py_coord"], (
        f"constructor parity y: py={py_ctor['py_coord']} sql={sql_ctor['py_coord']}"
    )


def test_st_covers_and_covered_by():
    import daft
    from daft.functions import st_covers, st_covered_by, st_contains, st_geomfromtext

    poly = "POLYGON((0 0,2 0,2 2,0 2,0 0))"
    boundary_pt = "POINT(0 1)"  # on the edge: covered but not contained
    df = daft.from_pydict({"poly": [poly], "pt": [boundary_pt]}).select(
        st_covers(st_geomfromtext(daft.col("poly")), st_geomfromtext(daft.col("pt"))).alias("cov"),
        st_covered_by(st_geomfromtext(daft.col("pt")), st_geomfromtext(daft.col("poly"))).alias("cby"),
        st_contains(st_geomfromtext(daft.col("poly")), st_geomfromtext(daft.col("pt"))).alias("con"),
    ).to_pydict()
    assert df["cov"][0] is True
    assert df["cby"][0] is True
    assert df["con"][0] is False  # boundary point is covered but NOT contained


def test_st_dwithin_filter():
    import daft
    from daft.functions import st_dwithin, st_point

    df = daft.from_pydict({"id": [1, 2, 3], "x": [0.0, 3.0, 10.0], "y": [0.0, 4.0, 10.0]}).select(
        daft.col("id"),
        st_point(daft.col("x"), daft.col("y")).alias("g"),
    )
    origin = daft.from_pydict({"ox": [0.0], "oy": [0.0]}).select(
        st_point(daft.col("ox"), daft.col("oy")).alias("o")
    )
    # distance from origin: id1=0, id2=5, id3=~14.14
    out = (
        df.join(origin, how="cross")
        .where(st_dwithin(daft.col("g"), daft.col("o"), 5.0))
        .select("id")
        .sort("id")
        .to_pydict()
    )
    assert out["id"] == [1, 2]  # id3 is beyond distance 5


def test_with_spatial_bbox():
    import daft
    from daft.functions import st_point

    df = daft.from_pydict({"x": [1.0, 5.0], "y": [2.0, 6.0]}).select(
        st_point(daft.col("x"), daft.col("y")).alias("g")
    )
    out = df.with_spatial_bbox("g").select("rtree_min_x", "rtree_min_y", "rtree_max_x", "rtree_max_y").to_pydict()
    assert out["rtree_min_x"] == [1.0, 5.0]
    assert out["rtree_min_y"] == [2.0, 6.0]
    assert out["rtree_max_x"] == [1.0, 5.0]
    assert out["rtree_max_y"] == [2.0, 6.0]


def test_geom_constructors_return_geometry():
    """st_geomfromtext / st_geomfromgeojson return Geometry (not raw Binary), so WKT/GeoJSON text
    flows directly into Geometry-typed columns (GeoParquet emit, spatial joins, etc.) without a cast."""
    import daft
    from daft.functions import st_geomfromtext, st_geomfromgeojson, st_astext

    df = daft.from_pydict(
        {
            "wkt": ["POINT(1 2)", None],
            "gj": ['{"type":"Point","coordinates":[3,4]}', None],
        }
    ).select(
        st_geomfromtext(daft.col("wkt")).alias("g1"),
        st_geomfromgeojson(daft.col("gj")).alias("g2"),
    )
    assert df.schema()["g1"].dtype == daft.DataType.geometry()
    assert df.schema()["g2"].dtype == daft.DataType.geometry()

    # Round-trips through st_astext, and nulls are preserved.
    out = df.select(st_astext(daft.col("g1")).alias("w1"), st_astext(daft.col("g2")).alias("w2")).to_pydict()
    assert out["w1"][0].upper().startswith("POINT") and out["w1"][1] is None
    assert out["w2"][0].upper().startswith("POINT") and out["w2"][1] is None


def test_cast_to_geometry_rejects_int_source():
    df = daft.from_pydict({"x": [1, 2, 3]})
    with pytest.raises(Exception, match="Geometry"):
        df.select(daft.col("x").cast(daft.DataType.geometry())).collect()


def test_cast_to_geometry_rejects_utf8_source():
    df = daft.from_pydict({"x": ["POINT(1 2)", "not wkb"]})
    with pytest.raises(Exception, match="Geometry"):
        df.select(daft.col("x").cast(daft.DataType.geometry())).collect()


def test_cast_to_geometry_from_binary_still_works():
    from daft.functions import st_point

    df = daft.from_pydict({"x": [1.0], "y": [2.0]}).select(
        st_point(daft.col("x"), daft.col("y")).alias("g")
    )
    wkb = df.select(daft.col("g").cast(daft.DataType.binary()).alias("wkb"))
    back = wkb.select(daft.col("wkb").cast(daft.DataType.geometry()).alias("g2"))
    assert back.to_pydict()["g2"] == df.to_pydict()["g"]


# ── when()/otherwise with a constant predicate ───────────────────────────────


def test_when_literal_false_over_st_area_does_not_mismatch_names():
    """Regression: `when(lit(False), st_area(g)).otherwise(None)` must evaluate cleanly.

    `IfElse::to_field` used the deprecated `Expr::name()` (a builtin ScalarFn's *first
    argument* name, "geom") while both runtime eval paths rename via the schema-aware
    `get_name()` ("st_area"). The disagreement tripped the "Mismatch of expected
    expression name" consistency check for any constant-`False` predicate whose
    `if_true` branch is a renaming builtin such as `st_area`.
    """
    from daft.functions import when

    df = daft.from_pydict({"geom": ["POINT(1 2)", "POINT(3 4)"]}).select(
        st_geomfromtext(daft.col("geom")).alias("geom")
    )

    expr = when(daft.lit(False), st_area(daft.col("geom"))).otherwise(daft.lit(None))
    result = df.select(expr.alias("area")).to_pydict()

    assert result == {"area": [None, None]}


def test_when_literal_true_over_st_area_keeps_if_true_branch():
    """The constant-`True` arm must still evaluate `st_area` and keep its name."""
    from daft.functions import when

    df = daft.from_pydict({"geom": ["POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))"]}).select(
        st_geomfromtext(daft.col("geom")).alias("geom")
    )

    expr = when(daft.lit(True), st_area(daft.col("geom"))).otherwise(daft.lit(None))
    result = df.select(expr.alias("area")).to_pydict()

    assert result["area"] == [4.0]
