from __future__ import annotations

import xxhash

import daft
from daft import col
from daft.functions import hash as hash_fn


def test_table_expr_hash():
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar"],
            "int": [1, None],
        }
    )
    expected = {
        "utf8": [12352915711150947722, 15304296276065178466],
        "int": [3439722301264460078, 3244421341483603138],
    }
    result = df.select(col("utf8").hash(), col("int").hash())
    assert result.to_pydict() == expected


def test_table_expr_hash_with_seed():
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar"],
            "int": [1, None],
        }
    )
    expected = {
        "utf8": [15221504070560512414, 2671805001252040144],
        "int": [16405722695416140795, xxhash.xxh3_64_intdigest(b"", 42)],
    }
    result = df.select(col("utf8").hash(seed=42), col("int").hash(seed=42))
    assert result.to_pydict() == expected


def test_table_expr_hash_with_seed_array():
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar"],
            "seed": [1, 1000],
        }
    )
    expected = {"utf8": [6076897603942036120, 15438169081903732554]}
    result = df.select(col("utf8").hash(seed=col("seed")))
    assert result.to_pydict() == expected


def test_table_expr_struct_hash():
    df = daft.from_pydict({"s": [{"a": 1, "b": 2}, {"a": 3, "b": 4}, {"a": 1, "b": 2}, {"a": 1, "b": 4}]})
    res = df.select(col("s").hash()).to_pydict()["s"]
    assert res[0] == res[2]
    assert res[0] != res[1] and res[1] != res[3] and res[0] != res[3]


def _row_hash_via_kernel(df: daft.DataFrame, columns: list[str], seed_expr: col | None = None) -> list[int | None]:
    expr = col(columns[0]).hash(seed=seed_expr) if seed_expr is not None else col(columns[0]).hash()
    for name in columns[1:]:
        expr = col(name).hash(seed=expr)
    return df.select(expr.alias("row_hash")).to_pydict()["row_hash"]


def test_expression_hash_multiple_columns_matches_list_row_hash():
    df = daft.from_pydict(
        {
            "ints": [1, 2, None],
            "strings": ["x", "y", None],
            "bools": [True, False, True],
        }
    )

    expected = _row_hash_via_kernel(df, df.column_names)
    result = df.select(hash_fn(col("ints"), col("strings"), col("bools")).alias("row_hash")).to_pydict()["row_hash"]
    assert result == expected


def test_expression_hash_multiple_columns_with_seed_expression():
    df = daft.from_pydict(
        {
            "a": [1, 2, 3, 4],
            "b": ["foo", "bar", "foo", "baz"],
            "c": [True, False, True, False],
            "seed": [0, 1, 2, 3],
        }
    )

    expected = _row_hash_via_kernel(df, ["a", "c"], seed_expr=col("seed"))
    result = df.select(hash_fn(col("a"), col("c"), seed=col("seed")).alias("row_hash")).to_pydict()["row_hash"]
    assert result == expected


def test_table_expr_hash_with_different_algorithms():
    """Test hash function with different algorithms in DataFrame context."""
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar", "baz"],
            "int": [1, 2, 3],
        }
    )

    # Test default (xxhash)
    result_default = df.select(col("utf8").hash(), col("int").hash())
    assert len(result_default.to_pydict()["utf8"]) == 3
    assert len(result_default.to_pydict()["int"]) == 3

    # Test explicit xxhash
    result_xxhash = df.select(col("utf8").hash(hash_function="xxhash"), col("int").hash(hash_function="xxhash"))
    assert len(result_xxhash.to_pydict()["utf8"]) == 3
    assert len(result_xxhash.to_pydict()["int"]) == 3

    # Test murmurhash3
    result_murmur = df.select(
        col("utf8").hash(hash_function="murmurhash3"), col("int").hash(hash_function="murmurhash3")
    )
    assert len(result_murmur.to_pydict()["utf8"]) == 3
    assert len(result_murmur.to_pydict()["int"]) == 3

    # Test sha1
    result_sha1 = df.select(col("utf8").hash(hash_function="sha1"), col("int").hash(hash_function="sha1"))
    assert len(result_sha1.to_pydict()["utf8"]) == 3
    assert len(result_sha1.to_pydict()["int"]) == 3

    # Verify different algorithms produce different results
    assert result_default.to_pydict() == result_xxhash.to_pydict()  # Same algorithm
    assert result_default.to_pydict() != result_murmur.to_pydict()  # Different algorithms
    assert result_default.to_pydict() != result_sha1.to_pydict()  # Different algorithms


def test_table_expr_hash_with_seed_and_algorithms():
    """Test hash function with seed and different algorithms in DataFrame context."""
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar", "baz"],
            "int": [1, 2, 3],
        }
    )

    # Test with seed and different algorithms
    result_xxhash_seeded = df.select(col("utf8").hash(seed=42, hash_function="xxhash"))
    result_murmur_seeded = df.select(col("utf8").hash(seed=42, hash_function="murmurhash3"))
    result_sha1_seeded = df.select(col("utf8").hash(seed=42, hash_function="sha1"))

    assert len(result_xxhash_seeded.to_pydict()["utf8"]) == 3
    assert len(result_murmur_seeded.to_pydict()["utf8"]) == 3
    assert len(result_sha1_seeded.to_pydict()["utf8"]) == 3

    # Verify seeded hashes are different from unseeded
    result_xxhash_unseeded = df.select(col("utf8").hash(hash_function="xxhash"))
    assert result_xxhash_seeded.to_pydict() != result_xxhash_unseeded.to_pydict()


def test_table_expr_hash_backward_compatibility():
    """Test that existing hash() calls work without specifying algorithm in DataFrame context."""
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar"],
            "int": [1, 2],
        }
    )

    # Test old-style call (no hash_function parameter)
    result_old = df.select(col("utf8").hash(), col("int").hash())

    # Test new-style call with default algorithm
    result_new = df.select(col("utf8").hash(hash_function="xxhash"), col("int").hash(hash_function="xxhash"))

    # Both should produce the same result
    assert result_old.to_pydict() == result_new.to_pydict()


def test_table_expr_hash_mixed_algorithms():
    """Test using different hash algorithms for different columns."""
    df = daft.from_pydict(
        {
            "utf8": ["foo", "bar", "baz"],
            "int": [1, 2, 3],
        }
    )

    # Use different algorithms for different columns
    result = df.select(col("utf8").hash(hash_function="xxhash"), col("int").hash(hash_function="murmurhash3"))

    assert len(result.to_pydict()["utf8"]) == 3
    assert len(result.to_pydict()["int"]) == 3

    # Both columns should have valid hash values
    assert all(h is not None for h in result.to_pydict()["utf8"])
    assert all(h is not None for h in result.to_pydict()["int"])


def test_table_expr_decimal_hash_basic():
    import decimal

    df = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.45"), None, decimal.Decimal("0.00")],
        }
    )
    df = df.with_column("dec", col("dec"))

    res = df.select(col("dec").hash()).to_pydict()["dec"]

    assert len(res) == 3
    assert res[0] is not None
    assert res[2] is not None
    # None should have a deterministic hash distinct from non-nulls
    assert res[1] is not None
    assert res[0] != res[1]


def test_table_expr_decimal_hash_with_seed():
    import decimal

    df = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.45"), decimal.Decimal("67.89")],
        }
    ).with_column("dec", col("dec"))

    unseeded = df.select(col("dec").hash()).to_pydict()["dec"]
    seeded = df.select(col("dec").hash(seed=42)).to_pydict()["dec"]

    assert len(unseeded) == 2 and len(seeded) == 2
    assert unseeded[0] != seeded[0]


def test_table_expr_decimal_hash_with_seed_array():
    import decimal

    df = daft.from_pydict(
        {
            "dec": [decimal.Decimal("1.00"), decimal.Decimal("2.00"), decimal.Decimal("3.00")],
            "seed": [1, 2, 3],
        }
    ).with_column("dec", col("dec"))

    res = df.select(col("dec").hash(seed=col("seed"))).to_pydict()["dec"]
    assert len(res) == 3
    # Different seeds should yield different hashes for same value when duplicated
    df_dup = daft.from_pydict(
        {
            "dec": [decimal.Decimal("1.00"), decimal.Decimal("1.00")],
            "seed": [1, 2],
        }
    ).with_column("dec", col("dec"))
    res_dup = df_dup.select(col("dec").hash(seed=col("seed"))).to_pydict()["dec"]
    assert res_dup[0] != res_dup[1]


def test_table_expr_decimal_hash_different_algorithms():
    import decimal

    df = daft.from_pydict(
        {
            "dec": [decimal.Decimal("10.10"), decimal.Decimal("20.20"), decimal.Decimal("30.30")],
        }
    ).with_column("dec", col("dec"))

    xx = df.select(col("dec").hash(hash_function="xxhash")).to_pydict()["dec"]
    mm = df.select(col("dec").hash(hash_function="murmurhash3")).to_pydict()["dec"]
    sh = df.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"]

    assert len(xx) == len(mm) == len(sh) == 3
    # Algorithms should generally differ
    assert xx != mm
    assert xx != sh


def test_table_expr_decimal_hash_normalization_across_scales():
    """Decimals with different scales should hash to different values."""
    import decimal

    # 123.45 with scale=2
    df2 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.45")],
        }
    ).with_column("dec", col("dec"))
    h2 = df2.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # 123.450 with scale=3
    df3 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.450")],
        }
    ).with_column("dec", col("dec"))
    h3 = df3.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # 0123.45 with scale=2 (same as first one - leading zeros don't affect the value)
    df4 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("0123.45")],
        }
    ).with_column("dec", col("dec"))
    h4 = df4.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # 0123.450 with scale=3 (same as second one - leading zeros don't affect the value)
    df5 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("0123.450")],
        }
    ).with_column("dec", col("dec"))
    h5 = df5.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # Same logical value but different scales should hash differently
    assert h2 != h3
    # Leading zeros don't affect the hash (same scale, same fractional representation)
    assert h2 == h4  # Both are 123.45 with scale=2
    assert h3 == h5  # Both are 123.450 with scale=3


def test_table_expr_decimal_hash_max_precision():
    """Test that decimal hash respects max precision."""
    import decimal

    # how many precision are in
    df1 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("0.12345678901234567890123456789012345678")],
        }
    ).with_column("dec", col("dec"))

    df2 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("1234567890123456789012345678.9012345678")],
        }
    ).with_column("dec", col("dec"))

    df3 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("1234567890123456789012345.0019012345678")],
        }
    ).with_column("dec", col("dec"))

    # Hash with default precision
    res_default1 = df1.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]
    res_default2 = df2.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]
    res_default3 = df3.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]
    assert res_default1 is not None
    assert res_default2 is not None
    assert res_default3 is not None


def test_table_expr_time_hash_basic():
    """Test basic time hashing functionality."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(10, 30, 45, 123456),  # 10:30:45.123456
                datetime.time(14, 15, 30, 789012),  # 14:15:30.789012
                None,
                datetime.time(0, 0, 0, 0),  # 00:00:00.000000
            ],
        }
    )

    res = df.select(col("time").hash(hash_function="sha1")).to_pydict()["time"]

    assert len(res) == 4
    assert res[0] is not None
    assert res[1] is not None
    assert res[2] is not None  # None should have a deterministic hash
    assert res[3] is not None

    # Different times should have different hashes
    assert res[0] != res[1]
    assert res[0] != res[3]
    assert res[1] != res[3]


def test_table_expr_time_hash_with_seed():
    """Test time hashing with seed."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(12, 0, 0, 0),
                datetime.time(18, 30, 15, 500000),
            ],
        }
    )

    unseeded = df.select(col("time").hash(hash_function="sha1")).to_pydict()["time"]
    seeded = df.select(col("time").hash(seed=42)).to_pydict()["time"]

    assert len(unseeded) == 2 and len(seeded) == 2
    # Seeded hashes should be different from unseeded
    assert unseeded[0] != seeded[0]
    assert unseeded[1] != seeded[1]


def test_table_expr_time_hash_with_seed_array():
    """Test time hashing with seed array."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(9, 0, 0, 0),
                datetime.time(9, 0, 0, 0),  # Same time
                datetime.time(15, 45, 30, 250000),
            ],
            "seed": [1, 2, 3],
        }
    )

    res = df.select(col("time").hash(seed=col("seed"))).to_pydict()["time"]
    assert len(res) == 3

    # Same time with different seeds should yield different hashes
    assert res[0] != res[1]


def test_table_expr_time_hash_different_algorithms():
    """Test time hashing with different algorithms."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(8, 15, 45, 123000),
                datetime.time(20, 30, 0, 456000),
                datetime.time(12, 0, 0, 0),
            ],
        }
    )

    xx = df.select(col("time").hash(hash_function="xxhash")).to_pydict()["time"]
    mm = df.select(col("time").hash(hash_function="murmurhash3")).to_pydict()["time"]
    sh = df.select(col("time").hash(hash_function="sha1")).to_pydict()["time"]

    assert len(xx) == len(mm) == len(sh) == 3

    # Different algorithms should generally produce different results
    assert xx != mm
    assert xx != sh


def test_table_expr_decimal_hash_scale_sensitive():
    """Test that decimals with different scales produce different hashes."""
    import decimal

    # Test case: 123, 123.0, and 123.00 should all hash to different values
    # Raw value 123 with scale 0 -> "123"
    df_123_scale0 = daft.from_pydict(
        {
            "dec": [decimal.Decimal(123)],
        }
    ).with_column("dec", col("dec"))

    # Raw value 1230 with scale 1 -> "123.0"
    df_1230_scale1 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.0")],
        }
    ).with_column("dec", col("dec"))

    # Raw value 12300 with scale 2 -> "123.00"
    df_12300_scale2 = daft.from_pydict(
        {
            "dec": [decimal.Decimal("123.00")],
        }
    ).with_column("dec", col("dec"))

    # Get hashes for all three representations
    hash_123_scale0 = df_123_scale0.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]
    hash_1230_scale1 = df_1230_scale1.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]
    hash_12300_scale2 = df_12300_scale2.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # All should hash to different values since they have different scale representations
    assert hash_123_scale0 != hash_1230_scale1
    assert hash_123_scale0 != hash_12300_scale2
    assert hash_1230_scale1 != hash_12300_scale2

    # Test that different logical values also hash differently
    df_different = daft.from_pydict(
        {
            "dec": [decimal.Decimal(124)],
        }
    ).with_column("dec", col("dec"))
    hash_different = df_different.select(col("dec").hash(hash_function="sha1")).to_pydict()["dec"][0]

    # This should be different from all the 123 variants
    assert hash_123_scale0 != hash_different
    assert hash_1230_scale1 != hash_different
    assert hash_12300_scale2 != hash_different


def test_table_expr_time_hash_microsecond_precision():
    """Test that time hashing preserves microsecond precision."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(10, 30, 45, 123456),  # .123456 seconds
                datetime.time(10, 30, 45, 123457),  # .123457 seconds (1 microsecond diff)
                datetime.time(10, 30, 45, 123000),  # .123000 seconds
            ],
        }
    )

    res = df.select(col("time").hash(hash_function="sha1")).to_pydict()["time"]

    assert len(res) == 3
    # Times differing by 1 microsecond should have different hashes
    assert res[0] != res[1]
    assert res[0] != res[2]
    assert res[1] != res[2]


def test_table_expr_time_hash_edge_cases():
    """Test time hashing edge cases."""
    import datetime

    df = daft.from_pydict(
        {
            "time": [
                datetime.time(0, 0, 0, 0),  # Midnight
                datetime.time(23, 59, 59, 999999),  # Just before midnight
                datetime.time(12, 0, 0, 0),  # Noon
                datetime.time(12, 0, 0, 1),  # Noon + 1 microsecond
            ],
        }
    )

    res = df.select(col("time").hash(hash_function="sha1")).to_pydict()["time"]

    assert len(res) == 4
    # All times should have different hashes
    assert len(set(res)) == 4


def test_table_expr_timestamp_hash_basic():
    """Test basic timestamp hashing functionality."""
    import datetime

    df = daft.from_pydict(
        {
            "timestamp": [
                datetime.datetime(2023, 1, 1, 12, 0, 0),
                datetime.datetime(2023, 6, 15, 18, 30, 45),
                None,
                datetime.datetime(2024, 12, 31, 23, 59, 59),
            ],
        }
    )

    res = df.select(col("timestamp").hash(hash_function="sha1")).to_pydict()["timestamp"]

    assert len(res) == 4
    assert res[0] is not None
    assert res[1] is not None
    assert res[2] is not None  # None should have a deterministic hash
    assert res[3] is not None

    # Different timestamps should have different hashes
    assert res[0] != res[1]
    assert res[0] != res[3]
    assert res[1] != res[3]


def test_table_expr_timestamp_hash_with_seed():
    """Test timestamp hashing with seed."""
    import datetime

    df = daft.from_pydict(
        {
            "timestamp": [
                datetime.datetime(2023, 1, 1, 12, 0, 0),
                datetime.datetime(2023, 6, 15, 18, 30, 45),
            ],
        }
    )

    unseeded = df.select(col("timestamp").hash(hash_function="sha1")).to_pydict()["timestamp"]
    seeded = df.select(col("timestamp").hash(seed=42)).to_pydict()["timestamp"]

    assert len(unseeded) == 2 and len(seeded) == 2
    # Seeded hashes should be different from unseeded
    assert unseeded[0] != seeded[0]
    assert unseeded[1] != seeded[1]


def test_table_expr_timestamp_hash_different_algorithms():
    """Test timestamp hashing with different algorithms."""
    import datetime

    df = daft.from_pydict(
        {
            "timestamp": [
                datetime.datetime(2023, 1, 1, 12, 0, 0),
                datetime.datetime(2023, 6, 15, 18, 30, 45),
                datetime.datetime(2024, 12, 31, 23, 59, 59),
            ],
        }
    )

    xx = df.select(col("timestamp").hash(hash_function="xxhash")).to_pydict()["timestamp"]
    mm = df.select(col("timestamp").hash(hash_function="murmurhash3")).to_pydict()["timestamp"]
    sh = df.select(col("timestamp").hash(hash_function="sha1")).to_pydict()["timestamp"]

    assert len(xx) == len(mm) == len(sh) == 3

    # Different algorithms should generally produce different results
    assert xx != mm
    assert xx != sh


def test_table_expr_timestamp_with_timezone_hash_basic():
    """Test basic timestamp with timezone hashing functionality."""
    import datetime
    from datetime import timezone

    df = daft.from_pydict(
        {
            "timestamp_tz": [
                datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                datetime.datetime(2023, 6, 15, 18, 30, 45, tzinfo=timezone.utc),
                None,
                datetime.datetime(2024, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
            ],
        }
    )

    res = df.select(col("timestamp_tz").hash(hash_function="sha1")).to_pydict()["timestamp_tz"]

    assert len(res) == 4
    assert res[0] is not None
    assert res[1] is not None
    assert res[2] is not None  # None should have a deterministic hash
    assert res[3] is not None

    # Different timestamps should have different hashes
    assert res[0] != res[1]
    assert res[0] != res[3]
    assert res[1] != res[3]


def test_table_expr_timestamp_timezone_affects_hash():
    """Test that different timezones produce different hashes."""
    import datetime
    from datetime import timezone

    utc_tz = timezone.utc
    est_tz = timezone(datetime.timedelta(hours=-5))  # EST

    df = daft.from_pydict(
        {
            "utc_time": [datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=utc_tz)],
            "est_time": [datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=est_tz)],  # Same local time, different timezone
        }
    )

    result = df.select(
        col("utc_time").hash(hash_function="sha1").alias("utc_hash"),
        col("est_time").hash(hash_function="sha1").alias("est_hash"),
    )
    result_dict = result.to_pydict()

    utc_hash = result_dict["utc_hash"][0]
    est_hash = result_dict["est_hash"][0]

    # Different timezones should produce different hashes
    assert utc_hash != est_hash


def test_table_expr_timestamp_with_timezone_hash_different_algorithms():
    """Test timestamp with timezone hashing with different algorithms."""
    import datetime
    from datetime import timezone

    df = daft.from_pydict(
        {
            "timestamp_tz": [
                datetime.datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                datetime.datetime(2023, 6, 15, 18, 30, 45, tzinfo=timezone.utc),
                datetime.datetime(2024, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
            ],
        }
    )

    xx = df.select(col("timestamp_tz").hash(hash_function="xxhash")).to_pydict()["timestamp_tz"]
    mm = df.select(col("timestamp_tz").hash(hash_function="murmurhash3")).to_pydict()["timestamp_tz"]
    sh = df.select(col("timestamp_tz").hash(hash_function="sha1")).to_pydict()["timestamp_tz"]

    assert len(xx) == len(mm) == len(sh) == 3

    # Different algorithms should generally produce different results
    assert xx != mm
    assert xx != sh


def test_row_hash_with_null_in_later_column_keeps_earlier_columns():
    df = daft.from_pydict({"id": ["a", "b", "c", "d"], "k": [None, None, 5, 5]})

    result = df.select(hash_fn(col("id"), col("k")).alias("row_hash")).to_pydict()["row_hash"]

    assert len(set(result)) == 4


def test_join_with_null_in_later_key_matches_non_null_rows_only():
    # `where(a == b)` after a join on `id` becomes a second join key; its null rows can never match.
    n = 2_000
    left = daft.from_pydict({"id": list(range(n)), "k": [None if i % 3 == 0 else i % 7 for i in range(n)]})
    right = daft.from_pydict({"id": list(range(n)), "longest": [None if i % 2 == 0 else i % 7 for i in range(n)]})

    got = left.join(right, on="id").where(col("k") == col("longest")).sort("id").to_pydict()["id"]

    assert got == [i for i in range(n) if i % 3 != 0 and i % 2 != 0]
