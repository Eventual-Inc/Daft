from __future__ import annotations

import itertools
import tempfile
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pytest
import pytz

import daft
from daft import DataType, col, lit
from daft.functions import (
    add_months,
    convert_timezone,
    current_date,
    current_timestamp,
    current_timezone,
    date_add,
    date_diff,
    date_format,
    date_from_unix_date,
    date_sub,
    date_trunc,
    dateadd,
    datediff,
    datepart,
    dayofmonth,
    dayofyear,
    from_unixtime,
    from_utc_timestamp,
    last_day,
    make_date,
    make_timestamp,
    make_timestamp_ltz,
    months_between,
    next_day,
    timestamp_micros,
    timestamp_millis,
    timestamp_seconds,
    to_utc_timestamp,
    trunc,
    weekofyear,
)


def test_temporal_arithmetic_with_same_type() -> None:
    now = datetime.now()
    now_tz = datetime.now(timezone.utc)
    df = daft.from_pydict(
        {
            "dt_us": [datetime.min, now],
            "dt_us_tz": [datetime.min.replace(tzinfo=timezone.utc), now_tz],
            "date": [datetime.min.date(), now.date()],
            "duration": [timedelta(days=1), timedelta(microseconds=1)],
        }
    )

    df = df.select(
        (df["dt_us"] - df["dt_us"]).alias("zero1"),
        (df["dt_us_tz"] - df["dt_us_tz"]).alias("zero2"),
        (df["date"] - df["date"]).alias("zero3"),
        (df["duration"] + df["duration"]).alias("add_dur"),
        (df["duration"] - df["duration"]).alias("sub_dur"),
    )

    result = df.to_pydict()
    assert result["zero1"] == [timedelta(0), timedelta(0)]
    assert result["zero2"] == [timedelta(0), timedelta(0)]
    assert result["zero3"] == [timedelta(0), timedelta(0)]
    assert result["add_dur"] == [timedelta(days=2), timedelta(microseconds=2)]
    assert result["sub_dur"] == [timedelta(0), timedelta(0)]


@pytest.mark.parametrize("format", ["csv", "parquet"])
def test_temporal_file_roundtrip(format) -> None:
    data = {
        "date32": pa.array([1], pa.date32()),
        "date64": pa.array([1], pa.date64()),
        # Not supported by pyarrow CSV reader yet.
        # "time32_s": pa.array([1], pa.time32("s")),
        # "time32_ms": pa.array([1], pa.time32("ms")),
        # "time64_us": pa.array([1], pa.time64("us")),
        # "time64_ns": pa.array([1], pa.time64("ns")),
        # "duration_s": pa.array([1], pa.duration("s")),
        # "duration_ms": pa.array([1], pa.duration("ms")),
        # "duration_us": pa.array([1], pa.duration("us")),
        # "duration_ns": pa.array([1], pa.duration("ns")),
        # Nanosecond resolution not yet supported (since we currently use Python temporal objects).
        # "timestamp_ns": pa.array([1], pa.timestamp("ns")),
        # "timestamp_ns_tz": pa.array([1], pa.timestamp("ns", tz='UTC')),
        # pyarrow doesn't support writing interval type.
        # "interval": pa.array([pa.scalar((1, 1, 1), type=pa.month_day_nano_interval()).as_py()]),
    }

    # CSV writing of these files only supported by pyarrow CSV writer in PyArrow >= 7.0.0
    if format == "csv":
        data = {
            **data,
            "timestamp_s": pa.array([1], pa.timestamp("s")),
            "timestamp_ms": pa.array([1], pa.timestamp("ms")),
            "timestamp_us": pa.array([1], pa.timestamp("us")),
            "timestamp_s_utc_tz": pa.array([1], pa.timestamp("s", tz="UTC")),
            "timestamp_ms_utc_tz": pa.array([1], pa.timestamp("ms", tz="UTC")),
            "timestamp_us_utc_tz": pa.array([1], pa.timestamp("us", tz="UTC")),
            "timestamp_s_tz": pa.array([1], pa.timestamp("s", tz="Asia/Singapore")),
            "timestamp_ms_tz": pa.array([1], pa.timestamp("ms", tz="Asia/Singapore")),
            "timestamp_us_tz": pa.array([1], pa.timestamp("us", tz="Asia/Singapore")),
        }

    pa_table = pa.Table.from_pydict(data)

    df = daft.from_arrow(pa_table)

    with tempfile.TemporaryDirectory() as dirname:
        if format == "csv":
            df.write_csv(dirname)
            df_readback = daft.read_csv(dirname).collect()
        elif format == "parquet":
            df.write_parquet(dirname)
            df_readback = daft.read_parquet(dirname).collect()

        assert df.to_pydict() == df_readback.to_pydict()


@pytest.mark.parametrize(
    "timeunit",
    ["s", "ms", "us", "ns"],
)
@pytest.mark.parametrize(
    "timezone",
    [None, "UTC", "America/Los_Angeles", "+04:00"],
)
def test_arrow_timestamp(timeunit, timezone) -> None:
    # Test roundtrip of Arrow timestamps.
    pa_table = pa.Table.from_pydict({"timestamp": pa.array([1, 0, -1], pa.timestamp(timeunit, tz=timezone))})

    df = daft.from_arrow(pa_table)

    assert df.to_arrow() == pa_table


@pytest.mark.parametrize("timezone", [None, timezone.utc, timezone(timedelta(hours=-7))])
def test_python_timestamp(timezone) -> None:
    # Test roundtrip of Python timestamps.
    timestamp = datetime.now(timezone)
    df = daft.from_pydict({"timestamp": [timestamp]})

    res = df.to_pydict()["timestamp"][0]
    assert res.isoformat() == timestamp.isoformat()


@pytest.mark.parametrize(
    "timeunit",
    ["s", "ms", "us", "ns"],
)
def test_arrow_duration(timeunit) -> None:
    # Test roundtrip of Arrow timestamps.
    pa_table = pa.Table.from_pydict({"duration": pa.array([1, 0, -1], pa.duration(timeunit))})

    df = daft.from_arrow(pa_table)

    assert df.to_arrow() == pa_table


def test_python_duration() -> None:
    # Test roundtrip of Python durations.
    duration = timedelta(weeks=1, days=1, hours=1, minutes=1, seconds=1, milliseconds=1, microseconds=1)
    df = daft.from_pydict({"duration": [duration]})

    res = df.to_pydict()["duration"][0]
    assert res == duration


def test_temporal_arithmetic_with_duration_lit() -> None:
    df = daft.from_pydict(
        {
            "duration": [timedelta(days=1)],
            "date": [datetime(2021, 1, 1)],
            "timestamp": [datetime(2021, 1, 1)],
        }
    )

    df = df.select(
        (df["date"] + timedelta(days=1)).alias("add_date"),
        (df["date"] - timedelta(days=1)).alias("sub_date"),
        (df["timestamp"] + timedelta(days=1)).alias("add_timestamp"),
        (df["timestamp"] - timedelta(days=1)).alias("sub_timestamp"),
        (df["duration"] + timedelta(days=1)).alias("add_dur"),
        (df["duration"] - timedelta(days=1)).alias("sub_dur"),
    )

    result = df.to_pydict()
    assert result["add_date"] == [datetime(2021, 1, 2)]
    assert result["sub_date"] == [datetime(2020, 12, 31)]
    assert result["add_timestamp"] == [datetime(2021, 1, 2)]
    assert result["sub_timestamp"] == [datetime(2020, 12, 31)]
    assert result["add_dur"] == [timedelta(days=2)]
    assert result["sub_dur"] == [timedelta(0)]


@pytest.mark.parametrize(
    "timeunit",
    ["s", "ms", "us", "ns"],
)
@pytest.mark.parametrize(
    "timezone",
    [None, "UTC"],
)
def test_temporal_arithmetic_timestamp_with_duration(timeunit, timezone) -> None:
    pa_table = pa.Table.from_pydict(
        {
            "timestamp": pa.array([1, 0, -1], pa.timestamp(timeunit, timezone)),
            "duration": pa.array([1, 0, -1], pa.duration(timeunit)),
        }
    )
    df = daft.from_arrow(pa_table)

    df = df.select(
        (df["timestamp"] + df["duration"]).alias("ladd"),
        (df["duration"] + df["timestamp"]).alias("radd"),
        (df["timestamp"] - df["duration"]).alias("sub"),
    ).collect()

    # Check that the result dtypes are correct.
    expected_daft_dtype = daft.DataType.timestamp(daft.TimeUnit.from_str(timeunit), timezone)
    assert df.schema()["ladd"].dtype == expected_daft_dtype
    assert df.schema()["radd"].dtype == expected_daft_dtype
    assert df.schema()["sub"].dtype == expected_daft_dtype

    # Check that the result values are correct.
    expected_result = daft.from_arrow(
        pa.Table.from_pydict(
            {
                "ladd": pa.array([2, 0, -2], pa.timestamp(timeunit, timezone)),
                "radd": pa.array([2, 0, -2], pa.timestamp(timeunit, timezone)),
                "sub": pa.array([0, 0, 0], pa.timestamp(timeunit, timezone)),
            }
        )
    ).to_pydict()

    assert df.to_pydict() == expected_result


def test_temporal_arithmetic_date_with_duration() -> None:
    day_in_seconds = 60 * 60 * 24
    pa_table = pa.Table.from_pydict(
        {
            "date": pa.array([1, 1, 1, 0, -1, -1, -1], pa.date32()),
            "duration": pa.array(
                [
                    day_in_seconds,
                    day_in_seconds - 1,
                    day_in_seconds + 1,
                    0,
                    -day_in_seconds,
                    -day_in_seconds + 1,
                    -day_in_seconds - 1,
                ],
                pa.duration("s"),
            ),
        }
    )
    df = daft.from_arrow(pa_table)

    df = df.select(
        (df["date"] + df["duration"]).alias("ladd"),
        (df["duration"] + df["date"]).alias("radd"),
        (df["date"] - df["duration"]).alias("sub"),
    ).collect()

    # Check that the result dtypes are correct.
    expected_daft_dtype = daft.DataType.date()
    assert df.schema()["ladd"].dtype == expected_daft_dtype
    assert df.schema()["radd"].dtype == expected_daft_dtype
    assert df.schema()["sub"].dtype == expected_daft_dtype

    # Check that the result values are correct.
    expected_result = daft.from_arrow(
        pa.Table.from_pydict(
            {
                "ladd": pa.array([2, 1, 2, 0, -2, -1, -2], pa.date32()),
                "radd": pa.array([2, 1, 2, 0, -2, -1, -2], pa.date32()),
                "sub": pa.array([0, 1, 0, 0, 0, -1, 0], pa.date32()),
            }
        )
    ).to_pydict()

    assert df.to_pydict() == expected_result


@pytest.mark.parametrize(
    "t_timeunit",
    ["s", "ms", "us", "ns"],
)
@pytest.mark.parametrize(
    "d_timeunit",
    ["s", "ms", "us", "ns"],
)
@pytest.mark.parametrize(
    "timezone",
    [None, "UTC"],
)
def test_temporal_arithmetic_mismatch_granularity(t_timeunit, d_timeunit, timezone) -> None:
    if t_timeunit == d_timeunit:
        return

    pa_table = pa.Table.from_pydict(
        {
            "timestamp": pa.array([1, 0, -1], pa.timestamp(t_timeunit, timezone)),
            "duration": pa.array([1, 0, -1], pa.duration(d_timeunit)),
        }
    )

    df = daft.from_arrow(pa_table)
    for expression in [
        (df["timestamp"] + df["duration"]).alias("ladd"),
        (df["duration"] + df["timestamp"]).alias("radd"),
        (df["timestamp"] - df["duration"]).alias("sub"),
    ]:
        with pytest.raises(ValueError):
            df.select(expression).collect()


@pytest.mark.parametrize("tu1, tu2", itertools.product(["ns", "us", "ms"], repeat=2))
@pytest.mark.parametrize("tz_repr", ["UTC", "+00:00"])
def test_join_timestamp_same_timezone(tu1, tu2, tz_repr):
    tz1 = [datetime(2022, 1, 1, tzinfo=pytz.utc), datetime(2022, 2, 1, tzinfo=pytz.utc)]
    tz2 = [datetime(2022, 1, 2, tzinfo=pytz.utc), datetime(2022, 1, 1, tzinfo=pytz.utc)]
    df1 = daft.from_pydict({"t": tz1, "x": [1, 2]}).with_column("t", col("t").cast(DataType.timestamp(tu1, tz_repr)))
    df2 = daft.from_pydict({"t": tz2, "y": [3, 4]}).with_column("t", col("t").cast(DataType.timestamp(tu2, tz_repr)))
    res = df1.join(df2, on="t")
    assert res.to_pydict() == {
        "t": [datetime(2022, 1, 1, tzinfo=pytz.utc)],
        "x": [1],
        "y": [4],
    }


@pytest.mark.parametrize(
    "op,expected",
    [
        (
            (col("datetimes") + daft.interval(years=1)),
            [
                datetime(2022, 1, 1, 0, 0),
                datetime(2022, 1, 2, 0, 0),
                # 2020-02-29 + 1 year: Feb 29 doesn't exist in 2021, clamps to Feb 28
                # (SQL-standard clamping behavior, matching PostgreSQL/Oracle/Snowflake)
                datetime(2021, 2, 28, 0, 0),
                datetime(2021, 2, 28, 0, 0),
            ],
        ),
        (
            (col("datetimes") + daft.interval(months=1)),
            [
                datetime(2021, 2, 1, 0, 0),
                datetime(2021, 2, 2, 0, 0),
                datetime(2020, 3, 29, 0, 0),
                datetime(2020, 3, 28, 0, 0),
            ],
        ),
        (
            (col("datetimes") + daft.interval(days=1)),
            [
                datetime(2021, 1, 2, 0, 0),
                datetime(2021, 1, 3, 0, 0),
                datetime(2020, 3, 1, 0, 0),
                datetime(2020, 2, 29, 0, 0),
            ],
        ),
        (
            (col("datetimes") + daft.interval(hours=1)),
            [
                datetime(2021, 1, 1, 1, 0),
                datetime(2021, 1, 2, 1, 0),
                datetime(2020, 2, 29, 1, 0),
                datetime(2020, 2, 28, 1, 0),
            ],
        ),
        (
            (col("datetimes") + daft.interval(minutes=1)),
            [
                datetime(2021, 1, 1, 0, 1),
                datetime(2021, 1, 2, 0, 1),
                datetime(2020, 2, 29, 0, 1),
                datetime(2020, 2, 28, 0, 1),
            ],
        ),
        (
            (col("datetimes") + daft.interval(seconds=1)),
            [
                datetime(2021, 1, 1, 0, 0, 1),
                datetime(2021, 1, 2, 0, 0, 1),
                datetime(2020, 2, 29, 0, 0, 1),
                datetime(2020, 2, 28, 0, 0, 1),
            ],
        ),
        (
            (col("datetimes") + daft.interval(millis=1)),
            [
                datetime(2021, 1, 1, 0, 0, 0, 1000),
                datetime(2021, 1, 2, 0, 0, 0, 1000),
                datetime(2020, 2, 29, 0, 0, 0, 1000),
                datetime(2020, 2, 28, 0, 0, 0, 1000),
            ],
        ),
        (
            (col("datetimes") - daft.interval(years=1)),
            [
                datetime(2020, 1, 1, 0, 0),
                datetime(2020, 1, 2, 0, 0),
                # 2020-02-29 - 1 year: Feb 29 doesn't exist in 2019, clamps to Feb 28
                datetime(2019, 2, 28, 0, 0),
                datetime(2019, 2, 28, 0, 0),
            ],
        ),
        (
            (col("datetimes") - daft.interval(months=1)),
            [
                datetime(2020, 12, 1, 0, 0),
                datetime(2020, 12, 2, 0, 0),
                # 2020-02-29 - 1 month = Jan 29; 2020-02-28 - 1 month = Jan 28
                datetime(2020, 1, 29, 0, 0),
                datetime(2020, 1, 28, 0, 0),
            ],
        ),
        (
            (col("datetimes") - daft.interval(days=1)),
            [
                datetime(2020, 12, 31, 0, 0),
                datetime(2021, 1, 1, 0, 0),
                datetime(2020, 2, 28, 0, 0),
                datetime(2020, 2, 27, 0, 0),
            ],
        ),
        (
            (col("datetimes") - daft.interval(hours=1)),
            [
                datetime(2020, 12, 31, 23, 0),
                datetime(2021, 1, 1, 23, 0),
                datetime(2020, 2, 28, 23, 0),
                datetime(2020, 2, 27, 23, 0),
            ],
        ),
        (
            col("datetimes") - daft.interval(minutes=1),
            [
                datetime(2020, 12, 31, 23, 59),
                datetime(2021, 1, 1, 23, 59),
                datetime(2020, 2, 28, 23, 59),
                datetime(2020, 2, 27, 23, 59),
            ],
        ),
        (
            (col("datetimes") - daft.interval(seconds=1)),
            [
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 1, 1, 23, 59, 59),
                datetime(2020, 2, 28, 23, 59, 59),
                datetime(2020, 2, 27, 23, 59, 59),
            ],
        ),
        (
            (col("datetimes") - daft.interval(millis=1)),
            [
                datetime(2020, 12, 31, 23, 59, 59, 999000),
                datetime(2021, 1, 1, 23, 59, 59, 999000),
                datetime(2020, 2, 28, 23, 59, 59, 999000),
                datetime(2020, 2, 27, 23, 59, 59, 999000),
            ],
        ),
    ],
)
def test_intervals(op, expected):
    datetimes = [
        datetime(2021, 1, 1, 0, 0, 0),
        datetime(2021, 1, 2, 0, 0, 0),
        # add a datetime with a leap event
        datetime(2020, 2, 29, 0, 0, 0),
        # and another one that should land on a leap event
        datetime(2020, 2, 28, 0, 0, 0),
    ]
    actual = (
        daft.from_pydict(
            {
                "datetimes": datetimes,
            }
        )
        .select(op)
        .collect()
        .to_pydict()
    )
    expected = {"datetimes": expected}

    assert actual == expected


@pytest.mark.parametrize(
    "value",
    [
        date(2020, 1, 1),  # explicit date
        "2020-01-01",  # implicit coercion
    ],
)
def test_date_comparison(value):
    date_df = daft.from_pydict({"date_str": ["2020-01-01", "2020-01-02", "2020-01-03"]})
    date_df = date_df.with_column("date", col("date_str").to_date("%Y-%m-%d"))
    actual = date_df.filter(col("date") == value).select("date").to_pydict()

    expected = {"date": [date(2020, 1, 1)]}

    assert actual == expected


def test_date_and_datetime_day_of_week():
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
            "datetime": [
                datetime(2020, 1, 1, 0, 0, 0),
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 12, 31, 23, 59, 59),
            ],
        }
    )

    df = df.select(
        df["date"].day_of_week().alias("date_dow"),
        df["datetime"].day_of_week().alias("datetime_dow"),
    )

    expected = {"date_dow": [2, 3, 4], "datetime_dow": [2, 3, 4]}

    assert df.to_pydict() == expected


def test_date_and_datetime_day_of_month():
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
            "datetime": [
                datetime(2020, 1, 1, 0, 0, 0),
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 12, 31, 23, 59, 59),
            ],
        }
    )

    df = df.select(
        df["date"].day_of_month().alias("date_dom"),
        df["datetime"].day_of_month().alias("datetime_dom"),
    )

    expected = {"date_dom": [1, 31, 31], "datetime_dom": [1, 31, 31]}

    assert df.to_pydict() == expected


def test_date_and_datetime_day_of_year():
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
            "datetime": [
                datetime(2020, 1, 1, 0, 0, 0),
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 12, 31, 23, 59, 59),
            ],
        }
    )

    df = df.select(
        df["date"].day_of_year().alias("date_doy"),
        df["datetime"].day_of_year().alias("datetime_doy"),
    )

    expected = {"date_doy": [1, 366, 365], "datetime_doy": [1, 366, 365]}

    assert df.to_pydict() == expected


def test_date_and_datetime_week_of_year():
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
            "datetime": [
                datetime(2020, 1, 1, 0, 0, 0),
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 12, 31, 23, 59, 59),
            ],
        }
    )

    df = df.select(
        df["date"].week_of_year().alias("date_woy"),
        df["datetime"].week_of_year().alias("datetime_woy"),
    )

    expected = {"date_woy": [1, 53, 52], "datetime_woy": [1, 53, 52]}

    assert df.to_pydict() == expected


def test_date_to_unix_epoch():
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
            "datetime": [
                datetime(2020, 1, 1, 0, 0, 0),
                datetime(2020, 12, 31, 23, 59, 59),
                datetime(2021, 12, 31, 23, 59, 59),
            ],
        }
    )
    actual = df.select(
        df["date"].to_unix_epoch().alias("date_epoch"),
        df["date"].to_unix_epoch("s").alias("date_epoch_s"),
        df["date"].to_unix_epoch("ms").alias("date_epoch_ms"),
        df["date"].to_unix_epoch("us").alias("date_epoch_us"),
        df["date"].to_unix_epoch("ns").alias("date_epoch_ns"),
        df["datetime"].to_unix_epoch().alias("datetime_epoch"),
        df["datetime"].to_unix_epoch("s").alias("datetime_epoch_s"),
        df["datetime"].to_unix_epoch("ms").alias("datetime_epoch_ms"),
        df["datetime"].to_unix_epoch("us").alias("datetime_epoch_us"),
        df["datetime"].to_unix_epoch("ns").alias("datetime_epoch_ns"),
    ).to_pydict()

    expected = {
        "date_epoch": [1577836800, 1609372800, 1640908800],
        "date_epoch_s": [1577836800, 1609372800, 1640908800],
        "date_epoch_ms": [1577836800000, 1609372800000, 1640908800000],
        "date_epoch_us": [1577836800000000, 1609372800000000, 1640908800000000],
        "date_epoch_ns": [1577836800000000000, 1609372800000000000, 1640908800000000000],
        "datetime_epoch": [1577836800, 1609459199, 1640995199],
        "datetime_epoch_s": [1577836800, 1609459199, 1640995199],
        "datetime_epoch_ms": [1577836800000, 1609459199000, 1640995199000],
        "datetime_epoch_us": [1577836800000000, 1609459199000000, 1640995199000000],
        "datetime_epoch_ns": [1577836800000000000, 1609459199000000000, 1640995199000000000],
    }

    assert actual == expected


def test_date_to_string():
    df = daft.from_pydict(
        {
            "dates": [date(2023, 1, 1), date(2023, 1, 2), date(2023, 1, 3)],
            "datetimes": [
                datetime(2023, 1, 1, 12, 1),
                datetime(2023, 1, 2, 12, 0, 0, 0),
                datetime(2023, 1, 3, 12, 0, 0, 999_999),
            ],
        }
    )

    df = df.with_column("datetimes_s", daft.col("datetimes").cast(daft.DataType.timestamp("s")))

    actual = df.select(
        daft.col("dates").strftime().alias("iso_date"),
        daft.col("dates").strftime("%m/%d/%Y").alias("custom_date"),
        daft.col("datetimes_s").strftime().alias("iso_datetime"),
        daft.col("datetimes_s").strftime("%Y/%m/%d %H:%M:%S").alias("custom_datetime"),
    ).to_pydict()

    expected = {
        "iso_date": ["2023-01-01", "2023-01-02", "2023-01-03"],
        "custom_date": ["01/01/2023", "01/02/2023", "01/03/2023"],
        "iso_datetime": ["2023-01-01T12:01:00", "2023-01-02T12:00:00", "2023-01-03T12:00:00"],
        "custom_datetime": ["2023/01/01 12:01:00", "2023/01/02 12:00:00", "2023/01/03 12:00:00"],
    }

    assert actual == expected


@pytest.mark.parametrize(
    "timeunit",
    ["s", "ms", "us", "ns", "seconds", "milliseconds", "microseconds", "nanoseconds"],
)
def test_date_to_unix_epoch_valid_timeunits(timeunit):
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1), date(2020, 12, 31), date(2021, 12, 31)],
        }
    )
    try:
        df.select(
            df["date"].to_unix_epoch(timeunit).alias("date_epoch"),
        ).to_pydict()
    except ValueError:
        pytest.fail(f"to_unix_epoch with timeunit {timeunit} raised an exception.")


@pytest.mark.parametrize(
    "timeunit",
    ["second", "millis", "nanos", "millisecond", "nanosecond", "millis", "micros"],
)
def test_date_to_unix_epoch_invalid_timeunits(timeunit):
    df = daft.from_pydict(
        {
            "date": [date(2020, 1, 1)],
        }
    )
    try:
        df.select(
            df["date"].to_unix_epoch(timeunit).alias("date_epoch"),
        ).to_pydict()
        pytest.fail(f"to_unix_epoch with timeunit {timeunit} did not raise an exception.")
    except ValueError:
        pass


@pytest.mark.parametrize(
    "fmt,expected",
    [
        ("%Y-%m-%d", ["2023-01-01", "2023-01-02", "2023-01-03"]),
        ("%m/%d/%Y", ["01/01/2023", "01/02/2023", "01/03/2023"]),
        ("%Y/%m/%d %H:%M:%S", ["2023/01/01 12:01:00", "2023/01/02 12:00:00", "2023/01/03 12:00:00"]),
        ("%c", ["Sun Jan  1 12:01:00 2023", "Mon Jan  2 12:00:00 2023", "Tue Jan  3 12:00:00 2023"]),
        ("%x", ["01/01/23", "01/02/23", "01/03/23"]),
    ],
)
def test_datetime_to_string(fmt, expected):
    df = daft.from_pydict(
        {
            "dates": [date(2023, 1, 1), date(2023, 1, 2), date(2023, 1, 3)],
            "datetimes": [
                datetime(2023, 1, 1, 12, 1),
                datetime(2023, 1, 2, 12, 0, 0, 0),
                datetime(2023, 1, 3, 12, 0, 0, 999_999),
            ],
        }
    )
    df = df.with_column("datetimes_s", daft.col("datetimes").cast(daft.DataType.timestamp("s")))

    actual = df.select(
        daft.col("datetimes").strftime(fmt).alias("formatted_datetime"),
    ).to_pydict()

    expected = {
        "formatted_datetime": expected,
    }

    assert actual == expected


@pytest.mark.parametrize(
    "fmt,expected",
    [
        ("%H-%M-%S", ["01-02-03", "02-03-04", "03-04-05"]),
        ("%H:%M:%S", ["01:02:03", "02:03:04", "03:04:05"]),
        ("H:%H, M:%M, S:%S", ["H:01, M:02, S:03", "H:02, M:03, S:04", "H:03, M:04, S:05"]),
    ],
)
def test_time_to_string(fmt, expected):
    from datetime import time

    df = daft.from_pydict(
        {
            "times": [time(1, 2, 3), time(2, 3, 4), time(3, 4, 5)],
        }
    )

    actual = df.select(
        daft.col("times").strftime(fmt).alias("formatted_time"),
    ).to_pydict()

    expected = {
        "formatted_time": expected,
    }

    assert actual == expected


@pytest.mark.parametrize(
    "value",
    [
        1,
        True,
        "foo",
        1.0,
        [1],
        [True],
        [1.0],
    ],
)
def test_datetime_to_string_errors(value):
    df = daft.from_pydict({"invalid": [value]})

    with pytest.raises(daft.exceptions.DaftCoreException):
        df.select(daft.col("invalid").strftime("%Y-%m-%d")).to_pydict()


# --- Tests for current_date, current_timestamp, current_timezone and aliases ---


def test_current_date_returns_date_type() -> None:
    df = daft.from_pydict({"x": [1, 2, 3]})
    df = df.select(current_date().alias("today"))
    assert df.schema()["today"].dtype == DataType.date()
    result = df.to_pydict()
    today = date.today()
    for val in result["today"]:
        assert isinstance(val, date)
        # Allow for UTC date being +/- 1 day from local date
        assert abs((val - today).days) <= 1


def test_current_timestamp_returns_timestamp_type() -> None:
    df = daft.from_pydict({"x": [1, 2, 3]})
    df = df.select(current_timestamp().alias("now"))
    assert df.schema()["now"].dtype == DataType.timestamp("us")
    result = df.to_pydict()
    now_utc = datetime.now(timezone.utc)
    for val in result["now"]:
        assert isinstance(val, datetime)
        # Value should be within 60 seconds of now
        diff = abs((now_utc.replace(tzinfo=None) - val).total_seconds())
        assert diff < 60


def test_current_timezone_returns_utc() -> None:
    df = daft.from_pydict({"x": [1, 2, 3]})
    df = df.select(current_timezone().alias("tz"))
    result = df.to_pydict()

    expected = {"tz": ["UTC", "UTC", "UTC"]}

    assert result == expected


def test_current_temporal_sql() -> None:
    df = daft.from_pydict({"x": [1, 2, 3]})  # noqa: F841
    sql = "SELECT current_date() as d, current_timestamp() as ts, current_timezone() as tz FROM df"
    result = daft.sql(sql).to_pydict()
    today = date.today()
    now_utc = datetime.now(timezone.utc)
    assert result["tz"] == ["UTC", "UTC", "UTC"]
    for val in result["d"]:
        assert isinstance(val, date)
        assert abs((val - today).days) <= 1
    for val in result["ts"]:
        assert isinstance(val, datetime)
        diff = abs((now_utc.replace(tzinfo=None) - val).total_seconds())
        assert diff < 60


# --- Tests for date_add, date_sub, date_diff ---


def test_date_add() -> None:
    df = daft.from_pydict({"d": [date(2021, 1, 1), date(2021, 6, 15)], "n": [10, 5]})
    df = df.select(date_add(col("d"), col("n")).alias("result"))
    result = df.to_pydict()

    expected = {"result": [date(2021, 1, 11), date(2021, 6, 20)]}

    assert result == expected


def test_temporal_alias_functions() -> None:
    df = daft.from_pydict(
        {
            "dt": [datetime(2024, 2, 29, 12, 30, 45)],
            "d": [date(2024, 2, 29)],
            "n": [3],
        }
    )

    result = df.select(
        dayofmonth(col("dt")).alias("dom_alias"),
        col("dt").day_of_month().alias("dom_expected"),
        dayofyear(col("dt")).alias("doy_alias"),
        col("dt").day_of_year().alias("doy_expected"),
        weekofyear(col("dt")).alias("woy_alias"),
        col("dt").week_of_year().alias("woy_expected"),
        date_format(col("dt"), "%Y-%m-%d").alias("fmt_alias"),
        col("dt").strftime("%Y-%m-%d").alias("fmt_expected"),
        trunc(col("dt"), "day").alias("trunc_alias"),
        date_trunc("1 day", col("dt")).alias("trunc_expected"),
        dateadd(col("d"), col("n")).alias("dateadd_alias"),
        date_add(col("d"), col("n")).alias("dateadd_expected"),
        datediff(col("d"), col("d")).alias("datediff_alias"),
        date_diff(col("d"), col("d")).alias("datediff_expected"),
        datepart("year", col("dt")).alias("datepart_year_alias"),
        col("dt").year().alias("datepart_year_expected"),
        datepart("dayofmonth", col("dt")).alias("datepart_dom_alias"),
        col("dt").day_of_month().alias("datepart_dom_expected"),
        datepart("week", col("dt")).alias("datepart_week_alias"),
        col("dt").week_of_year().alias("datepart_week_expected"),
    ).to_pydict()

    assert result["dom_alias"] == result["dom_expected"]
    assert result["doy_alias"] == result["doy_expected"]
    assert result["woy_alias"] == result["woy_expected"]
    assert result["fmt_alias"] == result["fmt_expected"]
    assert result["trunc_alias"] == result["trunc_expected"]
    assert result["dateadd_alias"] == result["dateadd_expected"]
    assert result["datediff_alias"] == result["datediff_expected"]
    assert result["datepart_year_alias"] == result["datepart_year_expected"]
    assert result["datepart_dom_alias"] == result["datepart_dom_expected"]
    assert result["datepart_week_alias"] == result["datepart_week_expected"]


def test_date_sub() -> None:
    df = daft.from_pydict({"d": [date(2021, 1, 10), date(2021, 6, 15)], "n": [5, 10]})
    df = df.select(date_sub(col("d"), col("n")).alias("result"))
    result = df.to_pydict()

    expected = {"result": [date(2021, 1, 5), date(2021, 6, 5)]}

    assert result == expected


def test_date_diff() -> None:
    df = daft.from_pydict(
        {
            "a": [date(2021, 1, 10), date(2021, 7, 1)],
            "b": [date(2021, 1, 1), date(2021, 6, 15)],
        }
    )
    df = df.select(date_diff(col("a"), col("b")).alias("diff"))
    result = df.to_pydict()

    expected = {"diff": [9, 16]}

    assert result == expected


# --- Tests for epoch conversion functions ---


def test_date_from_unix_date() -> None:
    df = daft.from_pydict({"days": [0, 18628]})
    df = df.select(date_from_unix_date(col("days")).alias("d"))
    result = df.to_pydict()

    expected = {"d": [date(1970, 1, 1), date(2021, 1, 1)]}

    assert result == expected


def test_timestamp_seconds() -> None:
    df = daft.from_pydict({"s": [0, 1609459200]})
    df = df.select(timestamp_seconds(col("s")).alias("ts"))
    assert df.schema()["ts"].dtype == DataType.timestamp("us")
    result = df.to_pydict()
    assert result["ts"][0] == datetime(1970, 1, 1)
    assert result["ts"][1] == datetime(2021, 1, 1)


def test_timestamp_millis() -> None:
    df = daft.from_pydict({"ms": [0, 1609459200000]})
    df = df.select(timestamp_millis(col("ms")).alias("ts"))
    assert df.schema()["ts"].dtype == DataType.timestamp("us")
    result = df.to_pydict()
    assert result["ts"][0] == datetime(1970, 1, 1)
    assert result["ts"][1] == datetime(2021, 1, 1)


def test_timestamp_micros() -> None:
    df = daft.from_pydict({"us": [0, 1609459200000000]})
    df = df.select(timestamp_micros(col("us")).alias("ts"))
    assert df.schema()["ts"].dtype == DataType.timestamp("us")
    result = df.to_pydict()
    assert result["ts"][0] == datetime(1970, 1, 1)
    assert result["ts"][1] == datetime(2021, 1, 1)


def test_from_unixtime() -> None:
    df = daft.from_pydict({"s": [0, 1609459200]})
    df = df.select(from_unixtime(col("s")).alias("formatted"))
    result = df.to_pydict()

    expected = {"formatted": ["1970-01-01 00:00:00", "2021-01-01 00:00:00"]}

    assert result == expected


def test_from_unixtime_custom_format() -> None:
    df = daft.from_pydict({"s": [1609459200]})
    df = df.select(from_unixtime(col("s"), format="%Y/%m/%d").alias("formatted"))
    result = df.to_pydict()

    expected = {"formatted": ["2021/01/01"]}

    assert result == expected


def test_from_unixtime_utc_boundary() -> None:
    # 1609466400 = 2021-01-01 02:00:00 UTC, but 2020-12-31 18:00:00 PST.
    # Locks in that from_unixtime formats in UTC rather than local/session time.
    df = daft.from_pydict({"s": [1609466400]})
    df = df.select(from_unixtime(col("s")).alias("formatted"))
    result = df.to_pydict()

    expected = {"formatted": ["2021-01-01 02:00:00"]}

    assert result == expected


def test_temporal_batch2_sql() -> None:
    df = daft.from_pydict(  # noqa: F841
        {"d": [date(2021, 1, 1)], "s": [1609459200], "days_val": [10]}
    )
    sql = (
        "SELECT date_add(d, days_val) as added, date_sub(d, days_val) as subbed,"
        " date_diff(d, d) as diff, date_from_unix_date(days_val) as from_unix,"
        " timestamp_seconds(s) as ts_s, from_unixtime(s) as fmt FROM df"
    )
    result = daft.sql(sql).to_pydict()
    assert result["added"] == [date(2021, 1, 11)]
    assert result["subbed"] == [date(2020, 12, 22)]
    assert result["diff"] == [0]
    assert result["from_unix"] == [date(1970, 1, 11)]
    assert isinstance(result["ts_s"][0], datetime)
    assert result["fmt"] == ["2021-01-01 00:00:00"]


# --- make_date ---


def test_make_date() -> None:
    df = daft.from_pydict({"y": [2021, 2020, 2000], "m": [1, 2, 12], "d": [15, 29, 31]})
    df = df.with_column("dt", make_date(col("y"), col("m"), col("d")))
    result = df.to_pydict()
    assert result["dt"] == [date(2021, 1, 15), date(2020, 2, 29), date(2000, 12, 31)]


def test_make_date_invalid() -> None:
    df = daft.from_pydict({"y": [2021, 2021], "m": [2, 13], "d": [30, 1]})
    df = df.with_column("dt", make_date(col("y"), col("m"), col("d")))
    result = df.to_pydict()
    assert result["dt"] == [None, None]


@pytest.mark.parametrize(
    "args, expected",
    [
        pytest.param(
            (col("y"), col("m"), lit(1)),
            [date(2021, 1, 1), date(2020, 6, 1), date(2019, 12, 1), None],
            id="literal-day",
        ),
        pytest.param(
            (lit(2020), col("m"), lit(15)),
            [date(2020, 1, 15), date(2020, 6, 15), date(2020, 12, 15), date(2020, 3, 15)],
            id="literal-year-and-day",
        ),
        pytest.param(
            (lit(2024), lit(2), col("d")),
            [date(2024, 2, 28), date(2024, 2, 29), None, None],
            id="literal-year-and-month",
        ),
        pytest.param(
            (col("y"), col("m"), lit(None).cast(DataType.int32())),
            [None, None, None, None],
            id="null-literal",
        ),
    ],
)
def test_make_date_with_literal_args(args, expected) -> None:
    # Literal arguments must be broadcast to every row (issue #7712).
    df = daft.from_pydict({"y": [2021, 2020, 2019, None], "m": [1, 6, 12, 3], "d": [28, 29, 30, None]})
    result = df.select(make_date(*args).alias("dt")).to_pydict()
    assert result["dt"] == expected


# --- make_timestamp ---


def test_make_timestamp() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [1], "h": [12], "mi": [30], "s": [45.0]})
    df = df.with_column("ts", make_timestamp(col("y"), col("m"), col("d"), col("h"), col("mi"), col("s")))
    result = df.to_pydict()
    assert result["ts"] == [datetime(2021, 1, 1, 12, 30, 45)]


def test_make_timestamp_with_timezone() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [1], "h": [12], "mi": [0], "s": [0.0]})
    df = df.with_column(
        "ts", make_timestamp(col("y"), col("m"), col("d"), col("h"), col("mi"), col("s"), timezone="UTC")
    )
    result = df.to_pydict()
    assert result["ts"] == [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)]


def test_make_timestamp_with_non_utc_timezone() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [1], "h": [12], "mi": [0], "s": [0.0]})
    df = df.with_column(
        "ts",
        make_timestamp(col("y"), col("m"), col("d"), col("h"), col("mi"), col("s"), timezone="America/New_York"),
    )
    result = df.to_pydict()
    ts = result["ts"][0]
    # 12:00 EST = 17:00 UTC. Verify the underlying UTC value is correct
    # by checking the UTC hour via astimezone.
    assert ts.tzinfo is not None
    utc_ts = ts.astimezone(timezone.utc)
    assert utc_ts.hour == 17
    # And the local representation should be 12:00 EST.
    assert ts.hour == 12


# --- make_timestamp_ltz ---


def test_make_timestamp_ltz() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [1], "h": [12], "mi": [0], "s": [0.0]})
    df = df.with_column("ts", make_timestamp_ltz(col("y"), col("m"), col("d"), col("h"), col("mi"), col("s")))
    result = df.to_pydict()
    assert result["ts"] == [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)]


def test_make_timestamp_ltz_with_timezone() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [1], "h": [12], "mi": [0], "s": [0.0]})
    df = df.with_column(
        "ts", make_timestamp_ltz(col("y"), col("m"), col("d"), col("h"), col("mi"), col("s"), timezone="US/Eastern")
    )
    result = df.to_pydict()
    # 12:00 EST = 17:00 UTC
    assert result["ts"] == [datetime(2021, 1, 1, 17, 0, 0, tzinfo=timezone.utc)]


@pytest.mark.parametrize(
    "fn, timezone_name, expected_hours",
    [
        pytest.param(make_timestamp, "UTC", [12, 12], id="make_timestamp"),
        # 12:00 EST = 17:00 UTC, 12:00 EDT = 16:00 UTC
        pytest.param(make_timestamp_ltz, "US/Eastern", [17, 16], id="ltz"),
    ],
)
def test_make_timestamp_with_timezone_multi_row(fn, timezone_name, expected_hours) -> None:
    # The scalar timezone must not be broadcast with the row-wise arguments (issue #7712).
    df = daft.from_pydict({"y": [2021, 2020], "m": [1, 6], "d": [1, 2], "mi": [0, 30]})
    expected = [
        datetime(2021, 1, 1, expected_hours[0], 0, tzinfo=timezone.utc),
        datetime(2020, 6, 2, expected_hours[1], 30, tzinfo=timezone.utc),
    ]

    result = df.select(
        fn(col("y"), col("m"), col("d"), lit(12), col("mi"), lit(0.0), timezone=timezone_name).alias("ts")
    ).to_pydict()
    assert result["ts"] == expected

    sql = f"SELECT {fn.__name__}(y, m, d, 12, mi, 0.0, '{timezone_name}') AS ts FROM df"
    assert daft.sql(sql, df=df).to_pydict()["ts"] == expected


@pytest.mark.parametrize(
    "fn, tzinfo",
    [pytest.param(make_timestamp, None, id="make_timestamp"), pytest.param(make_timestamp_ltz, timezone.utc, id="ltz")],
)
def test_make_timestamp_with_literal_args(fn, tzinfo) -> None:
    # Literal arguments must be broadcast to every row (issue #7712).
    df = daft.from_pydict({"y": [2021, 2020, None], "m": [1, 6, 3], "h": [0, 23, None]})

    result = df.select(fn(col("y"), col("m"), lit(1), lit(12), lit(30), lit(15.0)).alias("ts")).to_pydict()
    assert result["ts"] == [
        datetime(2021, 1, 1, 12, 30, 15, tzinfo=tzinfo),
        datetime(2020, 6, 1, 12, 30, 15, tzinfo=tzinfo),
        None,
    ]

    result = df.select(fn(lit(2024), lit(2), lit(29), col("h"), lit(59), lit(0.5)).alias("ts")).to_pydict()
    assert result["ts"] == [
        datetime(2024, 2, 29, 0, 59, 0, 500000, tzinfo=tzinfo),
        datetime(2024, 2, 29, 23, 59, 0, 500000, tzinfo=tzinfo),
        None,
    ]


# --- last_day ---


def test_last_day() -> None:
    df = daft.from_pydict({"dt": [date(2021, 1, 15), date(2021, 2, 10), date(2020, 2, 10), date(2021, 4, 1)]})
    df = df.with_column("last", last_day(col("dt")))
    result = df.to_pydict()
    assert result["last"] == [
        date(2021, 1, 31),
        date(2021, 2, 28),
        date(2020, 2, 29),
        date(2021, 4, 30),
    ]


# --- next_day ---


def test_next_day() -> None:
    # 2021-01-01 is a Friday
    df = daft.from_pydict({"dt": [date(2021, 1, 1), date(2021, 1, 1), date(2021, 1, 1)]})
    results = {}
    for dow in ["Mon", "Fri", "Sun"]:
        tmp = df.with_column("next_d", next_day(col("dt"), dow))
        results[dow] = tmp.to_pydict()["next_d"]
    assert results["Mon"] == [date(2021, 1, 4)] * 3  # next Mon
    assert results["Fri"] == [date(2021, 1, 8)] * 3  # next Fri (not same day)
    assert results["Sun"] == [date(2021, 1, 3)] * 3  # next Sun


# --- add_months ---


def test_add_months_basic() -> None:
    df = daft.from_pydict(
        {
            "d": [date(2021, 1, 15), date(2021, 6, 1), date(2020, 12, 31)],
            "n": [1, 6, 1],
        }
    )
    df = df.with_column("result", add_months(col("d"), col("n")))
    assert df.to_pydict()["result"] == [date(2021, 2, 15), date(2021, 12, 1), date(2021, 1, 31)]


def test_add_months_end_of_month_clamping() -> None:
    # Jan 31 + 1 month -> Feb 28 (non-leap)
    # Jan 31 + 1 month -> Feb 29 (leap year 2024)
    # Mar 31 - 1 month -> Feb 28
    df = daft.from_pydict(
        {
            "d": [date(2023, 1, 31), date(2024, 1, 31), date(2023, 3, 31)],
            "n": [1, 1, -1],
        }
    )
    df = df.with_column("result", add_months(col("d"), col("n")))
    assert df.to_pydict()["result"] == [date(2023, 2, 28), date(2024, 2, 29), date(2023, 2, 28)]


def test_add_months_negative_and_year_rollover() -> None:
    df = daft.from_pydict(
        {
            "d": [date(2021, 3, 15), date(2021, 1, 15)],
            "n": [-5, -1],
        }
    )
    df = df.with_column("result", add_months(col("d"), col("n")))
    assert df.to_pydict()["result"] == [date(2020, 10, 15), date(2020, 12, 15)]


def test_add_months_timestamp_input() -> None:
    df = daft.from_pydict({"ts": [datetime(2023, 1, 31, 12, 30)], "n": [1]})
    df = df.with_column("result", add_months(col("ts"), col("n")))
    assert df.schema()["result"].dtype == DataType.date()
    assert df.to_pydict()["result"] == [date(2023, 2, 28)]


def test_add_months_null_propagation() -> None:
    df = daft.from_pydict({"d": [date(2021, 1, 15), None, date(2021, 1, 15)], "n": [1, 1, None]})
    df = df.with_column("result", add_months(col("d"), col("n")))
    assert df.to_pydict()["result"] == [date(2021, 2, 15), None, None]


@pytest.mark.parametrize(
    "start, months, expected",
    [
        pytest.param(
            col("d"),
            lit(1),
            [date(2021, 2, 28), date(2020, 7, 15), date(2020, 1, 1), None],
            id="literal-months",
        ),
        pytest.param(
            lit(date(2021, 1, 31)),
            col("n"),
            [date(2021, 2, 28), date(2020, 11, 30), None, date(2022, 2, 28)],
            id="literal-date",
        ),
        pytest.param(
            col("ts"),
            lit(-1),
            [date(2020, 12, 31), date(2020, 5, 15), date(2019, 11, 1), None],
            id="timestamp-input-literal-months",
        ),
        pytest.param(
            col("d"),
            lit(None).cast(DataType.int32()),
            [None, None, None, None],
            id="null-literal",
        ),
    ],
)
def test_add_months_with_literal_args(start, months, expected) -> None:
    # Literal arguments must be broadcast to every row (issue #7712).
    df = daft.from_pydict(
        {
            "d": [date(2021, 1, 31), date(2020, 6, 15), date(2019, 12, 1), None],
            "ts": [datetime(2021, 1, 31, 12), datetime(2020, 6, 15, 12), datetime(2019, 12, 1, 12), None],
            "n": [1, -2, None, 13],
        }
    )
    result = df.select(add_months(start, months).alias("result")).to_pydict()
    assert result["result"] == expected


# --- months_between ---


def test_months_between_same_day_of_month() -> None:
    df = daft.from_pydict(
        {
            "a": [date(2021, 6, 15), date(2022, 1, 10)],
            "b": [date(2021, 1, 15), date(2021, 1, 10)],
        }
    )
    df = df.with_column("diff", months_between(col("a"), col("b")))
    assert df.to_pydict()["diff"] == [5.0, 12.0]


def test_months_between_both_last_day_of_month() -> None:
    # Last-day-to-last-day should yield an integer regardless of day count.
    df = daft.from_pydict(
        {
            "a": [date(2021, 2, 28), date(2024, 2, 29)],
            "b": [date(2021, 1, 31), date(2024, 1, 31)],
        }
    )
    df = df.with_column("diff", months_between(col("a"), col("b")))
    assert df.to_pydict()["diff"] == [1.0, 1.0]


def test_months_between_with_day_difference() -> None:
    # Pure date inputs: 4 months + (28-30)/31 = 3.93548387
    df = daft.from_pydict({"a": [date(1997, 2, 28)], "b": [date(1996, 10, 30)]})
    df = df.with_column("diff", months_between(col("a"), col("b")))
    result = df.to_pydict()["diff"][0]
    assert result == pytest.approx(3.93548387, abs=1e-8)


def test_months_between_spark_doc_example() -> None:
    # Spark docs: months_between('1997-02-28 10:30:00', '1996-10-30') = 3.94959677
    df = daft.from_pydict(
        {
            "a": [datetime(1997, 2, 28, 10, 30, 0)],
            "b": [datetime(1996, 10, 30, 0, 0, 0)],
        }
    )
    df = df.with_column("diff", months_between(col("a"), col("b")))
    result = df.to_pydict()["diff"][0]
    assert result == pytest.approx(3.94959677, abs=1e-8)


def test_months_between_same_day_ignores_time_of_day() -> None:
    # Same calendar day: the same-day fast path returns the integer month diff
    # regardless of any time-of-day component.
    df = daft.from_pydict(
        {
            "a": [datetime(2021, 6, 15, 12, 0)],
            "b": [datetime(2021, 6, 15, 0, 0)],
        }
    )
    df = df.with_column("diff", months_between(col("a"), col("b")))
    assert df.to_pydict()["diff"] == [0.0]


def test_months_between_clamping_off_by_one() -> None:
    # start + m_raw months clamps PAST end, so Spark counts only m_raw - 1
    # complete months. months_between(2021-02-15, 2020-12-30):
    #   shift_months(2020-12-30, 2) = 2021-02-28 (clamped) > 2021-02-15
    #   so months_diff_floor = 1, day_diff = 15 - 30 = -15
    #   result = 1 + (-15)/31 = 0.51612903
    df = daft.from_pydict({"a": [date(2021, 2, 15)], "b": [date(2020, 12, 30)]})
    df = df.with_column("diff", months_between(col("a"), col("b")))
    result = df.to_pydict()["diff"][0]
    assert result == pytest.approx(0.51612903, abs=1e-8)


def test_months_between_negative_clamping() -> None:
    # Mirror of the previous case in the negative direction.
    # months_between(2020-12-30, 2021-02-15):
    #   m_raw = -2; shift_months(2021-02-15, -2) = 2020-12-15 < 2020-12-30
    #   so months_diff_floor = -1, day_diff = 30 - 15 = 15
    #   result = -1 + 15/31 = -0.51612903
    df = daft.from_pydict({"a": [date(2020, 12, 30)], "b": [date(2021, 2, 15)]})
    df = df.with_column("diff", months_between(col("a"), col("b")))
    result = df.to_pydict()["diff"][0]
    assert result == pytest.approx(-0.51612903, abs=1e-8)


def test_months_between_negative() -> None:
    df = daft.from_pydict({"a": [date(2021, 1, 15)], "b": [date(2021, 6, 15)]})
    df = df.with_column("diff", months_between(col("a"), col("b")))
    assert df.to_pydict()["diff"] == [-5.0]


def test_months_between_null_propagation() -> None:
    df = daft.from_pydict({"a": [date(2021, 6, 15), None], "b": [None, date(2021, 1, 15)]})
    df = df.with_column("diff", months_between(col("a"), col("b")))
    assert df.to_pydict()["diff"] == [None, None]


def test_months_between_with_literal_args() -> None:
    # Literal arguments must be broadcast to every row (issue #7712).
    df = daft.from_pydict({"d": [date(2021, 1, 31), date(2020, 6, 15), date(2019, 12, 1), None]})

    # 24 + 30/31, 17 + 14/31, same day of month -> 11
    result = df.select(months_between(col("d"), lit(date(2019, 1, 1))).alias("diff")).to_pydict()["diff"]
    assert result[:3] == pytest.approx([24.96774194, 17.4516129, 11.0], abs=1e-8)
    assert result[3] is None

    result = df.select(months_between(lit(date(2019, 1, 1)), col("d")).alias("diff")).to_pydict()["diff"]
    assert result[:3] == pytest.approx([-24.96774194, -17.4516129, -11.0], abs=1e-8)
    assert result[3] is None

    result = df.select(months_between(col("d"), lit(None).cast(DataType.date())).alias("diff")).to_pydict()["diff"]
    assert result == [None, None, None, None]


# --- SQL integration ---


def test_date_construction_sql() -> None:
    df = daft.from_pydict({"y": [2021], "m": [1], "d": [15]})  # noqa: F841
    result = daft.sql("SELECT make_date(y, m, d) as dt FROM df").to_pydict()
    assert result["dt"] == [date(2021, 1, 15)]

    result = daft.sql("SELECT last_day(make_date(y, m, d)) as ld FROM df").to_pydict()
    assert result["ld"] == [date(2021, 1, 31)]

    result = daft.sql("SELECT next_day(make_date(y, m, d), 'Monday') as next_d FROM df").to_pydict()
    assert result["next_d"] == [date(2021, 1, 18)]


def test_add_months_months_between_sql() -> None:
    df = daft.from_pydict(  # noqa: F841
        {
            "start": [date(2023, 1, 31)],
            "end": [date(1997, 2, 28)],
            "ref": [date(1996, 10, 30)],
            "n": [1],
        }
    )
    add_result = daft.sql("SELECT add_months(start, n) as shifted FROM df").to_pydict()
    assert add_result["shifted"] == [date(2023, 2, 28)]

    between_result = daft.sql('SELECT months_between("end", ref) as diff FROM df').to_pydict()
    # Pure-date inputs: 4 + (28 - 30) / 31 = 3.93548387
    assert between_result["diff"][0] == pytest.approx(3.93548387, abs=1e-8)


def test_date_functions_sql_with_literal_args() -> None:
    # Literal arguments must be broadcast to every row (issue #7712).
    df = daft.from_pydict(  # noqa: F841
        {
            "y": [2021, 2020, 2019],
            "m": [1, 6, 12],
            "d": [date(2021, 1, 31), date(2020, 6, 15), date(2019, 12, 1)],
        }
    )
    result = daft.sql(
        """
        SELECT
            make_date(y, m, 1) AS md,
            make_timestamp(y, m, 1, 0, 0, 0.0) AS mts,
            add_months(d, 1) AS am,
            months_between(d, DATE '2019-01-01') AS mb
        FROM df
        """
    ).to_pydict()
    assert result["md"] == [date(2021, 1, 1), date(2020, 6, 1), date(2019, 12, 1)]
    assert result["mts"] == [datetime(2021, 1, 1), datetime(2020, 6, 1), datetime(2019, 12, 1)]
    assert result["am"] == [date(2021, 2, 28), date(2020, 7, 15), date(2020, 1, 1)]
    assert result["mb"] == pytest.approx([24.96774194, 17.4516129, 11.0], abs=1e-8)


# --- from_utc_timestamp / to_utc_timestamp / convert_timezone ---


def test_from_utc_timestamp_basic() -> None:
    # 2017-07-14 02:40 UTC -> 03:40 in Europe/London (BST = UTC+1 in July).
    df = daft.from_pydict({"ts": [datetime(2017, 7, 14, 2, 40)]})
    df = df.with_column("local", from_utc_timestamp(col("ts"), "Europe/London"))
    assert df.schema()["local"].dtype == DataType.timestamp("us")
    assert df.to_pydict()["local"] == [datetime(2017, 7, 14, 3, 40)]


def test_from_utc_timestamp_fixed_offset() -> None:
    df = daft.from_pydict({"ts": [datetime(2021, 1, 1, 0, 0)]})
    df = df.with_column("local", from_utc_timestamp(col("ts"), "+05:30"))
    assert df.to_pydict()["local"] == [datetime(2021, 1, 1, 5, 30)]


def test_from_utc_timestamp_tz_aware_input() -> None:
    # Input has a tz label; from_utc_timestamp still treats the i64 as UTC and shifts.
    ts_utc = datetime(2017, 7, 14, 2, 40, tzinfo=timezone.utc)
    df = daft.from_pydict({"ts": [ts_utc]})
    df = df.with_column("local", from_utc_timestamp(col("ts"), "Europe/London"))
    assert df.to_pydict()["local"] == [datetime(2017, 7, 14, 3, 40)]


def test_to_utc_timestamp_basic() -> None:
    # 2017-07-14 03:40 in Europe/London (BST) -> 02:40 UTC.
    df = daft.from_pydict({"ts": [datetime(2017, 7, 14, 3, 40)]})
    df = df.with_column("utc", to_utc_timestamp(col("ts"), "Europe/London"))
    assert df.schema()["utc"].dtype == DataType.timestamp("us")
    assert df.to_pydict()["utc"] == [datetime(2017, 7, 14, 2, 40)]


def test_to_utc_timestamp_dst_gap_raises() -> None:
    # US/Eastern spring-forward: 2021-03-14 02:30 doesn't exist (clocks jump 02:00 -> 03:00).
    # Documented contract is that nonexistent local times raise rather than silently resolve.
    df = daft.from_pydict({"ts": [datetime(2021, 3, 14, 2, 30)]})
    with pytest.raises(Exception, match="(?i)ambiguous|nonexistent|local"):
        df.with_column("utc", to_utc_timestamp(col("ts"), "America/New_York")).collect()


def test_utc_round_trip_identity() -> None:
    # from_utc_timestamp(to_utc_timestamp(ts, tz), tz) == ts for non-DST instants.
    df = daft.from_pydict({"ts": [datetime(2021, 6, 15, 14, 30)]})
    df = df.with_column(
        "round_trip", from_utc_timestamp(to_utc_timestamp(col("ts"), "America/New_York"), "America/New_York")
    )
    assert df.to_pydict()["round_trip"] == [datetime(2021, 6, 15, 14, 30)]


def test_utc_timestamp_null_propagation() -> None:
    df = daft.from_pydict({"ts": [datetime(2021, 1, 1), None]})
    df = df.with_column("from_utc", from_utc_timestamp(col("ts"), "UTC"))
    df = df.with_column("to_utc", to_utc_timestamp(col("ts"), "UTC"))
    result = df.to_pydict()
    assert result["from_utc"] == [datetime(2021, 1, 1), None]
    assert result["to_utc"] == [datetime(2021, 1, 1), None]


def test_utc_timestamp_invalid_tz_errors() -> None:
    df = daft.from_pydict({"ts": [datetime(2021, 1, 1)]})
    with pytest.raises(Exception, match="timezone"):
        df.with_column("bad", from_utc_timestamp(col("ts"), "Not/A/Zone")).collect()


def test_convert_timezone_spark_alias() -> None:
    # Source carries tz label; convert_timezone reverses Daft's argument order.
    df = daft.from_pydict({"ts": [datetime(2021, 1, 1, 12, 0, tzinfo=timezone.utc)]})
    df = df.with_column("ny", convert_timezone("America/New_York", col("ts")))
    # 12:00 UTC -> 07:00 EST on 2021-01-01.
    expected = datetime(2021, 1, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5)))
    assert df.to_pydict()["ny"] == [expected]


def test_utc_timestamp_sql() -> None:
    df = daft.from_pydict({"ts": [datetime(2017, 7, 14, 2, 40)]})  # noqa: F841
    from_result = daft.sql("SELECT from_utc_timestamp(ts, 'Europe/London') AS local FROM df").to_pydict()
    assert from_result["local"] == [datetime(2017, 7, 14, 3, 40)]

    to_result = daft.sql("SELECT to_utc_timestamp(ts, 'Europe/London') AS utc FROM df").to_pydict()
    # The naive wall-clock 02:40 interpreted in BST is 01:40 UTC.
    assert to_result["utc"] == [datetime(2017, 7, 14, 1, 40)]


def test_convert_timezone_sql() -> None:
    # Spark-style argument order: convert_timezone(target_tz, source_ts).
    # Source carries a UTC label; 12:00 UTC == 07:00 EST on 2021-01-01.
    df = daft.from_pydict({"ts": [datetime(2021, 1, 1, 12, 0, tzinfo=timezone.utc)]})  # noqa: F841
    result = daft.sql("SELECT convert_timezone('America/New_York', ts) AS ny FROM df").to_pydict()
    expected = datetime(2021, 1, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5)))
    assert result["ny"] == [expected]
