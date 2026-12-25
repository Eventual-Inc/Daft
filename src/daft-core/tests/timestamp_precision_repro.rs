use std::sync::Arc;

use arrow::array::{
    ArrayRef, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use daft_core::{array::ops::DaftCompare, datatypes::BooleanArray, series::Series};
use daft_schema::prelude::{DataType, Field, TimeUnit};

#[test]
fn mixed_precision_timestamp_comparison() {
    let ms = timestamp(
        "ts",
        TimeUnit::Milliseconds,
        None,
        vec![Some(123), Some(-1), None],
    );
    let us = |value| timestamp("bound", TimeUnit::Microseconds, None, vec![Some(value)]);

    assert_eq!(
        values(ms.equal(&us(123_000)).unwrap()),
        [Some(true), Some(false), None]
    );
    let off_grid_equality = values(ms.equal(&us(123_001)).unwrap());
    let negative_boundary = values(ms.gt(&us(-1_001)).unwrap());
    let reversed_negative_boundary = values(us(-1_001).lt(&ms).unwrap());
    assert_eq!(
        (
            off_grid_equality,
            negative_boundary,
            reversed_negative_boundary
        ),
        (
            vec![Some(false), Some(false), None],
            vec![Some(true), Some(true), None],
            vec![Some(true), Some(true), None],
        ),
    );
}

fn timestamp(name: &str, unit: TimeUnit, timezone: Option<&str>, raw: Vec<Option<i64>>) -> Series {
    let array: ArrayRef = match unit {
        TimeUnit::Seconds => Arc::new(TimestampSecondArray::from(raw).with_timezone_opt(timezone)),
        TimeUnit::Milliseconds => {
            Arc::new(TimestampMillisecondArray::from(raw).with_timezone_opt(timezone))
        }
        TimeUnit::Microseconds => {
            Arc::new(TimestampMicrosecondArray::from(raw).with_timezone_opt(timezone))
        }
        TimeUnit::Nanoseconds => {
            Arc::new(TimestampNanosecondArray::from(raw).with_timezone_opt(timezone))
        }
    };
    Series::from_arrow(
        Field::new(name, DataType::Timestamp(unit, timezone.map(str::to_owned))),
        array,
    )
    .unwrap()
}

fn values(array: BooleanArray) -> Vec<Option<bool>> {
    array.into_iter().collect()
}

#[test]
fn mixed_precision_timestamp_extrema_and_nulls() {
    let coarse = timestamp(
        "coarse",
        TimeUnit::Seconds,
        None,
        vec![
            Some(i64::MIN),
            Some(i64::MAX),
            Some(-1),
            Some(1),
            None,
            None,
            Some(0),
        ],
    );
    let fine = timestamp(
        "fine",
        TimeUnit::Nanoseconds,
        None,
        vec![
            Some(i64::MIN),
            Some(i64::MAX),
            Some(-1_000_000_001),
            Some(1_000_000_000),
            None,
            Some(0),
            None,
        ],
    );
    let t = Some(true);
    let f = Some(false);
    assert_eq!(
        values(coarse.equal(&fine).unwrap()),
        [f, f, f, t, None, None, None]
    );
    assert_eq!(
        values(coarse.not_equal(&fine).unwrap()),
        [t, t, t, f, None, None, None]
    );
    assert_eq!(
        values(coarse.lt(&fine).unwrap()),
        [t, f, f, f, None, None, None]
    );
    assert_eq!(
        values(fine.gt(&coarse).unwrap()),
        [t, f, f, f, None, None, None]
    );
    assert_eq!(
        values(coarse.lte(&fine).unwrap()),
        [t, f, f, t, None, None, None]
    );
    assert_eq!(
        values(coarse.gt(&fine).unwrap()),
        [f, t, t, f, None, None, None]
    );
    assert_eq!(
        values(coarse.gte(&fine).unwrap()),
        [f, t, t, t, None, None, None]
    );
    assert_eq!(
        values(coarse.eq_null_safe(&fine).unwrap()),
        [f, f, f, t, t, f, f]
    );
}

#[test]
fn mixed_precision_timestamp_preserves_shape_and_name() {
    let scalar = timestamp("scalar", TimeUnit::Seconds, None, vec![Some(1)]);
    let empty = timestamp("empty", TimeUnit::Nanoseconds, None, vec![]);
    let non_scalar = timestamp("array", TimeUnit::Seconds, None, vec![Some(1), Some(2)]);

    let result = scalar.equal(&empty).unwrap();
    assert_eq!(result.name(), "scalar");
    assert!(result.is_empty());
    let result = empty.equal(&scalar).unwrap();
    assert_eq!(result.name(), "empty");
    assert!(result.is_empty());
    assert!(non_scalar.equal(&empty).is_err());

    let sliced = timestamp(
        "sliced",
        TimeUnit::Seconds,
        None,
        vec![Some(0), None, Some(1)],
    )
    .slice(1, 3)
    .unwrap();
    let null = timestamp("null", TimeUnit::Nanoseconds, None, vec![None]);
    assert_eq!(
        values(sliced.eq_null_safe(&null).unwrap()),
        [Some(true), Some(false)]
    );
}

#[test]
fn mixed_precision_timestamp_preserves_timezone_compatibility() {
    let naive = timestamp("naive", TimeUnit::Seconds, None, vec![Some(123)]);
    let utc = timestamp("utc", TimeUnit::Seconds, Some("UTC"), vec![Some(123)]);
    let aware = timestamp(
        "aware",
        TimeUnit::Milliseconds,
        Some("America/New_York"),
        vec![Some(123_000), Some(123_001)],
    );
    assert!(naive.equal(&aware).is_err());
    assert_eq!(
        values(utc.equal(&aware).unwrap()),
        [Some(true), Some(false)]
    );
}
