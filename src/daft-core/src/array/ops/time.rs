use std::sync::Arc;

use arrow::{
    array::ArrayRef,
    compute::{DatePart, date_part},
    datatypes::IntervalMonthDayNano,
    error::ArrowError,
    temporal_conversions,
};
use chrono::{
    DateTime, Duration, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, Offset,
    TimeZone,
};
use chrono_tz::{GapInfo, Tz};
use common_error::{DaftError, DaftResult};
use daft_schema::time_unit::{
    ParsedTimezone, datetime_to_timestamp, naive_datetime_to_timestamp, naive_local_to_timestamp,
    parse_timezone, timestamp_to_datetime, timestamp_to_naive_datetime, timestamp_to_naive_local,
};

use super::as_arrow::AsArrow;
use crate::{
    array::prelude::*,
    datatypes::{IntervalArray, prelude::*},
};

fn process_interval(interval: &str, timeunit: TimeUnit) -> DaftResult<i64> {
    let (count_str, unit) = interval.split_once(' ').ok_or_else(|| {
        DaftError::ValueError(format!(
            "Invalid interval string: {interval}. Expected format: <count> <unit>"
        ))
    })?;

    let count = count_str
        .parse::<i64>()
        .map_err(|e| DaftError::ValueError(format!("Invalid interval count: {e}")))?;

    let duration = match unit {
        "week" | "weeks" => Duration::weeks(count),
        "day" | "days" => Duration::days(count),
        "hour" | "hours" => Duration::hours(count),
        "minute" | "minutes" => Duration::minutes(count),
        "second" | "seconds" => Duration::seconds(count),
        "millisecond" | "milliseconds" => Duration::milliseconds(count),
        "microsecond" | "microseconds" => Duration::microseconds(count),
        "nanosecond" | "nanoseconds" => Duration::nanoseconds(count),
        _ => {
            return Err(DaftError::ValueError(format!(
                "Invalid interval unit: {unit}. Expected one of: week, day, hour, minute, second, millisecond, microsecond, nanosecond"
            )));
        }
    };

    match timeunit {
        TimeUnit::Seconds => Ok(duration.num_seconds()),
        TimeUnit::Milliseconds => Ok(duration.num_milliseconds()),
        TimeUnit::Microseconds => {
            duration
                .num_microseconds()
                .ok_or(DaftError::ValueError(format!(
                    "Interval is out of range for microseconds: {interval}"
                )))
        }
        TimeUnit::Nanoseconds => duration
            .num_nanoseconds()
            .ok_or(DaftError::ValueError(format!(
                "Interval is out of range for nanoseconds: {interval}"
            ))),
    }
}

fn try_timestamp_to_naive_datetime(ts: i64, tu: TimeUnit) -> DaftResult<NaiveDateTime> {
    (match tu {
        TimeUnit::Seconds => temporal_conversions::timestamp_s_to_datetime(ts),
        TimeUnit::Milliseconds => temporal_conversions::timestamp_ms_to_datetime(ts),
        TimeUnit::Microseconds => temporal_conversions::timestamp_us_to_datetime(ts),
        TimeUnit::Nanoseconds => temporal_conversions::timestamp_ns_to_datetime(ts),
    })
    .ok_or_else(|| DaftError::ValueError(format!("Timestamp {ts} is out of range for {tu}")))
}

fn floor_to_grid(ts: i64, origin: i64, duration: i64, tu: TimeUnit) -> DaftResult<i64> {
    let remainder = ts
        .checked_sub(origin)
        .and_then(|diff| diff.checked_rem(duration))
        .unwrap_or_else(|| ((i128::from(ts) - i128::from(origin)) % i128::from(duration)) as i64);
    remainder
        .checked_add(if remainder < 0 { duration } else { 0 })
        .and_then(|remainder| ts.checked_sub(remainder))
        .ok_or_else(|| DaftError::ValueError(format!("Truncation is out of range for {tu}")))
}

fn localize_truncated_datetime(
    local: NaiveDateTime,
    tz: Tz,
    input_offset: FixedOffset,
) -> DaftResult<DateTime<Tz>> {
    let localized = match tz.from_local_datetime(&local) {
        LocalResult::Ambiguous(_, latest) if latest.offset().fix() == input_offset => Some(latest),
        LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => Some(dt),
        LocalResult::None => GapInfo::new(&local, &tz).and_then(|gap| {
            // Both edges identify the transition instant, even for a bucket inside the gap.
            gap.end.or_else(|| {
                let (begin, previous_offset) = gap.begin?;
                Some(tz.from_utc_datetime(&begin.checked_sub_offset(previous_offset.fix())?))
            })
        }),
    };
    localized.ok_or_else(|| DaftError::ValueError(format!("Could not localize {local} in {tz}")))
}

impl DateArray {
    fn date_part_as_uint32(&self, part: DatePart) -> DaftResult<UInt32Array> {
        let date_array = self.to_arrow()?;
        let result = date_part(&*date_array, part)?;
        let result = arrow::compute::cast(&*result, &arrow::datatypes::DataType::UInt32)?;
        UInt32Array::from_arrow(Field::new(self.name(), DataType::UInt32), result)
    }

    pub fn day(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Day)
    }

    pub fn month(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Month)
    }

    pub fn quarter(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Quarter)
    }

    pub fn year(&self) -> DaftResult<Int32Array> {
        let date_array = self.to_arrow()?;
        let result = date_part(&*date_array, DatePart::Year)?;
        Int32Array::from_arrow(Field::new(self.name(), DataType::Int32), result)
    }

    pub fn day_of_week(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::DayOfWeekMonday0)
    }

    pub fn day_of_month(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Day)
    }

    pub fn day_of_year(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::DayOfYear)
    }

    pub fn week_of_year(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Week)
    }
}

impl TimestampArray {
    fn date_part_as_uint32(&self, part: DatePart) -> DaftResult<UInt32Array> {
        let ts_array = self.to_arrow()?;
        let result = date_part(&*ts_array, part)?;
        let result = arrow::compute::cast(&*result, &arrow::datatypes::DataType::UInt32)?;
        UInt32Array::from_arrow(Field::new(self.name(), DataType::UInt32), result)
    }

    pub fn date(&self) -> DaftResult<DateArray> {
        let DataType::Timestamp(timeunit, tz) = self.data_type() else {
            unreachable!("Timestamp array must have Timestamp datatype")
        };
        let physical = self.physical.as_arrow()?;
        let tu = *timeunit;
        let epoch_date = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let field = Field::new(self.name(), DataType::Int32);
        let date_physical = match tz {
            Some(tz) => {
                let tz_parsed = parse_timezone(tz)?;
                Int32Array::from_iter(
                    field,
                    physical.iter().map(|ts| {
                        ts.map(|ts| {
                            let local = timestamp_to_naive_local(ts, tu, &tz_parsed);
                            (local.date() - epoch_date).num_days() as i32
                        })
                    }),
                )
            }
            None => Int32Array::from_iter(
                field,
                physical.iter().map(|ts| {
                    ts.map(|ts| {
                        let naive = timestamp_to_naive_datetime(ts, tu);
                        (naive.date() - epoch_date).num_days() as i32
                    })
                }),
            ),
        };
        Ok(DateArray::new(
            Field::new(self.name(), DataType::Date),
            date_physical,
        ))
    }

    pub fn time(&self, timeunit_for_cast: &TimeUnit) -> DaftResult<TimeArray> {
        let DataType::Timestamp(timeunit, tz) = self.data_type() else {
            unreachable!("Timestamp array must have Timestamp datatype")
        };
        if !matches!(
            timeunit_for_cast,
            TimeUnit::Microseconds | TimeUnit::Nanoseconds
        ) {
            return Err(DaftError::ValueError(format!(
                "Only microseconds and nanoseconds time units are supported for the Time dtype, but got {timeunit_for_cast}"
            )));
        }
        let physical = self.physical.as_arrow()?;
        let field = Field::new(self.name(), DataType::Int64);
        let tz_parsed = tz.as_deref().map(parse_timezone).transpose()?;
        let time_physical = Int64Array::from_iter(
            field,
            physical.iter().map(|ts| {
                ts.map(|ts| {
                    let naive_time = match &tz_parsed {
                        Some(tz) => timestamp_to_naive_local(ts, *timeunit, tz).time(),
                        None => timestamp_to_naive_datetime(ts, *timeunit).time(),
                    };
                    let time_delta = naive_time - NaiveTime::from_hms_opt(0, 0, 0).unwrap();
                    match timeunit_for_cast {
                        TimeUnit::Microseconds => time_delta.num_microseconds().unwrap(),
                        TimeUnit::Nanoseconds => time_delta.num_nanoseconds().unwrap(),
                        _ => unreachable!("Only microseconds and nanoseconds time units are supported for the Time dtype, but got {timeunit_for_cast}"),
                    }
                })
            }),
        );
        Ok(TimeArray::new(
            Field::new(self.name(), DataType::Time(*timeunit_for_cast)),
            time_physical,
        ))
    }

    pub fn truncate(&self, interval: &str, relative_to: Option<i64>) -> DaftResult<Self> {
        let DataType::Timestamp(timeunit, tz) = self.data_type() else {
            unreachable!("Timestamp array must have Timestamp datatype")
        };
        let physical = self.physical.as_arrow()?;
        let duration = process_interval(interval, *timeunit)?;
        let tz_parsed = tz.as_deref().map(parse_timezone).transpose()?;
        let tu = *timeunit;

        let out: arrow::array::Int64Array = match tz_parsed {
            None => physical
                .try_unary(|ts| floor_to_grid(ts, relative_to.unwrap_or(0), duration, tu))?,
            Some(ParsedTimezone::Fixed(offset)) => {
                // A constant offset shifts the default grid origin and cancels with a relative origin.
                let offset_units = i64::from(offset.local_minus_utc()) * tu.to_scale_factor();
                let origin = relative_to.unwrap_or(-offset_units);
                physical.try_unary(|ts| floor_to_grid(ts, origin, duration, tu))?
            }
            Some(ParsedTimezone::Tz(tz)) => {
                let to_local = |ts| {
                    let utc = try_timestamp_to_naive_datetime(ts, tu)?;
                    let offset = tz.offset_from_utc_datetime(&utc).fix();
                    let local = utc.checked_add_offset(offset).ok_or_else(|| {
                        DaftError::ValueError(format!(
                            "Local time for {ts} is out of range in {tz}"
                        ))
                    })?;
                    Ok::<_, DaftError>((naive_datetime_to_timestamp(local, tu)?, offset))
                };
                let origin = match relative_to {
                    Some(rt) if self.physical.null_count() != physical.len() => to_local(rt)?.0,
                    _ => 0,
                };
                physical.try_unary(|ts| {
                    let (local, offset) = to_local(ts)?;
                    let truncated = floor_to_grid(local, origin, duration, tu)?;
                    if truncated == local {
                        return Ok(ts);
                    }
                    let local = try_timestamp_to_naive_datetime(truncated, tu)?;
                    datetime_to_timestamp(localize_truncated_datetime(local, tz, offset)?, tu)
                })?
            }
        };
        let physical =
            Int64Array::from_arrow(Field::new(self.name(), DataType::Int64), Arc::new(out))?;
        Ok(Self::new(
            Field::new(self.name(), self.data_type().clone()),
            physical,
        ))
    }

    pub fn convert_time_zone(
        &self,
        to_timezone: &str,
        from_timezone: Option<&str>,
    ) -> DaftResult<Self> {
        let DataType::Timestamp(time_unit, tz) = self.data_type() else {
            unreachable!("Timestamp array must have Timestamp datatype")
        };

        parse_timezone(to_timezone)?;
        if tz.is_some() {
            return Ok(Self::new(
                Field::new(
                    self.name(),
                    DataType::Timestamp(*time_unit, Some(to_timezone.to_string())),
                ),
                self.physical.clone(),
            ));
        }

        let Some(from_tz) = from_timezone else {
            return Err(DaftError::ValueError(
                "from_timezone must be provided for timestamps without a timezone".to_string(),
            ));
        };

        let physical = self.physical.as_arrow()?;
        let from_tz_parsed = parse_timezone(from_tz)?;

        let mut builder = arrow::array::Int64Builder::with_capacity(physical.len());
        for ts in physical {
            match ts {
                None => builder.append_null(),
                Some(ts_val) => {
                    let naive = timestamp_to_naive_datetime(ts_val, *time_unit);
                    let new_ts =
                        naive_local_to_timestamp(naive, *time_unit, &from_tz_parsed, from_tz)?;
                    builder.append_value(new_ts);
                }
            }
        }
        let physical = Int64Array::from_arrow(
            Field::new(self.name(), DataType::Int64),
            Arc::new(builder.finish()),
        )?;

        Ok(TimestampArray::new(
            Field::new(
                self.name(),
                DataType::Timestamp(*time_unit, Some(to_timezone.to_string())),
            ),
            physical,
        ))
    }

    pub fn replace_time_zone(&self, timezone: Option<&str>) -> DaftResult<Self> {
        let DataType::Timestamp(timeunit, tz) = self.data_type() else {
            unreachable!("Timestamp array must have Timestamp datatype")
        };

        if tz.as_deref() == timezone {
            return Ok(self.clone());
        }

        let physical = self.physical.as_arrow()?;
        let tz_in = tz.as_deref().map(parse_timezone).transpose()?;
        let tz_out = timezone.map(parse_timezone).transpose()?;

        let mut builder = arrow::array::Int64Builder::with_capacity(physical.len());
        for ts in physical {
            match ts {
                None => builder.append_null(),
                Some(ts_val) => {
                    let naive_local = match &tz_in {
                        Some(tz_in) => timestamp_to_naive_local(ts_val, *timeunit, tz_in),
                        None => timestamp_to_naive_datetime(ts_val, *timeunit),
                    };
                    let new_ts = match &tz_out {
                        Some(tz_out) => naive_local_to_timestamp(
                            naive_local,
                            *timeunit,
                            tz_out,
                            timezone.expect("timezone checked above"),
                        )?,
                        None => {
                            let datetime = naive_local.and_utc();
                            datetime_to_timestamp(datetime, *timeunit)?
                        }
                    };
                    builder.append_value(new_ts);
                }
            }
        }
        let physical = Int64Array::from_arrow(
            Field::new(self.name(), DataType::Int64),
            Arc::new(builder.finish()),
        )?;

        Ok(TimestampArray::new(
            Field::new(
                self.name(),
                DataType::Timestamp(*timeunit, timezone.map(|tz| tz.to_string())),
            ),
            physical,
        ))
    }

    pub fn add_interval(&self, interval: &IntervalArray) -> DaftResult<Self> {
        self.interval_op(interval, arrow::compute::kernels::numeric::add)
    }

    pub fn sub_interval(&self, interval: &IntervalArray) -> DaftResult<Self> {
        self.interval_op(interval, arrow::compute::kernels::numeric::sub)
    }

    fn interval_op(
        &self,
        interval: &IntervalArray,
        op: fn(&dyn arrow::array::Datum, &dyn arrow::array::Datum) -> Result<ArrayRef, ArrowError>,
    ) -> DaftResult<Self> {
        let ts_array = self.to_arrow()?;
        let interval_array = interval.to_arrow();
        let result = if interval_array.len() == 1 {
            let scalar = arrow::array::Scalar::new(interval_array);
            op(&ts_array, &scalar)?
        } else {
            op(&ts_array, &interval_array)?
        };
        Self::from_arrow(self.field.clone(), result)
    }

    pub fn day_of_month(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Day)
    }

    pub fn day_of_year(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::DayOfYear)
    }

    pub fn week_of_year(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Week)
    }

    pub fn unix_date(&self) -> DaftResult<UInt64Array> {
        const UNIX_EPOCH_DATE: NaiveDate = DateTime::UNIX_EPOCH.naive_utc().date();
        let DataType::Timestamp(tu, _tz) = self.data_type() else {
            unreachable!("TimestampArray must have Timestamp datatype")
        };
        let physical = self.physical.as_arrow()?;
        let date_arrow = physical.iter().map(|ts| {
            ts.map(|ts| {
                let datetime = timestamp_to_datetime(ts, *tu, &chrono::Utc);
                datetime
                    .date_naive()
                    .signed_duration_since(UNIX_EPOCH_DATE)
                    .num_days() as u64
            })
        });

        Ok(UInt64Array::from_iter(
            Field::new(self.name(), DataType::UInt64),
            date_arrow,
        ))
    }
}

impl IntervalArray {
    pub fn mul(&self, factor: &Int32Array) -> DaftResult<Self> {
        let intervals = self.to_arrow();
        let intervals = intervals
            .as_any()
            .downcast_ref::<arrow::array::IntervalMonthDayNanoArray>()
            .ok_or_else(|| {
                DaftError::TypeError("Failed to downcast to IntervalMonthDayNanoArray".to_string())
            })?;
        let factors = factor.as_arrow()?;
        let mul_op = |iv: IntervalMonthDayNano, f: i32| {
            IntervalMonthDayNano::new(iv.months * f, iv.days * f, iv.nanoseconds * i64::from(f))
        };
        let result: arrow::array::IntervalMonthDayNanoArray = if factors.len() == 1 {
            match factors.iter().next().unwrap() {
                Some(f) => intervals
                    .iter()
                    .map(|iv| iv.map(|iv| mul_op(iv, f)))
                    .collect(),
                None => std::iter::repeat_n(None, intervals.len()).collect(),
            }
        } else {
            intervals
                .iter()
                .zip(factors.iter())
                .map(|(iv, f)| match (iv, f) {
                    (Some(iv), Some(f)) => Some(mul_op(iv, f)),
                    _ => None,
                })
                .collect()
        };
        Self::from_arrow(self.field.clone(), Arc::new(result))
    }
}

impl TimeArray {
    fn date_part_as_uint32(&self, part: DatePart) -> DaftResult<UInt32Array> {
        let time_array = self.to_arrow()?;
        let result = date_part(&*time_array, part)?;
        let result = arrow::compute::cast(&*result, &arrow::datatypes::DataType::UInt32)?;
        UInt32Array::from_arrow(Field::new(self.name(), DataType::UInt32), result)
    }

    pub fn hour(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Hour)
    }

    pub fn minute(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Minute)
    }

    pub fn second(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Second)
    }

    pub fn millisecond(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Millisecond)
    }

    pub fn microsecond(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Microsecond)
    }

    pub fn nanosecond(&self) -> DaftResult<UInt32Array> {
        self.date_part_as_uint32(DatePart::Nanosecond)
    }
}

#[cfg(test)]
mod tests {
    use TimeUnit::{Microseconds, Milliseconds, Nanoseconds, Seconds};

    use super::*;

    fn timestamps(tu: TimeUnit, tz: Option<&str>, values: &[Option<i64>]) -> TimestampArray {
        TimestampArray::new(
            Field::new("ts", DataType::Timestamp(tu, tz.map(str::to_owned))),
            Int64Array::from_iter(Field::new("ts", DataType::Int64), values.iter().copied()),
        )
    }

    fn values(array: &TimestampArray) -> Vec<Option<i64>> {
        array.physical.as_arrow().unwrap().iter().collect()
    }

    #[test]
    fn truncate_dst_vectors() {
        #[rustfmt::skip]
        let cases = [
            ("Europe/Berlin", 1_585_468_800, "1 day", None, 1_585_436_400),
            ("Europe/Berlin", 1_603_616_400, "1 day", None, 1_603_576_800),
            ("Europe/Berlin", 1_590_998_400, "1 day", None, 1_590_962_400),
            ("Europe/Berlin", 1_585_445_400, "7 hours", None, 1_585_429_200),
            ("Europe/Berlin", 1_603_593_000, "7 hours", None, 1_603_569_600),
            ("Europe/Berlin", 1_603_585_800, "1 hour", None, 1_603_584_000),
            ("Europe/Berlin", 1_603_589_400, "1 hour", None, 1_603_587_600),
            ("Europe/Berlin", 1_603_593_000, "2 hours", None, 1_603_587_600),
            ("Europe/Berlin", 1_585_444_200, "2 hours", None, 1_585_443_600),
            ("Europe/Berlin", 1_585_444_200, "50 minutes", Some(1_585_436_400), 1_585_443_600),
            ("America/New_York", 1_583_676_000, "1 day", None, 1_583_643_600),
            ("America/New_York", 1_604_242_800, "1 day", None, 1_604_203_200),
            ("America/New_York", 1_583_656_200, "7 hours", None, 1_583_636_400),
            ("America/New_York", 1_604_223_000, "7 hours", None, 1_604_196_000),
            ("America/New_York", 1_583_848_800, "1 week", None, 1_583_384_400),
            ("America/New_York", 1_604_415_600, "1 week", None, 1_603_944_000),
            ("America/New_York", 1_583_658_000, "1 day", Some(1_583_060_400), 1_583_578_800),
            ("Australia/Lord_Howe", 1_601_766_000, "1 day", None, 1_601_731_800),
            ("Australia/Lord_Howe", 1_586_043_000, "1 day", None, 1_586_005_200),
            ("Australia/Lord_Howe", 1_601_740_800, "2 hours", None, 1_601_739_000),
            ("Australia/Lord_Howe", 1_601_739_300, "20 minutes", None, 1_601_739_000),
            ("Australia/Lord_Howe", 1_586_011_500, "30 minutes", None, 1_586_010_600),
            ("Australia/Lord_Howe", 1_586_013_300, "30 minutes", None, 1_586_012_400),
            ("America/Sao_Paulo", 1_541_332_800, "1 day", None, 1_541_300_400),
            ("America/Sao_Paulo", 1_550_370_600, "1 day", None, 1_550_282_400),
            ("America/Santiago", 1_599_397_200, "1 day", None, 1_599_364_800),
            ("America/Santiago", 1_586_057_400, "1 day", None, 1_585_969_200),
            ("America/Havana", 1_583_676_000, "1 day", None, 1_583_643_600),
            ("America/Havana", 1_604_205_000, "1 day", None, 1_604_203_200),
            ("America/Havana", 1_604_208_600, "1 day", None, 1_604_206_800),
            ("America/Havana", 1_604_242_800, "1 day", None, 1_604_206_800),
            ("Europe/Moscow", 1_414_272_600, "1 hour", None, 1_414_270_800),
            ("Europe/Moscow", 1_414_276_200, "1 hour", None, 1_414_274_400),
            ("Pacific/Apia", 1_325_275_200, "2 days", None, 1_325_239_200),
        ];
        let mut failures = Vec::new();
        for (tz, input, interval, relative_to, expected) in cases {
            let array = timestamps(TimeUnit::Seconds, Some(tz), &[Some(input)]);
            let actual = values(&array.truncate(interval, relative_to).unwrap());
            if actual != [Some(expected)] || expected > input {
                failures.push(format!(
                    "{tz}, {input}, {interval}, origin {relative_to:?}: expected {expected}, got {actual:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    }

    #[test]
    fn truncate_fixed_offsets() {
        for (tz, post_epoch, pre_epoch) in [
            ("UTC", 86_400, -86_400),
            ("+00:00", 86_400, -86_400),
            ("+05:30", 66_600, -19_800),
            ("-04:00", 14_400, -72_000),
        ] {
            let array = timestamps(TimeUnit::Seconds, Some(tz), &[Some(100_000), Some(-1)]);
            let default = values(&array.truncate("1 day", None).unwrap());
            let anchored = values(&array.truncate("1 day", Some(-10)).unwrap());
            assert_eq!(default, [Some(post_epoch), Some(pre_epoch)], "{tz}");
            assert_eq!(anchored, [Some(86_390), Some(-10)], "{tz}");
        }
    }

    #[test]
    fn truncate_dst_time_units_and_nulls() {
        let cases = [
            (None, None),
            (Some(1_585_468_800), Some(1_585_436_400)),
            (Some(1_603_616_400), Some(1_603_576_800)),
            (None, None),
            (Some(1_590_998_400), Some(1_590_962_400)),
        ];
        for tu in [Seconds, Milliseconds, Microseconds, Nanoseconds] {
            let scale = |s: Option<i64>| s.map(|s| s * tu.to_scale_factor());
            let input = cases.map(|(ts, _)| scale(ts));
            let array = timestamps(tu, Some("Europe/Berlin"), &input);
            let actual = values(&array.truncate("1 day", None).unwrap());
            assert_eq!(actual, cases.map(|(_, expected)| scale(expected)), "{tu}");
        }
    }

    #[test]
    fn truncate_ambiguous_boundaries() {
        let input = [Some(1_603_584_000), Some(1_603_587_600)];
        let array = timestamps(TimeUnit::Seconds, Some("Europe/Berlin"), &input);
        assert_eq!(values(&array.truncate("1 hour", None).unwrap()), input);
    }

    #[test]
    fn truncate_named_zone_out_of_range() {
        let chrono_max = chrono::NaiveDateTime::MAX.and_utc().timestamp();
        for (tu, ts, tz) in [
            (Seconds, i64::MAX, "Europe/Berlin"),
            (Seconds, i64::MIN, "Europe/Berlin"),
            (Seconds, chrono_max, "Europe/Berlin"),
            (Nanoseconds, i64::MAX, "Europe/Berlin"),
            (Nanoseconds, i64::MIN, "America/New_York"),
        ] {
            let nulls = timestamps(tu, Some(tz), &[None]);
            assert_eq!(values(&nulls.truncate("1 day", Some(ts)).unwrap()), [None]);
            let array = timestamps(tu, Some(tz), &[Some(ts)]);
            assert!(
                matches!(array.truncate("1 day", None), Err(DaftError::ValueError(_))),
                "{tu}, {ts}, {tz}"
            );
        }
    }

    #[test]
    fn truncate_large_relative_difference() {
        for tz in [None, Some("+05:30")] {
            let array = timestamps(TimeUnit::Seconds, tz, &[Some(i64::MAX)]);
            let actual = values(&array.truncate("1 minute", Some(-10)).unwrap());
            assert_eq!(actual, [Some(i64::MAX - 17)], "{tz:?}");
        }
    }
}
