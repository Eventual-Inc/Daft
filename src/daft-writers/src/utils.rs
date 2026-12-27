use std::path::{Path, PathBuf};

use arrow_schema::ArrowError;
use chrono::FixedOffset;
use chrono_tz::Tz;
use common_error::{DaftError, DaftResult};
use daft_io::{SourceType, utils::ObjectPath};
use daft_recordbatch::RecordBatch;

/// Parsed Arrow timestamp timezone supporting both IANA timezone names and fixed UTC offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimestampTimezone {
    Tz(Tz),
    Fixed(FixedOffset),
}

/// Parses a fixed UTC offset in Arrow's supported formats (`[+-]HH:MM`, `[+-]HHMM`, or `[+-]HH`).
fn parse_fixed_offset(tz: &str) -> Option<FixedOffset> {
    let bytes = tz.as_bytes();
    let [h1, h2, m1, m2] = match bytes {
        [b'+' | b'-', h1, h2, b':', m1, m2] => [*h1, *h2, *m1, *m2],
        [b'+' | b'-', h1, h2, m1, m2] => [*h1, *h2, *m1, *m2],
        [b'+' | b'-', h1, h2] => [*h1, *h2, b'0', b'0'],
        _ => return None,
    };
    if !h1.is_ascii_digit() || !h2.is_ascii_digit() || !m1.is_ascii_digit() || !m2.is_ascii_digit()
    {
        return None;
    }

    let hours = i32::from((h1 - b'0') * 10 + (h2 - b'0'));
    let minutes = i32::from((m1 - b'0') * 10 + (m2 - b'0'));
    if hours >= 24 || minutes >= 60 {
        return None;
    }

    let secs = hours * 3600 + minutes * 60;
    match bytes[0] {
        b'+' => FixedOffset::east_opt(secs),
        b'-' => FixedOffset::west_opt(secs),
        _ => None,
    }
}

/// Parses an Arrow timestamp timezone string as either an IANA timezone or a fixed UTC offset.
pub(crate) fn parse_timestamp_timezone(tz: &str) -> Result<TimestampTimezone, ArrowError> {
    if let Ok(parsed) = tz.parse::<Tz>() {
        Ok(TimestampTimezone::Tz(parsed))
    } else if let Some(offset) = parse_fixed_offset(tz) {
        Ok(TimestampTimezone::Fixed(offset))
    } else {
        Err(ArrowError::ComputeError(format!("Invalid timezone: {tz}")))
    }
}

/// The default value used by Hive for null partition values.
const DEFAULT_PARTITION_VALUE: &str = "__HIVE_DEFAULT_PARTITION__";

/// Helper function to build the filename for the output file.
pub(crate) fn build_filename(
    source_type: &SourceType,
    root_dir: &str,
    partition_values: Option<&RecordBatch>,
    file_idx: usize,
    suffix: &str,
) -> DaftResult<PathBuf> {
    let partition_path = get_partition_path(partition_values)?;
    let filename = generate_filename(file_idx, suffix);

    match source_type {
        SourceType::File => build_local_file_path(root_dir, partition_path, filename),
        source if source.supports_native_writer() => {
            build_object_path(root_dir, partition_path, filename)
        }
        _ => Err(DaftError::ValueError(format!(
            "Unsupported source type: {:?}",
            source_type
        ))),
    }
}

/// Helper function to build the filename for the output file, treating `path` as the
/// exact target file path (no partition dir, no UUID).
pub(crate) fn build_filename_single(source_type: &SourceType, path: &str) -> DaftResult<PathBuf> {
    match source_type {
        SourceType::File => {
            let stripped = daft_io::strip_file_uri_to_path(path).unwrap_or(path);
            Ok(PathBuf::from(stripped))
        }
        source if source.supports_native_writer() => {
            let ObjectPath { bucket, key, .. } = daft_io::utils::parse_object_url(path)?;
            Ok(PathBuf::from(format!("{}/{}", bucket, key)))
        }
        _ => Err(DaftError::ValueError(format!(
            "Unsupported source type: {:?}",
            source_type
        ))),
    }
}

/// Helper function to get the partition path from the record batch.
fn get_partition_path(partition_values: Option<&RecordBatch>) -> DaftResult<PathBuf> {
    match partition_values {
        Some(partition_values) => Ok(record_batch_to_partition_path(partition_values, None)?),
        None => Ok(PathBuf::new()),
    }
}

/// Converts a single-row RecordBatch to a Hive-style partition path.
///
/// This method creates a PathBuf representation of partition values in the format
/// `/key1=value1/key2=value2...` where keys are URL-encoded column names and
/// values are URL-encoded partition values.
///
/// # Arguments
///
/// * `partition_null_fallback` - Optional value to use for null partition values.
///   If not provided, uses the Hive default `__HIVE_DEFAULT_PARTITION__`.
///
/// # Returns
///
/// * `Ok(PathBuf)` - The partition path if successful
/// * `Err(DaftError)` - If the RecordBatch has more than one row, or if we fail to downcast the partition values to UTF-8 strings.
fn record_batch_to_partition_path(
    record_batch: &RecordBatch,
    partition_null_fallback: Option<&str>,
) -> DaftResult<PathBuf> {
    if record_batch.len() != 1 {
        return Err(DaftError::InternalError(
            "Only single row RecordBatches can be converted to partition strings".to_string(),
        ));
    }
    let default_partition = if let Some(partition_null_fallback) = partition_null_fallback {
        urlencoding::encode(partition_null_fallback)
    } else {
        DEFAULT_PARTITION_VALUE.into()
    };
    let partition_path = record_batch
        .columns()
        .iter()
        .map(|col| {
            let key = urlencoding::encode(col.name());
            if col.is_valid(0) {
                let value = col.str_value(0)?;
                Ok(format!("{}={}", key, urlencoding::encode(&value)))
            } else {
                Ok(format!("{}={}", key, default_partition))
            }
        })
        .collect::<DaftResult<PathBuf>>()?;
    Ok(partition_path)
}

// Helper function to generate a filename.
fn generate_filename(file_idx: usize, suffix: &str) -> String {
    format!("{}-{}.{}", uuid::Uuid::new_v4(), file_idx, suffix)
}

/// Helper function to build the path to a local file.
fn build_local_file_path(
    root_dir: &str,
    partition_path: PathBuf,
    filename: String,
) -> DaftResult<PathBuf> {
    let root_dir = Path::new(daft_io::strip_file_uri_to_path(root_dir).unwrap_or(root_dir));
    let dir = root_dir.join(partition_path);
    Ok(dir.join(filename))
}

/// Helper function to build the path to an object url. The pattern of object url is `{bucket}/{key}`. TODO consider include the scheme in the return value
fn build_object_path(
    root_dir: &str,
    partition_path: PathBuf,
    filename: String,
) -> DaftResult<PathBuf> {
    let ObjectPath {
        scheme: _scheme,
        bucket,
        key,
    } = daft_io::utils::parse_object_url(root_dir)?;
    let key = Path::new(&key).join(partition_path).join(filename);
    Ok(PathBuf::from(format!("{}/{}", bucket, key.display())))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::create_array;
    use common_error::{DaftError, DaftResult};
    use daft_core::{
        prelude::{DataType, Field},
        series::Series,
    };
    use daft_recordbatch::RecordBatch;

    use crate::utils::{build_object_path, record_batch_to_partition_path};

    #[test]
    fn test_record_batch_to_partition_string() -> DaftResult<()> {
        let year_series = Series::from_arrow(
            Arc::new(Field::new("year", DataType::Utf8)),
            create_array!(LargeUtf8, ["2023"]),
        )?;
        let month_series = Series::from_arrow(
            Arc::new(Field::new("month", DataType::Utf8)),
            create_array!(LargeUtf8, ["1"]),
        )?;
        // Include a column with a null value.
        let day_series = Series::from_arrow(
            Arc::new(Field::new("day", DataType::Utf8)),
            create_array!(LargeUtf8, [None::<&str>]),
        )?;
        // Include a column with a name that needs to be URL-encoded.
        let date_series = Series::from_arrow(
            Arc::new(Field::new("today's date", DataType::Utf8)),
            create_array!(LargeUtf8, ["2025/04/29"]),
        )?;
        let batch = RecordBatch::from_nonempty_columns(vec![
            year_series,
            month_series,
            day_series,
            date_series,
        ])?;
        let partition_path = record_batch_to_partition_path(&batch, None)?;
        assert_eq!(
            partition_path,
            std::path::PathBuf::from("year=2023")
                .join("month=1")
                .join("day=__HIVE_DEFAULT_PARTITION__")
                .join("today%27s%20date=2025%2F04%2F29")
        );
        // Test with a fallback value that includes spaces.
        let partition_path =
            record_batch_to_partition_path(&batch, Some("unconventional fallback"))?;
        assert_eq!(
            partition_path,
            std::path::PathBuf::from("year=2023")
                .join("month=1")
                .join("day=unconventional%20fallback")
                .join("today%27s%20date=2025%2F04%2F29")
        );
        Ok(())
    }

    #[test]
    fn test_record_batch_to_partition_string_multi_row_error() -> DaftResult<()> {
        let year_series = Series::from_arrow(
            Arc::new(Field::new("year", DataType::Utf8)),
            create_array!(LargeUtf8, ["2023", "2024"]),
        )?;
        let month_series = Series::from_arrow(
            Arc::new(Field::new("month", DataType::Utf8)),
            create_array!(LargeUtf8, ["1", "2"]),
        )?;
        let batch = RecordBatch::from_nonempty_columns(vec![year_series, month_series])?;

        let result = record_batch_to_partition_path(&batch, None);
        assert!(result.is_err());
        assert!(matches!(
            result.as_ref().unwrap_err(),
            DaftError::InternalError(_)
        ));
        assert_eq!(
            result.as_ref().unwrap_err().to_string(),
            "DaftError::InternalError Only single row RecordBatches can be converted to partition strings"
        );
        Ok(())
    }

    #[test]
    fn test_build_object_path_preserves_port() -> DaftResult<()> {
        use std::path::PathBuf;

        // Regression guard: a port-bearing authority (e.g. an HDFS name node)
        // must keep its port with the bucket and never leak it into the key,
        // which previously produced an invalid path like `localhost/:9000/...`.
        let path = build_object_path(
            "hdfs://localhost:9000/tmp/out",
            PathBuf::new(),
            "file.parquet".to_string(),
        )?;
        assert_eq!(path, PathBuf::from("localhost:9000/tmp/out/file.parquet"));

        // With a partition path.
        let path = build_object_path(
            "hdfs://localhost:9000/tmp/out",
            PathBuf::from("year=2023"),
            "file.parquet".to_string(),
        )?;
        assert_eq!(
            path,
            PathBuf::from("localhost:9000/tmp/out/year=2023/file.parquet")
        );

        // Port-less authority (e.g. S3) is unaffected.
        let path = build_object_path(
            "s3://bucket/prefix",
            PathBuf::new(),
            "file.parquet".to_string(),
        )?;
        assert_eq!(path, PathBuf::from("bucket/prefix/file.parquet"));

        Ok(())
    }

    #[test]
    fn test_parse_timestamp_timezone() {
        use chrono::FixedOffset;
        use chrono_tz::Tz;

        use crate::utils::{TimestampTimezone, parse_timestamp_timezone};

        assert_eq!(
            parse_timestamp_timezone("UTC").unwrap(),
            TimestampTimezone::Tz(Tz::UTC)
        );
        assert_eq!(
            parse_timestamp_timezone("Asia/Kolkata").unwrap(),
            TimestampTimezone::Tz(Tz::Asia__Kolkata)
        );
        assert_eq!(
            parse_timestamp_timezone("America/New_York").unwrap(),
            TimestampTimezone::Tz(Tz::America__New_York)
        );
        assert_eq!(
            parse_timestamp_timezone("Etc/GMT+5").unwrap(),
            TimestampTimezone::Tz(Tz::Etc__GMTPlus5)
        );

        let fixed_cases = [
            ("+05:30", 5 * 3600 + 30 * 60),
            ("-04:00", -4 * 3600),
            ("-03:30", -(3 * 3600 + 30 * 60)),
            ("-00:30", -30 * 60),
            ("+00:00", 0),
            ("-00:00", 0),
            ("+23:59", 23 * 3600 + 59 * 60),
            ("-23:59", -(23 * 3600 + 59 * 60)),
            ("+0530", 5 * 3600 + 30 * 60),
            ("-0400", -4 * 3600),
            ("+05", 5 * 3600),
            ("-04", -4 * 3600),
        ];
        for (input, expected_secs) in fixed_cases {
            assert_eq!(
                parse_timestamp_timezone(input).unwrap(),
                TimestampTimezone::Fixed(FixedOffset::east_opt(expected_secs).unwrap()),
                "input={input}"
            );
        }

        for invalid in [
            "",
            "America/New_Yrok",
            "+24:00",
            "-24:00",
            "+05:60",
            "+05:99",
            "+5:30",
            "05:30",
            "+05:30:00",
            "+05:30abc",
            "+",
            "−04:00",
        ] {
            let err = parse_timestamp_timezone(invalid).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("Compute error: Invalid timezone: {invalid}"),
                "invalid={invalid:?}"
            );
        }
    }
}
