use std::sync::Arc;

use common_error::DaftResult;
use daft_core::prelude::Schema;
use daft_stats::{ColumnRangeStatistics, TableStatistics};
use indexmap::IndexMap;
use parquet::{
    basic::{ColumnOrder, SortOrder},
    file::statistics::Statistics,
    schema::types::ColumnDescriptor,
};

use super::column_range::parquet_statistics_to_column_range_statistics;

/// Convert arrow-rs RowGroupMetaData to TableStatistics.
///
/// `column_orders` is `FileMetaData.column_orders`, used to drop min/max that
/// are not valid for pruning.
pub fn row_group_metadata_to_table_stats(
    metadata: &parquet::file::metadata::RowGroupMetaData,
    column_orders: Option<&[ColumnOrder]>,
    schema: &Schema,
) -> DaftResult<TableStatistics> {
    // Create a map from {field_name: (statistics, column_descriptor)} for easy access
    let mut parquet_column_metadata: IndexMap<&str, _> = metadata
        .columns()
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let top_level_column_name = col
                .column_descr()
                .path()
                .parts()
                .first()
                .expect("Parquet schema should have at least one entry in path");
            let order = column_orders.and_then(|orders| orders.get(i));
            let stats = col
                .statistics()
                .filter(|stats| min_max_usable(stats, col.column_descr(), order));
            (top_level_column_name.as_str(), (stats, col.column_descr()))
        })
        .collect();

    // Iterate through the schema and construct ColumnRangeStatistics per field
    let columns = schema
        .into_iter()
        .map(|field| {
            Ok(if ColumnRangeStatistics::supports_dtype(&field.dtype) {
                parquet_column_metadata
                    .swap_remove(field.name.as_ref())
                    .and_then(|(stats_opt, col_descr)| {
                        stats_opt.and_then(|stats| {
                            parquet_statistics_to_column_range_statistics(
                                stats,
                                col_descr,
                                &field.dtype,
                            )
                            .ok()
                        })
                    })
                    .unwrap_or(ColumnRangeStatistics::Missing)
            } else {
                ColumnRangeStatistics::Missing
            })
        })
        .collect::<DaftResult<_>>()?;

    Ok(TableStatistics::new(columns, Arc::new(schema.clone())))
}

/// Whether a column chunk's min/max may be used for pruning.
///
/// - parquet.thrift: if a reader does not support the column order of a
///   column, it must ignore that column's `min_value`/`max_value`.
/// - The deprecated `min`/`max` fields were written with signed comparison,
///   so they are only valid for columns whose sort order is signed.
fn min_max_usable(
    stats: &Statistics,
    col_descr: &ColumnDescriptor,
    order: Option<&ColumnOrder>,
) -> bool {
    if !matches!(
        order,
        None | Some(ColumnOrder::TYPE_DEFINED_ORDER(_) | ColumnOrder::UNDEFINED)
    ) {
        return false;
    }
    !(stats.is_min_max_deprecated() && col_descr.sort_order() != SortOrder::SIGNED)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use daft_core::prelude::{DataType, Field, Schema};
    use daft_stats::ColumnRangeStatistics;
    use parquet::{
        basic::{ColumnOrder, LogicalType, SortOrder, Type as PhysicalType},
        data_type::ByteArray,
        file::{
            metadata::{ColumnChunkMetaData, RowGroupMetaData},
            statistics::Statistics,
        },
        schema::types::{SchemaDescriptor, Type as SchemaType},
    };

    use super::row_group_metadata_to_table_stats;

    /// One row group with an INT32 column `i` (min 0, max 99) and a STRING
    /// column `s` (min "a", max "z"); `deprecated` stores the stats in the
    /// deprecated `min`/`max` fields.
    fn row_group(deprecated: bool) -> RowGroupMetaData {
        let schema = SchemaType::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    SchemaType::primitive_type_builder("i", PhysicalType::INT32)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    SchemaType::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
                        .with_logical_type(Some(LogicalType::String))
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap();
        let descr = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        RowGroupMetaData::builder(descr.clone())
            .set_num_rows(100)
            .set_column_metadata(vec![
                ColumnChunkMetaData::builder(descr.column(0))
                    .set_statistics(Statistics::int32(Some(0), Some(99), None, None, deprecated))
                    .build()
                    .unwrap(),
                ColumnChunkMetaData::builder(descr.column(1))
                    .set_statistics(Statistics::byte_array(
                        Some(ByteArray::from("a")),
                        Some(ByteArray::from("z")),
                        None,
                        None,
                        deprecated,
                    ))
                    .build()
                    .unwrap(),
            ])
            .build()
            .unwrap()
    }

    fn daft_schema() -> Schema {
        Schema::new(vec![
            Field::new("i", DataType::Int32),
            Field::new("s", DataType::Utf8),
        ])
    }

    fn is_missing(stats: &ColumnRangeStatistics) -> bool {
        matches!(stats, ColumnRangeStatistics::Missing)
    }

    #[test]
    fn uses_stats_with_type_defined_order() {
        let orders = [
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
        ];
        for column_orders in [None, Some(&orders[..])] {
            let stats =
                row_group_metadata_to_table_stats(&row_group(false), column_orders, &daft_schema())
                    .unwrap();
            assert!(!is_missing(&stats[0]));
            assert!(!is_missing(&stats[1]));
        }
    }

    #[test]
    fn ignores_stats_with_unsupported_column_order() {
        // parquet.thrift: a reader must ignore min/max of a column whose
        // column order it does not support.
        let orders = [
            ColumnOrder::UNKNOWN,
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
        ];
        let stats =
            row_group_metadata_to_table_stats(&row_group(false), Some(&orders), &daft_schema())
                .unwrap();
        assert!(is_missing(&stats[0]));
        assert!(!is_missing(&stats[1]));
    }

    #[test]
    fn ignores_deprecated_stats_for_unsigned_sort_order() {
        // The deprecated min/max fields use signed comparison, so they are not
        // valid for strings.
        let stats =
            row_group_metadata_to_table_stats(&row_group(true), None, &daft_schema()).unwrap();
        assert!(!is_missing(&stats[0]));
        assert!(is_missing(&stats[1]));
    }
}
