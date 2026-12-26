use std::{cell::OnceCell, sync::Arc};

use arrow::{
    array::{NullBufferBuilder, UInt64Builder},
    buffer::NullBuffer,
};
use common_error::{DaftError, DaftResult};
use daft_core::{
    array::ops::{GroupIndices, arrow::comparison::build_multi_array_is_equal},
    prelude::*,
};
use daft_dsl::{
    AggExpr, Expr, WindowBoundary, WindowExpr, WindowFrame,
    expr::bound_expr::{BoundAggExpr, BoundExpr, BoundWindowExpr},
};
use daft_groupby::IntoGroups;

use crate::{
    RecordBatch,
    ops::window_states::{WindowAggStateOps, create_window_agg_state},
};

impl RecordBatch {
    pub fn window_grouped_agg(
        &self,
        to_agg: &[BoundAggExpr],
        aliases: &[String],
        partition_by: &[BoundExpr],
    ) -> DaftResult<Self> {
        if partition_by.is_empty() {
            return Err(DaftError::ValueError(
                "Partition by cannot be empty for window aggregation".into(),
            ));
        }

        let agg_exprs = to_agg.to_vec();

        if let [agg_expr] = agg_exprs.as_slice()
            && matches!(
                agg_expr.as_ref(),
                AggExpr::MapGroups { .. } | AggExpr::AggFn { .. } | AggExpr::AggFnCombine { .. }
            )
        {
            return Err(DaftError::ValueError(
                "MapGroups and extension aggregations (AggFn) are not supported in window functions".into(),
            ));
        }

        let partitionby_table = self.eval_expression_list(partition_by)?;
        let (_, partitionvals_indices) = partitionby_table.make_groups()?;

        let mut row_to_partition_mapping = vec![0; self.len()];
        for (partition_idx, indices) in partitionvals_indices.iter().enumerate() {
            for &row_idx in indices {
                row_to_partition_mapping[row_idx as usize] = partition_idx;
            }
        }

        // Take fast path short circuit if there is only 1 partition
        let partition_idx_input = if partitionvals_indices.len() == 1 {
            None
        } else {
            Some(&partitionvals_indices)
        };

        let partitioned_cols = agg_exprs
            .iter()
            .map(|e| self.eval_agg_expression(e, partition_idx_input))
            .collect::<DaftResult<Vec<_>>>()?;

        // Instead of returning partitioned keys + aggregated columns like agg,
        // broadcast the aggregated values back to the original row indices
        let window_cols = partitioned_cols
            .into_iter()
            .zip(aliases)
            .map(|(agg_col, name)| {
                let take_indices = UInt64Array::from_vec(
                    "row_to_partition_mapping",
                    row_to_partition_mapping
                        .iter()
                        .map(|&idx| idx as u64)
                        .collect::<Vec<_>>(),
                );
                agg_col.rename(name).take(&take_indices)
            })
            .collect::<DaftResult<Vec<_>>>()?;

        let window_result = Self::from_nonempty_columns(window_cols)?;
        self.union(&window_result)
    }

    fn is_range_frame(start_boundary: &WindowBoundary, end_boundary: &WindowBoundary) -> bool {
        matches!(start_boundary, WindowBoundary::RangeOffset(_))
            || matches!(end_boundary, WindowBoundary::RangeOffset(_))
    }

    fn validate_range_frame_order_by(order_by: &[BoundExpr]) -> DaftResult<()> {
        if order_by.len() != 1 {
            return Err(DaftError::ValueError(
                "Range frame requires exactly one ORDER BY column, multiple columns are not supported".into(),
            ));
        }
        Ok(())
    }

    fn extract_row_offsets(
        start_boundary: &WindowBoundary,
        end_boundary: &WindowBoundary,
    ) -> (Option<i64>, Option<i64>) {
        let start = match start_boundary {
            WindowBoundary::Offset(offset) => Some(*offset),
            _ => None,
        };

        let end = match end_boundary {
            WindowBoundary::Offset(offset) => Some(*offset),
            _ => None,
        };

        (start, end)
    }

    // Helper method to calculate row-based frame boundaries
    fn calculate_row_frame_bounds(
        row_idx: usize,
        start_boundary: Option<i64>,
        end_boundary: Option<i64>,
        total_rows: usize,
    ) -> DaftResult<(usize, usize)> {
        let frame_start = match start_boundary {
            None => 0, // Unbounded preceding
            Some(offset) => row_idx
                .saturating_add_signed(offset as isize)
                .min(total_rows),
        };

        let frame_end = match end_boundary {
            None => total_rows, // Unbounded following
            Some(offset) => (row_idx + 1)
                .saturating_add_signed(offset as isize)
                .min(total_rows),
        };

        if frame_end < frame_start {
            return Err(DaftError::ValueError(
                "Negative frame size is not allowed".into(),
            ));
        }

        Ok((frame_start, frame_end))
    }

    // Helper method to calculate range-based frame boundaries
    #[allow(clippy::too_many_arguments)]
    fn calculate_range_frame_bounds(
        row_idx: usize,
        prev_frame_start: usize,
        prev_frame_end: usize,
        start_boundary: &WindowBoundary,
        end_boundary: &WindowBoundary,
        order_by_col: &Series,
        current_row_order_by: Series,
        descending: bool,
        total_rows: usize,
    ) -> DaftResult<(usize, usize)> {
        let frame_start = match start_boundary {
            WindowBoundary::UnboundedPreceding => 0, // Unbounded preceding
            WindowBoundary::Offset(offset) => row_idx
                .saturating_add_signed(*offset as isize)
                .min(total_rows),
            WindowBoundary::RangeOffset(offset) => {
                let lower_bound = (current_row_order_by.clone() + offset.clone().into())?;
                let cmp = |i: usize| -> bool {
                    if descending {
                        order_by_col
                            .slice(i, i + 1)
                            .unwrap()
                            .lte(&lower_bound)
                            .unwrap()
                            .get(0)
                            .unwrap_or(false)
                    } else {
                        order_by_col
                            .slice(i, i + 1)
                            .unwrap()
                            .gte(&lower_bound)
                            .unwrap()
                            .get(0)
                            .unwrap_or(false)
                    }
                };
                let mut idx = prev_frame_start;
                while idx < total_rows {
                    if cmp(idx) {
                        break;
                    }
                    idx += 1;
                }
                idx
            }
            WindowBoundary::UnboundedFollowing => {
                return Err(DaftError::ValueError(
                    "UNBOUNDED FOLLOWING is not valid as a starting frame boundary".into(),
                ));
            }
        };

        let frame_end = match end_boundary {
            WindowBoundary::UnboundedFollowing => total_rows, // Unbounded following
            WindowBoundary::Offset(offset) => {
                (row_idx + 1) // End is exclusive, hence +1
                    .saturating_add_signed(*offset as isize)
                    .min(total_rows)
            }
            WindowBoundary::RangeOffset(offset) => {
                let upper_bound = (current_row_order_by + offset.clone().into())?;
                let cmp = |i: usize| -> bool {
                    if descending {
                        order_by_col
                            .slice(i, i + 1)
                            .unwrap()
                            .lt(&upper_bound)
                            .unwrap()
                            .get(0)
                            .unwrap_or(false)
                    } else {
                        order_by_col
                            .slice(i, i + 1)
                            .unwrap()
                            .gt(&upper_bound)
                            .unwrap()
                            .get(0)
                            .unwrap_or(false)
                    }
                };
                let mut idx = prev_frame_end;
                while idx < total_rows {
                    if cmp(idx) {
                        break;
                    }
                    idx += 1;
                }
                idx
            }
            WindowBoundary::UnboundedPreceding => {
                return Err(DaftError::ValueError(
                    "UNBOUNDED PRECEDING is not valid as an ending frame boundary".into(),
                ));
            }
        };

        if frame_end < frame_start {
            return Err(DaftError::ValueError(
                "Negative frame size is not allowed".into(),
            ));
        }

        Ok((frame_start, frame_end))
    }

    // Helper to update incremental state
    fn update_incremental_state(
        prev_frame_start: &mut usize,
        prev_frame_end: &mut usize,
        frame_start: usize,
        frame_end: usize,
        agg_state: &mut Box<dyn WindowAggStateOps>,
    ) -> DaftResult<()> {
        // Remove values that left the window (values that were in the previous window but not in the current one)
        if frame_start > *prev_frame_start {
            agg_state.remove(*prev_frame_start, frame_start)?;
        }

        // Add new values that entered the window (values that are in the current window but weren't in the previous)
        if frame_end > *prev_frame_end {
            agg_state.add(*prev_frame_end, frame_end)?;
        }

        // Update previous boundaries for the next iteration
        *prev_frame_start = frame_start;
        *prev_frame_end = frame_end;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn window_agg_dynamic_frame_col(
        &self,
        name: &str,
        window_expr: &BoundWindowExpr,
        order_by: &[BoundExpr],
        descending: &[bool],
        min_periods: usize,
        dtype: &DataType,
        frame: &WindowFrame,
    ) -> DaftResult<Series> {
        let total_rows = self.len();

        if matches!(frame.start, WindowBoundary::UnboundedFollowing) {
            return Err(DaftError::ValueError(
                "UNBOUNDED FOLLOWING is not valid as a starting frame boundary".into(),
            ));
        }

        if matches!(frame.end, WindowBoundary::UnboundedPreceding) {
            return Err(DaftError::ValueError(
                "UNBOUNDED PRECEDING is not valid as an ending frame boundary".into(),
            ));
        }

        let child_exprs = window_expr
            .as_ref()
            .children()
            .into_iter()
            .map(BoundExpr::new_unchecked)
            .collect::<Vec<_>>();
        let sources = self.eval_expression_list(&child_exprs)?;
        match create_window_agg_state(&sources, window_expr, total_rows)? {
            Some(agg_state) => {
                if Self::is_range_frame(&frame.start, &frame.end) {
                    Self::validate_range_frame_order_by(order_by)?;
                    self.window_agg_range_incremental_col(
                        name,
                        &frame.start,
                        &frame.end,
                        &order_by[0],
                        descending[0],
                        min_periods,
                        total_rows,
                        agg_state,
                    )
                } else {
                    let (start, end) = Self::extract_row_offsets(&frame.start, &frame.end);
                    self.window_agg_rows_incremental_col(
                        name,
                        start,
                        end,
                        min_periods,
                        total_rows,
                        agg_state,
                    )
                }
            }
            None => {
                let agg_expr = match window_expr.as_ref() {
                    WindowExpr::Agg(agg) => BoundAggExpr::new_unchecked(agg.clone()),
                    _ => unreachable!("non-incremental fallback only handles Agg variants"),
                };
                if Self::is_range_frame(&frame.start, &frame.end) {
                    Self::validate_range_frame_order_by(order_by)?;
                    self.window_agg_range_col(
                        &agg_expr,
                        name,
                        dtype,
                        &frame.start,
                        &frame.end,
                        &order_by[0],
                        descending[0],
                        min_periods,
                        total_rows,
                    )
                } else {
                    let (start, end) = Self::extract_row_offsets(&frame.start, &frame.end);
                    self.window_agg_rows_col(
                        &agg_expr,
                        name,
                        dtype,
                        start,
                        end,
                        min_periods,
                        total_rows,
                    )
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn window_agg_rows_incremental_col(
        &self,
        name: &str,
        start_boundary: Option<i64>,
        end_boundary: Option<i64>,
        min_periods: usize,
        total_rows: usize,
        mut agg_state: Box<dyn WindowAggStateOps>,
    ) -> DaftResult<Series> {
        // Track previous window boundaries
        let mut prev_frame_start = 0;
        let mut prev_frame_end = 0;
        let mut null_builder = NullBufferBuilder::new(total_rows);

        for row_idx in 0..total_rows {
            // Calculate frame bounds for this row
            let (frame_start, frame_end) = Self::calculate_row_frame_bounds(
                row_idx,
                start_boundary,
                end_boundary,
                total_rows,
            )?;

            let frame_size = frame_end - frame_start;

            // Check min_periods requirement
            if frame_size >= min_periods {
                Self::update_incremental_state(
                    &mut prev_frame_start,
                    &mut prev_frame_end,
                    frame_start,
                    frame_end,
                    &mut agg_state,
                )?;
                null_builder.append_non_null();
            } else {
                null_builder.append_null();
            }

            // Evaluate current state to get the result for this row
            agg_state.evaluate()?;
        }

        let nulls = null_builder.finish();
        let agg_state = agg_state.build()?.rename(name);
        let nulls = NullBuffer::union(nulls.as_ref(), agg_state.nulls());

        // Build the final result series
        agg_state.with_nulls(nulls)
    }

    #[allow(clippy::too_many_arguments)]
    fn window_agg_rows_col(
        &self,
        agg_expr: &BoundAggExpr,
        name: &str,
        dtype: &DataType,
        start_boundary: Option<i64>,
        end_boundary: Option<i64>,
        min_periods: usize,
        total_rows: usize,
    ) -> DaftResult<Series> {
        let null_series = Series::full_null(name, dtype, 1);

        // Use the non-optimized implementation (recalculate for each row)
        let mut result_series: Vec<Series> = Vec::with_capacity(total_rows);

        for row_idx in 0..total_rows {
            // Calculate frame bounds for this row
            let (frame_start, frame_end) = Self::calculate_row_frame_bounds(
                row_idx,
                start_boundary,
                end_boundary,
                total_rows,
            )?;

            let frame_size = frame_end - frame_start;

            if frame_size < min_periods {
                // Add a null series for this row
                result_series.push(null_series.clone());
            } else {
                // Calculate aggregation for this frame
                let frame_data = self.slice(frame_start, frame_end)?;
                let agg_result = frame_data.eval_agg_expression(agg_expr, None)?;
                result_series.push(agg_result);
            }
        }

        let final_result_series = Series::concat(&result_series.iter().collect::<Vec<_>>())?;
        Ok(final_result_series.rename(name))
    }

    #[allow(clippy::too_many_arguments)]
    fn window_agg_range_incremental_col(
        &self,
        name: &str,
        start_boundary: &WindowBoundary,
        end_boundary: &WindowBoundary,
        order_by: &BoundExpr,
        descending: bool,
        min_periods: usize,
        total_rows: usize,
        mut agg_state: Box<dyn WindowAggStateOps>,
    ) -> DaftResult<Series> {
        // Use the optimized implementation with incremental state updates
        // Initialize the state for incremental aggregation
        let order_by_col = self.eval_expression(order_by)?;
        let mut null_builder = NullBufferBuilder::new(total_rows);

        // Track previous window boundaries
        let mut prev_frame_start = 0;
        let mut prev_frame_end = 0;

        // Make mutable copies for swapping if needed
        let mut start = start_boundary.clone();
        let mut end = end_boundary.clone();

        if descending
            && matches!(start, WindowBoundary::RangeOffset(_))
            && matches!(end, WindowBoundary::RangeOffset(_))
        {
            std::mem::swap(&mut start, &mut end);
        }

        for row_idx in 0..total_rows {
            let current_row_order_by = order_by_col.slice(row_idx, row_idx + 1)?;

            // Calculate frame bounds for this row using the provided boundaries
            let (frame_start, frame_end) = Self::calculate_range_frame_bounds(
                row_idx,
                prev_frame_start,
                prev_frame_end,
                &start,
                &end,
                &order_by_col,
                current_row_order_by,
                descending,
                total_rows,
            )?;

            let frame_size = frame_end - frame_start;

            // Check min_periods requirement
            if frame_size >= min_periods {
                Self::update_incremental_state(
                    &mut prev_frame_start,
                    &mut prev_frame_end,
                    frame_start,
                    frame_end,
                    &mut agg_state,
                )?;
                null_builder.append_non_null();
            } else {
                null_builder.append_null();
            }

            // Evaluate current state to get the result for this row
            agg_state.evaluate()?;
        }

        let nulls = null_builder.finish();
        let agg_state = agg_state.build()?.rename(name);
        let nulls = NullBuffer::union(nulls.as_ref(), agg_state.nulls());

        // Build the final result series
        agg_state.with_nulls(nulls)
    }

    #[allow(clippy::too_many_arguments)]
    fn window_agg_range_col(
        &self,
        agg_expr: &BoundAggExpr,
        name: &str,
        dtype: &DataType,
        start_boundary: &WindowBoundary,
        end_boundary: &WindowBoundary,
        order_by: &BoundExpr,
        descending: bool,
        min_periods: usize,
        total_rows: usize,
    ) -> DaftResult<Series> {
        let order_by_col = self.eval_expression(order_by)?;
        let null_series = Series::full_null(name, dtype, 1);

        // Use the non-optimized implementation (recalculate for each row)
        let mut result_series: Vec<Series> = Vec::with_capacity(total_rows);

        // Make mutable copies for swapping if needed
        let mut start = start_boundary.clone();
        let mut end = end_boundary.clone();

        if descending
            && matches!(start, WindowBoundary::RangeOffset(_))
            && matches!(end, WindowBoundary::RangeOffset(_))
        {
            std::mem::swap(&mut start, &mut end);
        }

        let mut prev_frame_start = 0;
        let mut prev_frame_end = 0;

        for row_idx in 0..total_rows {
            let current_row_order_by = order_by_col.slice(row_idx, row_idx + 1)?;

            // Calculate frame bounds for this row using the provided boundaries
            let (frame_start, frame_end) = Self::calculate_range_frame_bounds(
                row_idx,
                prev_frame_start,
                prev_frame_end,
                &start,
                &end,
                &order_by_col,
                current_row_order_by,
                descending,
                total_rows,
            )?;

            prev_frame_start = frame_start;
            prev_frame_end = frame_end;

            let frame_size = frame_end - frame_start;

            if frame_size < min_periods {
                // Add a null series for this row
                result_series.push(null_series.clone());
            } else {
                // Calculate aggregation for this frame
                let frame_data = self.slice(frame_start, frame_end)?;
                let agg_result = frame_data.eval_agg_expression(agg_expr, None)?;
                result_series.push(agg_result);
            }
        }

        let final_result_series = Series::concat(&result_series.iter().collect::<Vec<_>>())?;
        Ok(final_result_series.rename(name))
    }

    pub fn window_row_number_csr(name: &str, offsets: &[usize]) -> Series {
        let mut numbers = Vec::with_capacity(offsets.last().copied().unwrap_or(0));
        for &[start, end] in offsets.array_windows() {
            numbers.extend(1..=(end - start) as u64);
        }
        UInt64Array::from_vec(name, numbers).into_series()
    }

    pub fn window_rank_csr(
        name: &str,
        order_keys: &[Series],
        offsets: &[usize],
        dense: bool,
    ) -> DaftResult<Series> {
        let equal_flags = vec![true; order_keys.len()];
        let equal = build_multi_array_is_equal(order_keys, order_keys, &equal_flags, &equal_flags)?;
        let mut numbers = Vec::with_capacity(offsets.last().copied().unwrap_or(0));
        for &[start, end] in offsets.array_windows() {
            let mut rank = 1;
            for row in start..end {
                if row != start && !equal(row - 1, row) {
                    rank = if dense {
                        rank + 1
                    } else {
                        (row - start + 1) as u64
                    };
                }
                numbers.push(rank);
            }
        }
        Ok(UInt64Array::from_vec(name, numbers).into_series())
    }

    pub fn window_agg_csr(
        &self,
        name: &str,
        agg: &BoundAggExpr,
        offsets: &[usize],
        groups: &OnceCell<GroupIndices>,
        row_to_group: &OnceCell<UInt64Array>,
    ) -> DaftResult<Series> {
        let dtype = agg.as_ref().to_field(&self.schema)?.dtype;
        let multiple_groups = offsets.len() > 2;
        let aggregate = if multiple_groups
            && dtype.is_floating()
            && matches!(
                agg.as_ref(),
                AggExpr::Sum(_)
                    | AggExpr::Product(_)
                    | AggExpr::Min(_)
                    | AggExpr::Max(_)
                    | AggExpr::Mean(_)
                    | AggExpr::Stddev(..)
                    | AggExpr::Var(..)
                    | AggExpr::Skew(_)
            ) {
            // Grouped floating kernels can reassociate sums or compare NaNs differently.
            // Keep the original partition kernels and retain only their scalar results.
            let mut eval_error = None;
            let aggregate = daft_core::series::from_lit::series_from_literals_iter(
                offsets.array_windows().map(|&[start, end]| {
                    // Finish the exact-size iterator without evaluating more partitions on error.
                    Ok(if eval_error.is_some() {
                        Literal::Null
                    } else {
                        match self
                            .slice(start, end)
                            .and_then(|data| data.eval_agg_expression(agg, None))
                        {
                            Ok(value) => value.get_lit(0),
                            Err(error) => {
                                eval_error = Some(error);
                                Literal::Null
                            }
                        }
                    })
                }),
                Some(dtype),
            );
            if let Some(error) = eval_error {
                return Err(error);
            }
            aggregate?
        } else {
            let groups = multiple_groups.then(|| {
                groups.get_or_init(|| {
                    offsets
                        .array_windows()
                        .map(|&[start, end]| (start as u64..end as u64).collect())
                        .collect()
                })
            });
            self.eval_agg_expression(agg, groups)?
        };
        let result = if aggregate.len() == 1 {
            aggregate.broadcast(self.len())?
        } else {
            aggregate.take(row_to_group.get_or_init(|| {
                UInt64Array::from_values(
                    "row_to_group",
                    offsets
                        .array_windows()
                        .enumerate()
                        .flat_map(|(group, &[start, end])| {
                            std::iter::repeat_n(group as u64, end - start)
                        }),
                )
            }))?
        };
        Ok(result.rename(name))
    }

    pub fn window_offset_csr(
        &self,
        name: &str,
        expr: &BoundExpr,
        offset: isize,
        default: Option<&BoundExpr>,
        offsets: &[usize],
    ) -> DaftResult<Series> {
        let expr_col = self.eval_expression(expr)?;
        let expr_col = if expr_col.len() == self.len() {
            expr_col
        } else {
            expr_col.broadcast(self.len())?
        };
        if offset == 0 || self.is_empty() {
            return Ok(expr_col.rename(name));
        }

        let mut indices = UInt64Builder::with_capacity(self.len());
        for &[start, end] in offsets.array_windows() {
            for row in start..end {
                indices.append_option(
                    row.checked_add_signed(offset)
                        .filter(|source| (start..end).contains(source))
                        .map(|source| source as u64),
                );
            }
        }
        let indices = UInt64Array::from_arrow(
            Field::new("source_index", DataType::UInt64),
            Arc::new(indices.finish()),
        )?;
        let missing = indices.null_count();
        let defaults = default
            .filter(|_| missing > 0)
            .map(|default| {
                if missing == self.len() || matches!(default.as_ref(), Expr::Literal(_)) {
                    self.eval_expression(default)
                } else {
                    let missing_rows = indices.clone().into_series().is_null()?;
                    self.mask_filter(&missing_rows)?.eval_expression(default)
                }
            })
            .transpose()?;
        let Some(defaults) = defaults.filter(|values| values.data_type() != &DataType::Null) else {
            let shifted = expr_col.take(&indices)?;
            // Struct take propagates null indices to the parent when source validity exists.
            let shifted = if missing > 0
                && shifted.nulls().is_none()
                && matches!(expr_col.data_type().to_physical(), DataType::Struct(_))
            {
                shifted.with_nulls(indices.nulls().cloned())?
            } else {
                shifted
            };
            return Ok(shifted.rename(name));
        };

        let defaults = if defaults.data_type() == expr_col.data_type() {
            defaults
        } else {
            defaults.cast(expr_col.data_type())?
        };
        let defaults = if defaults.len() == missing || defaults.len() == 1 {
            defaults
        } else {
            defaults.broadcast(missing)?
        };
        if missing == self.len() {
            let defaults = if defaults.len() == missing {
                defaults
            } else {
                defaults.broadcast(missing)?
            };
            return Ok(defaults.rename(name));
        }

        // Use the same concat kernel as the original offset path, including extensions
        // with nested Arrow storage. Only missing indices select from the defaults.
        let source = Series::concat(&[&expr_col, &defaults])?;
        drop(expr_col);
        let default_stride = u64::from(defaults.len() != 1);
        drop(defaults);
        let mut next_default = self.len() as u64;
        let indices = UInt64Array::from_values(
            "source_or_default",
            indices.into_iter().map(|index| {
                index.unwrap_or_else(|| {
                    let index = next_default;
                    next_default += default_stride;
                    index
                })
            }),
        );
        Ok(source.take(&indices)?.rename(name))
    }

    pub fn window_row_number_col(&self, name: &str) -> DaftResult<Series> {
        let row_numbers: Vec<u64> = (1..=self.len() as u64).collect();
        Ok(UInt64Array::from_vec(name, row_numbers).into_series())
    }

    pub fn window_rank_col(
        &self,
        name: &str,
        order_by: &[BoundExpr],
        dense: bool,
    ) -> DaftResult<Series> {
        if self.is_empty() {
            // Empty partition case - no work needed
            return Ok(UInt64Array::from_vec(name, Vec::<u64>::new()).into_series());
        }

        // Get the order_by columns
        let order_by_table = self.eval_expression_list(order_by)?;

        // Create a comparator for checking equality between rows
        let order_by_cols: Vec<Series> = order_by_table
            .as_materialized_series()
            .into_iter()
            .cloned()
            .collect();
        let comparator: Box<dyn Fn(usize, usize) -> bool + Send + Sync> =
            build_multi_array_is_equal(
                order_by_cols.as_slice(),
                order_by_cols.as_slice(),
                &vec![true; order_by_cols.len()],
                &vec![true; order_by_cols.len()],
            )?;

        // Use iterator to generate rank numbers
        let rank_numbers: Vec<u64> = std::iter::once(1)
            .chain((1..self.len()).scan((1, 1), |(cur_rank, next_rank), i| {
                // Always increment next_rank for regular rank()
                if !dense {
                    *next_rank += 1;
                }

                // Check if the current row has the same values as the previous row
                let is_equal = comparator(i - 1, i);

                if !is_equal {
                    // Different value, update rank
                    if dense {
                        // For dense_rank, just increment by 1
                        *cur_rank += 1;
                    } else {
                        // For rank(), use the next_rank which accounts for ties
                        *cur_rank = *next_rank;
                    }
                }

                Some(*cur_rank)
            }))
            .collect();

        Ok(UInt64Array::from_vec(name, rank_numbers).into_series())
    }

    pub fn window_offset_col(
        &self,
        name: &str,
        expr: BoundExpr,
        offset: isize,
        default: Option<BoundExpr>,
    ) -> DaftResult<Series> {
        // Short-circuit if offset is 0 - just return the value itself
        if offset == 0 {
            let expr_col = self.eval_expression(&expr)?;
            return Ok(expr_col.rename(name));
        }

        let expr_col = self.eval_expression(&expr)?;
        let abs_offset = offset.unsigned_abs();

        let process_default = |default_opt: &Option<BoundExpr>,
                               target_type: &DataType,
                               slice_start: usize,
                               slice_end: usize,
                               target_length: usize|
         -> DaftResult<Series> {
            if let Some(default_expr) = default_opt {
                // Only evaluate on the slice we need for efficiency
                let default_slice = self.slice(slice_start, slice_end)?;
                let def_col = default_slice.eval_expression(default_expr)?;

                let def_col = if def_col.data_type() != target_type {
                    def_col.cast(target_type)?
                } else {
                    def_col
                };

                if def_col.len() != target_length {
                    def_col.broadcast(target_length)
                } else {
                    Ok(def_col)
                }
            } else {
                // Otherwise, create a column of nulls
                Ok(Series::full_null(
                    expr_col.name(),
                    target_type,
                    target_length,
                ))
            }
        };

        let result_col = if self.is_empty() || abs_offset >= self.len() {
            // Special case: empty array or offset exceeds array length
            process_default(&default, expr_col.data_type(), 0, self.len(), self.len())?
        } else if offset > 0 {
            // LEAD: shift values ahead by offset
            let source_values = expr_col.slice(abs_offset, self.len())?;
            let default_values = process_default(
                &default,
                expr_col.data_type(),
                self.len() - abs_offset,
                self.len(),
                abs_offset,
            )?;

            // Construct result by concatenating source and default values
            let cols = vec![&source_values, &default_values];
            Series::concat(&cols)?
        } else {
            // LAG: shift values back by offset
            let default_values =
                process_default(&default, expr_col.data_type(), 0, abs_offset, abs_offset)?;

            let source_values = expr_col.slice(0, self.len() - abs_offset)?;

            // Construct result by concatenating default and source values
            let cols = vec![&default_values, &source_values];
            Series::concat(&cols)?
        };

        Ok(result_col.rename(name))
    }
}

#[cfg(test)]
mod tests {
    use daft_dsl::unresolved_col;

    use super::*;

    #[test]
    fn csr_offset_matches_each_partition_at_signed_bounds() -> DaftResult<()> {
        let batch = RecordBatch::from_nonempty_columns(vec![
            Int64Array::from_iter(
                Field::new("x", DataType::Int64),
                [Some(10), None, Some(30), Some(40)].into_iter(),
            )
            .into_series(),
            Int64Array::from_slice("d", &[1, 2, 3, 4]).into_series(),
        ])?;
        let offsets = [0, 3, 4];
        let input = BoundExpr::try_new(unresolved_col("x"), &batch.schema)?;
        let default = BoundExpr::try_new(unresolved_col("d"), &batch.schema)?;
        for shift in [isize::MIN, -1, 0, 1, isize::MAX] {
            for default in [None, Some(&default)] {
                let expected = offsets
                    .array_windows()
                    .map(|&[start, end]| {
                        batch.slice(start, end)?.window_offset_col(
                            "out",
                            input.clone(),
                            shift,
                            default.cloned(),
                        )
                    })
                    .collect::<DaftResult<Vec<_>>>()?;
                let expected = Series::concat(&expected.iter().collect::<Vec<_>>())?;
                let actual = batch.window_offset_csr("out", &input, shift, default, &offsets)?;
                assert!(actual.i64()?.into_iter().eq(expected.i64()?));
            }
        }
        Ok(())
    }

    #[test]
    fn csr_aggregate_preserves_float_partition_kernel() -> DaftResult<()> {
        let values = vec![1.0, f64::NAN, 3.0, -0.0, 0.0, 1e30, 1.0, -1e30, 1.0];
        let batch = RecordBatch::from_nonempty_columns(vec![
            Float64Array::from_vec("x", values).into_series(),
        ])?;
        let offsets = [0, 3, 5, 9];
        let groups = OnceCell::new();
        let row_to_group = OnceCell::new();
        for agg in [
            AggExpr::Min(unresolved_col("x")),
            AggExpr::Max(unresolved_col("x")),
            AggExpr::Sum(unresolved_col("x")),
        ] {
            let agg = BoundAggExpr::try_new(agg, &batch.schema)?;
            let actual = batch.window_agg_csr("out", &agg, &offsets, &groups, &row_to_group)?;
            for &[start, end] in offsets.array_windows() {
                let expected = batch.slice(start, end)?.eval_agg_expression(&agg, None)?;
                for index in start..end {
                    assert_eq!(
                        actual.f64()?.get(index).map(f64::to_bits),
                        expected.f64()?.get(0).map(f64::to_bits)
                    );
                }
            }
        }
        assert!(groups.get().is_none());
        assert!(row_to_group.get().is_some());
        Ok(())
    }

    #[test]
    fn csr_float_aggregate_preserves_partition_error() -> DaftResult<()> {
        let batch = RecordBatch::from_nonempty_columns(vec![
            FixedSizeBinaryArray::from_iter("x", [Some(b"1"), Some(b"2")].into_iter(), 1)
                .into_series(),
        ])?;
        let agg = BoundAggExpr::try_new(
            AggExpr::Sum(unresolved_col("x").cast(&DataType::Float64)),
            &batch.schema,
        )?;
        let expected = batch
            .slice(0, 1)?
            .eval_agg_expression(&agg, None)
            .unwrap_err();
        let actual = batch
            .window_agg_csr("out", &agg, &[0, 1, 2], &OnceCell::new(), &OnceCell::new())
            .unwrap_err();
        assert_eq!(
            std::mem::discriminant(&actual),
            std::mem::discriminant(&expected)
        );
        assert_eq!(actual.to_string(), expected.to_string());
        Ok(())
    }
}
