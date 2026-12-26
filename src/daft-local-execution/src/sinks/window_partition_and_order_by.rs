use std::{cell::OnceCell, sync::Arc};

use common_error::{DaftError, DaftResult};
use common_metrics::ops::NodeType;
use daft_core::{array::ops::GroupIndices, prelude::*};
use daft_dsl::{
    WindowExpr,
    expr::bound_expr::{BoundAggExpr, BoundExpr, BoundWindowExpr},
};
use daft_micropartition::MicroPartition;
use daft_recordbatch::RecordBatch;
use itertools::Itertools;
use tracing::{Span, instrument};

use super::{
    blocking_sink::{
        BlockingSink, BlockingSinkFinalizeResult, BlockingSinkOutput, BlockingSinkSinkResult,
    },
    window_base::{CsrPartitions, WindowBaseState, WindowSinkParams, partition_and_sort_csr},
};
use crate::{
    ExecutionTaskSpawner,
    pipeline::{InputId, NodeName},
};

struct WindowPartitionAndOrderByParams {
    window_exprs: Vec<BoundWindowExpr>,
    aliases: Vec<String>,
    partition_by: Vec<BoundExpr>,
    order_by: Vec<BoundExpr>,
    descending: Vec<bool>,
    nulls_first: Vec<bool>,
    original_schema: SchemaRef,
}

impl WindowPartitionAndOrderByParams {
    fn finish_bucket(
        &self,
        batches: Vec<RecordBatch>,
        needs_rank: bool,
    ) -> DaftResult<RecordBatch> {
        if self.partition_by.is_empty() {
            return Err(DaftError::ValueError(
                "Partition by cannot be empty for window functions".into(),
            ));
        }

        let CsrPartitions {
            data,
            rank_keys,
            offsets,
        } = partition_and_sort_csr(
            batches,
            &self.partition_by,
            &self.order_by,
            &self.descending,
            &self.nulls_first,
            needs_rank,
        )?;
        if data.is_empty() {
            return Ok(RecordBatch::empty(Some(self.original_schema.clone())));
        }

        let groups = OnceCell::<GroupIndices>::new();
        let row_to_group = OnceCell::<UInt64Array>::new();
        let mut new_cols = Vec::with_capacity(self.window_exprs.len());
        for (expr, name) in self.window_exprs.iter().zip(&self.aliases) {
            let column = match expr.as_ref() {
                WindowExpr::Agg(agg) => data.window_agg_csr(
                    name,
                    &BoundAggExpr::new_unchecked(agg.clone()),
                    &offsets,
                    &groups,
                    &row_to_group,
                ),
                WindowExpr::RowNumber => Ok(RecordBatch::window_row_number_csr(name, &offsets)),
                WindowExpr::Rank | WindowExpr::DenseRank => RecordBatch::window_rank_csr(
                    name,
                    &rank_keys,
                    &offsets,
                    matches!(expr.as_ref(), WindowExpr::DenseRank),
                ),
                WindowExpr::Offset {
                    input,
                    offset,
                    default,
                } => data.window_offset_csr(
                    name,
                    &BoundExpr::new_unchecked(input.clone()),
                    *offset,
                    default.clone().map(BoundExpr::new_unchecked).as_ref(),
                    &offsets,
                ),
                WindowExpr::FirstValue(_, _) | WindowExpr::LastValue(_, _) => {
                    unreachable!(
                        "first_value/last_value require a frame and cannot appear in a partition+order_by-only window"
                    )
                }
            }?;
            new_cols.push(column);
        }

        if new_cols.is_empty() {
            Ok(data)
        } else {
            data.union(&RecordBatch::from_nonempty_columns(new_cols)?)
        }
    }
}

impl WindowSinkParams for WindowPartitionAndOrderByParams {
    fn original_schema(&self) -> &SchemaRef {
        &self.original_schema
    }

    fn partition_by(&self) -> &[BoundExpr] {
        &self.partition_by
    }

    fn name(&self) -> &'static str {
        "WindowPartitionAndOrderBy"
    }
}

pub struct WindowPartitionAndOrderBySink {
    window_partition_and_order_by_params: Arc<WindowPartitionAndOrderByParams>,
}

impl WindowPartitionAndOrderBySink {
    pub fn new(
        window_exprs: &[BoundWindowExpr],
        aliases: &[String],
        partition_by: &[BoundExpr],
        order_by: &[BoundExpr],
        descending: &[bool],
        nulls_first: &[bool],
        schema: &SchemaRef,
    ) -> DaftResult<Self> {
        Ok(Self {
            window_partition_and_order_by_params: Arc::new(WindowPartitionAndOrderByParams {
                window_exprs: window_exprs.to_vec(),
                aliases: aliases.to_vec(),
                partition_by: partition_by.to_vec(),
                order_by: order_by.to_vec(),
                descending: descending.to_vec(),
                nulls_first: nulls_first.to_vec(),
                original_schema: schema.clone(),
            }),
        })
    }

    fn num_partitions(&self) -> usize {
        self.max_concurrency()
    }
}

impl BlockingSink for WindowPartitionAndOrderBySink {
    type State = WindowBaseState;

    #[instrument(skip_all, name = "WindowPartitionAndOrderBySink::sink")]
    fn sink(
        &self,
        input: MicroPartition,
        mut state: Self::State,
        _runtime_stats: Arc<Self::Stats>,
        spawner: &ExecutionTaskSpawner,
    ) -> BlockingSinkSinkResult<Self> {
        let params = self.window_partition_and_order_by_params.clone();
        let sink_name = params.name().to_string();
        spawner
            .spawn(
                async move {
                    state.push(input, params.partition_by(), &sink_name)?;
                    Ok(state)
                },
                Span::current(),
            )
            .into()
    }

    #[instrument(skip_all, name = "WindowPartitionAndOrderBySink::finalize")]
    fn finalize(
        &self,
        states: Vec<Self::State>,
        spawner: &ExecutionTaskSpawner,
    ) -> BlockingSinkFinalizeResult {
        let params = self.window_partition_and_order_by_params.clone();
        let num_partitions = self.num_partitions();
        let needs_rank = params
            .window_exprs
            .iter()
            .any(|expr| matches!(expr.as_ref(), WindowExpr::Rank | WindowExpr::DenseRank));

        spawner
            .spawn(
                async move {
                    let mut state_iters = states
                        .into_iter()
                        .map(|mut state| state.finalize(params.name()).into_iter())
                        .collect::<Vec<_>>();

                    let mut per_partition_tasks = tokio::task::JoinSet::new();

                    for _partition_idx in 0..num_partitions {
                        let all_partitions: Vec<RecordBatch> = state_iters
                            .iter_mut()
                            .filter_map(|state| state.next().flatten())
                            .flat_map(|state| state.partitions)
                            .filter(|batch| !batch.is_empty())
                            .collect();

                        if all_partitions.is_empty() {
                            continue;
                        }

                        let params = params.clone();
                        per_partition_tasks
                            .spawn(async move { params.finish_bucket(all_partitions, needs_rank) });
                    }

                    let results = per_partition_tasks
                        .join_all()
                        .await
                        .into_iter()
                        .collect::<DaftResult<Vec<_>>>()?;

                    if results.is_empty() {
                        let empty_result =
                            MicroPartition::empty(Some(params.original_schema.clone()));
                        return Ok(BlockingSinkOutput::Partitions(vec![empty_result]));
                    }

                    let final_result = MicroPartition::new_loaded(
                        params.original_schema.clone(),
                        results.into(),
                        None,
                    );
                    Ok(BlockingSinkOutput::Partitions(vec![final_result]))
                },
                Span::current(),
            )
            .into()
    }

    fn name(&self) -> NodeName {
        "WindowPartitionAndOrderBy".into()
    }

    fn op_type(&self) -> NodeType {
        NodeType::Window
    }

    fn multiline_display(&self) -> Vec<String> {
        let mut display = vec![];
        display.push(format!(
            "WindowPartitionAndOrderBy: {}",
            self.window_partition_and_order_by_params
                .window_exprs
                .iter()
                .map(|e| e.to_string())
                .join(", ")
        ));
        display.push(format!(
            "Partition by: {}",
            self.window_partition_and_order_by_params
                .partition_by
                .iter()
                .map(|e| e.to_string())
                .join(", ")
        ));
        display.push(format!(
            "Order by: {}",
            self.window_partition_and_order_by_params
                .order_by
                .iter()
                .zip(self.window_partition_and_order_by_params.descending.iter())
                .zip(self.window_partition_and_order_by_params.nulls_first.iter())
                .map(|((e, d), n)| format!(
                    "{} {} {}",
                    e,
                    if *d { "desc" } else { "asc" },
                    if *n { "nulls first" } else { "nulls last" }
                ))
                .join(", ")
        ));
        display
    }

    fn make_state(&self, _input_id: InputId) -> DaftResult<Self::State> {
        WindowBaseState::make_base_state(self.num_partitions())
    }
}
