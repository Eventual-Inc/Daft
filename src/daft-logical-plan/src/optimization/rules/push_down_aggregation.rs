use std::{collections::HashSet, sync::Arc};

use common_error::{DaftError, DaftResult};
use common_treenode::{Transformed, TreeNode};
use daft_algebra::boolean::split_conjunction;
use daft_core::{count_mode::CountMode, prelude::Schema};
use daft_dsl::{AggExpr, Expr, ExprRef};

use crate::{
    LogicalPlan, logical_plan::Aggregate, optimization::rules::OptimizerRule,
    source_info::SourceInfo,
};

/// Optimization rules for pushing Aggregation further into the logical plan.
#[derive(Default, Debug)]
pub struct PushDownAggregation {
    strict_pushdown: bool,
}

impl PushDownAggregation {
    pub fn new(strict_pushdown: bool) -> Self {
        Self { strict_pushdown }
    }
}

impl OptimizerRule for PushDownAggregation {
    fn try_optimize(&self, plan: Arc<LogicalPlan>) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
        plan.transform(|node| {
            if let LogicalPlan::Aggregate(Aggregate {
                input,
                aggregations,
                groupby,
                ..
            }) = node.as_ref()
            {
                if groupby.is_empty()
                    && aggregations.len() == 1
                    && let Some(count_mode) = is_count_expr(&aggregations[0])
                {
                    // Only handle global aggregation with no GROUP BY and a single aggregation expression
                    match input.as_ref() {
                        LogicalPlan::Source(source) => {
                            match source.source_info.as_ref() {
                                // Determine if aggregation can be pushed down based on data source type
                                SourceInfo::InMemory(_)
                                | SourceInfo::PlaceHolder(_)
                                | SourceInfo::GlobScan(_) => Ok(Transformed::no(node.clone())),
                                SourceInfo::Physical(external_info) => {
                                    let scan_op = external_info.scan_state.get_scan_op().0.clone();

                                    let pushdowns = &external_info.pushdowns;
                                    if !scan_op.supports_count_pushdown()
                                        || !is_count_mode_supported(count_mode)
                                        || pushdowns.limit.is_some()
                                    {
                                        return Ok(Transformed::no(node.clone()));
                                    }
                                    // When the filter rule has already negotiated the source
                                    // filters, use its result without mutating the connector.
                                    let mut count_pushdowns = pushdowns.clone();
                                    let all_filters_pushed = match &pushdowns.filters {
                                        None => true,
                                        Some(_) if !self.strict_pushdown => false,
                                        Some(predicate) if pushdowns.pushed_filters.is_some() => {
                                            previously_pushed_filters_are_complete(
                                                predicate,
                                                pushdowns.pushed_filters.as_deref(),
                                                scan_op.as_pushdown_filter().is_some(),
                                            )
                                        }
                                        Some(predicate) => {
                                            scan_op.as_pushdown_filter().is_some_and(|connector| {
                                                let predicates = split_conjunction(predicate);
                                                let (pushed, residual) =
                                                    connector.push_filters(&predicates);
                                                let fully_pushed = negotiated_filters_are_complete(
                                                    &predicates,
                                                    &pushed,
                                                    &residual,
                                                );
                                                if fully_pushed {
                                                    count_pushdowns = count_pushdowns
                                                        .with_pushed_filters(Some(predicates));
                                                }
                                                fully_pushed
                                            })
                                        }
                                    };
                                    if all_filters_pushed {
                                        // Create new pushdown info with count aggregation
                                        let new_pushdowns = count_pushdowns
                                            .with_aggregation(Some(aggregations[0].clone()));

                                        let field = aggregations[0].to_field(&input.schema())?;
                                        let new_schema = Arc::new(Schema::new(vec![field]));

                                        let new_external_info =
                                            external_info.with_pushdowns(new_pushdowns);
                                        let mut new_source_node = source.clone().with_source_info(
                                            SourceInfo::Physical(new_external_info).into(),
                                        );
                                        new_source_node.output_schema = new_schema;
                                        let new_source =
                                            LogicalPlan::Source(new_source_node).into();
                                        // Scan operators may produce partial counts over multiple scan tasks (e.g., distributed parquet reads), so we still need to sum them.
                                        let new_aggregate = Aggregate::try_new(
                                            new_source,
                                            vec![Arc::new(Expr::Agg(AggExpr::Sum(count_expr(
                                                &aggregations[0],
                                            )?)))],
                                            groupby.clone(),
                                        )?
                                        .into();
                                        Ok(Transformed::yes(new_aggregate))
                                    } else {
                                        Ok(Transformed::no(node.clone()))
                                    }
                                }
                            }
                        }
                        // Input is not a Source node, cannot push down aggregation
                        _ => Ok(Transformed::no(node.clone())),
                    }
                } else {
                    Ok(Transformed::no(node))
                }
            } else {
                Ok(Transformed::no(node))
            }
        })
    }
}

fn all_conjuncts_covered(predicates: &[ExprRef], pushed_filters: &[ExprRef]) -> bool {
    let pushed = pushed_filters
        .iter()
        .flat_map(split_conjunction)
        .collect::<HashSet<_>>();
    predicates
        .iter()
        .flat_map(split_conjunction)
        .all(|predicate| pushed.contains(&predicate))
}

fn negotiated_filters_are_complete(
    predicates: &[ExprRef],
    pushed_filters: &[ExprRef],
    residual: &[ExprRef],
) -> bool {
    residual.is_empty() && all_conjuncts_covered(predicates, pushed_filters)
}

fn previously_pushed_filters_are_complete(
    predicate: &ExprRef,
    pushed_filters: Option<&[ExprRef]>,
    has_pushdown_filter: bool,
) -> bool {
    has_pushdown_filter
        && pushed_filters
            .is_some_and(|pushed| all_conjuncts_covered(&split_conjunction(predicate), pushed))
}

// Check if expression is count aggregation
fn is_count_expr(expr: &ExprRef) -> Option<&CountMode> {
    match expr.as_ref() {
        Expr::Agg(AggExpr::Count(_, count_mode)) => Some(count_mode),
        _ => None,
    }
}

fn count_expr(expr: &ExprRef) -> DaftResult<ExprRef> {
    match expr.as_ref() {
        Expr::Agg(AggExpr::Count(expr, _)) => Ok(expr.clone()),
        _ => Err(DaftError::InternalError(
            "Tried to get count expression from non-count expression".to_string(),
        )),
    }
}

// Check if the count mode is supported for pushdown
// Currently only CountMode::All is fully supported
fn is_count_mode_supported(count_mode: &CountMode) -> bool {
    matches!(count_mode, CountMode::All)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_error::DaftResult;
    use daft_algebra::boolean::split_conjunction;
    use daft_core::prelude::*;
    use daft_dsl::{AggExpr, Expr, lit, resolved_col, unresolved_col};
    use daft_scan::Pushdowns;

    use super::{
        all_conjuncts_covered, negotiated_filters_are_complete,
        previously_pushed_filters_are_complete,
    };
    use crate::{
        LogicalPlan,
        optimization::{
            optimizer::{RuleBatch, RuleExecutionStrategy},
            rules::PushDownAggregation,
            test::assert_optimized_plan_with_rules_eq,
        },
        test::{
            dummy_scan_node, dummy_scan_node_with_pushdowns, dummy_scan_operator_for_aggregation,
        },
    };

    #[test]
    fn count_pushdown_requires_every_filter_conjunct_to_be_pushed() {
        let first = resolved_col("a").lt(lit(10));
        let second = resolved_col("a").gt(lit(0));
        let predicates = split_conjunction(&first.clone().and(second.clone()));

        assert!(!all_conjuncts_covered(&predicates, &[]));
        assert!(!all_conjuncts_covered(
            &predicates,
            std::slice::from_ref(&first)
        ));
        assert!(all_conjuncts_covered(&predicates, &predicates));

        // Pushed filters without a pushdown connector must not be trusted.
        assert!(!previously_pushed_filters_are_complete(
            &first.clone().and(second.clone()),
            Some(&predicates),
            false,
        ));
        assert!(!previously_pushed_filters_are_complete(
            &first.and(second),
            Some(&[]),
            true,
        ));
    }

    #[test]
    fn count_pushdown_requires_complete_connector_acknowledgement() {
        let first = resolved_col("a").lt(lit(10));
        let second = resolved_col("a").gt(lit(0));
        let predicates = vec![first.clone(), second.clone()];

        assert!(!negotiated_filters_are_complete(&predicates, &[], &[]));
        assert!(!negotiated_filters_are_complete(
            &predicates,
            std::slice::from_ref(&first),
            &[]
        ));
        assert!(!negotiated_filters_are_complete(
            &predicates,
            &predicates,
            std::slice::from_ref(&second)
        ));
        assert!(negotiated_filters_are_complete(
            &predicates,
            &predicates,
            &[]
        ));
    }

    fn assert_optimized_plan_eq(
        plan: Arc<LogicalPlan>,
        expected: Arc<LogicalPlan>,
    ) -> DaftResult<()> {
        assert_optimized_plan_with_rules_eq(
            plan,
            expected,
            vec![RuleBatch::new(
                vec![Box::new(PushDownAggregation::new(true))],
                RuleExecutionStrategy::Once,
            )],
        )
    }

    #[test]
    fn agg_count_all() -> DaftResult<()> {
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);

        let plan = dummy_scan_node(scan_op.clone())
            .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
            .build();

        let expected = dummy_scan_node_with_pushdowns(
            scan_op,
            Pushdowns::default().with_aggregation(Some(Arc::new(Expr::Agg(AggExpr::Count(
                resolved_col("a"),
                CountMode::All,
            ))))),
        )
        .aggregate(vec![unresolved_col("a").sum()], vec![])?
        .build();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_valid() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );

        let plan = dummy_scan_node(scan_op)
            .aggregate(vec![unresolved_col("a").count(CountMode::Valid)], vec![])?
            .build();

        let expected = plan.clone();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_nul() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );

        let plan = dummy_scan_node(scan_op)
            .aggregate(vec![unresolved_col("a").count(CountMode::Null)], vec![])?
            .build();

        let expected = plan.clone();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_add_group() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );

        let plan = dummy_scan_node(scan_op)
            .aggregate(
                vec![unresolved_col("a").count(CountMode::Null)],
                vec![unresolved_col("b")],
            )?
            .build();

        let expected = plan.clone();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_add_filter() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );

        let plan = dummy_scan_node(scan_op)
            .filter(resolved_col("a").lt(lit(2)))?
            .aggregate(vec![unresolved_col("*").count(CountMode::Null)], vec![])?
            .build();

        let expected = plan.clone();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_add_select() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );

        let plan = dummy_scan_node(scan_op)
            .select(vec![resolved_col("a")])?
            .aggregate(vec![unresolved_col("a").count(CountMode::Null)], vec![])?
            .build();

        let expected = plan.clone();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_all_with_pushable_filter_strict() -> DaftResult<()> {
        // Filter is pushable by DummyScanOperator, strict pushdown should allow count pushdown
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);

        let pushable_filter = resolved_col("a").lt(lit(2));
        let plan = dummy_scan_node_with_pushdowns(
            scan_op.clone(),
            Pushdowns::default().with_filters(Some(pushable_filter.clone())),
        )
        .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
        .build();

        let expected = dummy_scan_node_with_pushdowns(
            scan_op,
            Pushdowns::default()
                .with_filters(Some(pushable_filter.clone()))
                .with_pushed_filters(Some(vec![pushable_filter]))
                .with_aggregation(Some(Arc::new(Expr::Agg(AggExpr::Count(
                    resolved_col("a"),
                    CountMode::All,
                ))))),
        )
        .aggregate(vec![unresolved_col("a").sum()], vec![])?
        .build();

        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_all_reuses_negotiated_strict_filter() -> DaftResult<()> {
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);

        // The dummy connector rejects IsIn on a fresh negotiation. Simulate a
        // source that has already accepted this predicate during filter pushdown.
        let accepted = resolved_col("a").is_in(vec![lit(2)]);
        let pushdowns = Pushdowns::default()
            .with_filters(Some(accepted.clone()))
            .with_pushed_filters(Some(vec![accepted]));
        let plan = dummy_scan_node_with_pushdowns(scan_op.clone(), pushdowns.clone())
            .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
            .build();

        let expected = dummy_scan_node_with_pushdowns(
            scan_op,
            pushdowns.with_aggregation(Some(Arc::new(Expr::Agg(AggExpr::Count(
                resolved_col("a"),
                CountMode::All,
            ))))),
        )
        .aggregate(vec![unresolved_col("a").sum()], vec![])?
        .build();

        assert_optimized_plan_eq(plan, expected)
    }

    #[test]
    fn agg_count_all_with_unpushable_filter_strict() -> DaftResult<()> {
        // Unpushable filter (IsIn) should prevent count pushdown in strict mode
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);

        let unpushable_filter = resolved_col("a").is_in(vec![lit(2)]);
        let plan = dummy_scan_node_with_pushdowns(
            scan_op,
            Pushdowns::default().with_filters(Some(unpushable_filter)),
        )
        .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
        .build();

        // Expect no change
        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_all_with_filters_non_strict_mode() -> DaftResult<()> {
        // In non-strict mode, presence of any filter should prevent count pushdown
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);
        let plan = dummy_scan_node_with_pushdowns(
            scan_op,
            Pushdowns::default().with_filters(Some(resolved_col("a").lt(lit(10)))),
        )
        .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
        .build();

        let expected = plan.clone();

        // Custom assert with strict=false
        assert_optimized_plan_with_rules_eq(
            plan,
            expected,
            vec![RuleBatch::new(
                vec![Box::new(PushDownAggregation::new(false))],
                RuleExecutionStrategy::Once,
            )],
        )?;
        Ok(())
    }

    #[test]
    fn agg_count_all_with_limit_should_not_pushdown() -> DaftResult<()> {
        // A limit is global; the count shortcut counts each scan task's row groups
        // independently, so count pushdown must not happen under a limit.
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::UInt64)], true);
        let plan =
            dummy_scan_node_with_pushdowns(scan_op, Pushdowns::default().with_limit(Some(10)))
                .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
                .build();

        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_all_with_groupby_should_not_pushdown() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![
                Field::new("a", DataType::Int64),
                Field::new("b", DataType::Int64),
            ],
            true,
        );
        let plan = dummy_scan_node(scan_op)
            .aggregate(
                vec![unresolved_col("a").count(CountMode::All)],
                vec![unresolved_col("b")],
            )?
            .build();

        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_multiple_aggs_should_not_pushdown() -> DaftResult<()> {
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::Int64)], true);
        let plan = dummy_scan_node(scan_op)
            .aggregate(
                vec![
                    unresolved_col("a").count(CountMode::All),
                    unresolved_col("a").sum(),
                ],
                vec![],
            )?
            .build();
        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_sum_only_should_not_pushdown() -> DaftResult<()> {
        let scan_op =
            dummy_scan_operator_for_aggregation(vec![Field::new("a", DataType::Int64)], true);
        let plan = dummy_scan_node(scan_op)
            .aggregate(vec![unresolved_col("a").sum()], vec![])?
            .build();
        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }

    #[test]
    fn agg_count_all_but_scan_not_support_pushdown() -> DaftResult<()> {
        let scan_op = dummy_scan_operator_for_aggregation(
            vec![Field::new("a", DataType::Int64)],
            false, // does not support count pushdown
        );
        let plan = dummy_scan_node(scan_op)
            .aggregate(vec![unresolved_col("a").count(CountMode::All)], vec![])?
            .build();
        let expected = plan.clone();
        assert_optimized_plan_eq(plan, expected)?;
        Ok(())
    }
}
