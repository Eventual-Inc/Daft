use std::collections::HashMap;

use common_error::DaftResult;
use daft_algebra::boolean::split_conjunction;
use daft_core::prelude::Operator;
use daft_dsl::{
    Column, Expr, ExprRef, ResolvedColumn,
    common_treenode::{Transformed, TreeNode, TreeNodeRecursion},
    functions::partitioning,
    null_lit, resolved_col,
};

use crate::{PartitionField, PartitionTransform};

fn unalias(expr: ExprRef) -> DaftResult<ExprRef> {
    let res = expr.transform(&|e: ExprRef| {
        if let Expr::Alias(e, _) = e.as_ref() {
            Ok(Transformed::yes(e.clone()))
        } else {
            Ok(Transformed::no(e))
        }
    })?;
    Ok(res.data)
}

fn apply_partitioning_expr(expr: ExprRef, pfield: &PartitionField) -> Option<ExprRef> {
    use PartitionTransform::{
        Day, Hour, IcebergBucket, IcebergTruncate, Identity, Month, Void, Year,
    };
    match pfield.transform {
        Some(Identity) => Some(
            pfield
                .source_field
                .as_ref()
                .map(|s| expr.clone().cast(&s.dtype))
                .unwrap_or(expr),
        ),
        Some(Year) => Some(partitioning::years(expr)),
        Some(Month) => Some(partitioning::months(expr)),
        Some(Day) => Some(partitioning::days(expr)),
        Some(Hour) => Some(partitioning::hours(expr)),
        Some(Void) => Some(null_lit()),
        Some(IcebergBucket(n)) => Some(partitioning::iceberg_bucket(
            expr.cast(&pfield.source_field.as_ref().unwrap().dtype),
            n as i32,
        )),
        Some(IcebergTruncate(w)) => Some(partitioning::iceberg_truncate(
            expr.cast(&pfield.source_field.as_ref().unwrap().dtype),
            w as i64,
        )),
        _ => None,
    }
}

/// Grouping of clauses in a conjunctive predicate around partitioning semantics.
pub struct PredicateGroups {
    // All partition-only filters, which can be applied directly to partition values and can be dropped from the
    // data-level filter.
    pub partition_only_filter: Vec<ExprRef>,
    // Predicates that only reference data columns (no partition column references) or only reference partition columns
    // but involve non-identity transformations; these need to be applied to the data, but don't require a separate
    // filter op (i.e. they can be pushed into the scan).
    pub data_only_filter: Vec<ExprRef>,
    // Filters needing their own dedicated filter op (unable to be pushed into scan); this includes predicates
    // involving both partition and data columns, and predicates containing UDFs.
    pub needing_filter_op: Vec<ExprRef>,
}

impl PredicateGroups {
    #[must_use]
    pub fn new(
        partition_only_filter: Vec<ExprRef>,
        data_only_filter: Vec<ExprRef>,
        needing_filter_op: Vec<ExprRef>,
    ) -> Self {
        Self {
            partition_only_filter,
            data_only_filter,
            needing_filter_op,
        }
    }
}

pub fn rewrite_predicate_for_partitioning(
    predicate: &ExprRef,
    pfields: &[PartitionField],
) -> DaftResult<PredicateGroups> {
    let pfields_map: HashMap<&str, &PartitionField> = pfields
        .iter()
        .map(|pfield| (pfield.field.name.as_ref(), pfield))
        .collect();

    // Before rewriting predicate for partition filter pushdown, partition predicate clauses into groups that will need
    // to be applied at the data level (i.e. any clauses that aren't pure partition predicates with identity
    // transformations).
    let data_split = split_conjunction(predicate);
    // Predicates that reference both partition columns and data columns.
    let mut needs_filter_op_preds: Vec<ExprRef> = vec![];
    // Predicates that only reference data columns (no partition column references) or only reference partition columns
    // but involve non-identity transformations.
    let mut data_preds: Vec<ExprRef> = vec![];
    for e in data_split {
        let mut all_data_keys = true;
        let mut all_part_keys = true;
        let mut any_non_identity_part_keys = false;
        let mut has_udf = false;
        e.apply(&mut |e: &ExprRef| match e.as_ref() {
            Expr::ScalarFn(_) => {
                // TODO: can we support scalar functions here?
                has_udf = true;
                Ok(TreeNodeRecursion::Stop)
            }

            Expr::Column(Column::Resolved(ResolvedColumn::Basic(col_name))) => {
                if let Some(pfield) = pfields_map.get(col_name.as_ref()) {
                    all_data_keys = false;
                    if !matches!(pfield.transform, Some(PartitionTransform::Identity) | None) {
                        any_non_identity_part_keys = true;
                    }
                } else {
                    all_part_keys = false;
                }
                Ok(TreeNodeRecursion::Continue)
            }
            _ => Ok(TreeNodeRecursion::Continue),
        })
        .unwrap();

        // Push to appropriate vec.
        if has_udf || (!all_data_keys && !all_part_keys) {
            needs_filter_op_preds.push(e.clone());
        } else if all_data_keys || all_part_keys && any_non_identity_part_keys {
            data_preds.push(e.clone());
        }
    }
    if pfields.is_empty() {
        return Ok(PredicateGroups::new(
            vec![],
            data_preds,
            needs_filter_op_preds,
        ));
    }

    let predicate = unalias(predicate.clone())?;

    let source_to_pfield = {
        let mut map = HashMap::with_capacity(pfields.len());
        for pf in pfields {
            if let Some(ref source_field) = pf.source_field {
                let prev_value = map.insert(source_field.name.as_ref(), pf);
                if let Some(prev_value) = prev_value {
                    return Err(common_error::DaftError::ValueError(format!(
                        "Duplicate Partitioning Columns found on same source field: {source_field}\n1: {prev_value}\n2: {pf}"
                    )));
                }
            }
        }
        map
    };

    let lookup_pfield = |expr: &ExprRef| -> Option<&&PartitionField> {
        if let Expr::Column(Column::Resolved(ResolvedColumn::Basic(col_name))) = expr.as_ref() {
            source_to_pfield.get(col_name.as_ref())
        } else {
            None
        }
    };

    // A lossy transform (bucket, truncate, year/month/day/hour) turns a comparison into a
    // superset of the matching partitions. Negating a superset gives a subset, so under a `NOT`
    // only exact (identity) partition columns may be rewritten.
    let rewrite_leaf = |expr: ExprRef, exact_only: bool| -> DaftResult<Transformed<ExprRef>> {
        let get_pfield_for_col = |expr: &ExprRef| -> Option<&&PartitionField> {
            lookup_pfield(expr).filter(|pfield| {
                !exact_only || matches!(pfield.transform, Some(PartitionTransform::Identity) | None)
            })
        };
        use Operator::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
        match expr.as_ref() {
            // Binary Op for Eq
            // All transforms should work as is
            Expr::BinaryOp {
                op: Eq,
                left,
                right,
            } => {
                if let Some(pfield) = get_pfield_for_col(left) {
                    if let Some(tfm) = pfield.transform
                        && tfm.supports_equals()
                        && let Some(new_expr) = apply_partitioning_expr(right.clone(), pfield)
                    {
                        return Ok(Transformed::yes(
                            Expr::BinaryOp {
                                op: Eq,
                                left: resolved_col(pfield.field.name.as_ref()),
                                right: new_expr,
                            }
                            .arced(),
                        ));
                    }
                } else if let Some(pfield) = get_pfield_for_col(right)
                    && let Some(tfm) = pfield.transform
                    && tfm.supports_equals()
                    && let Some(new_expr) = apply_partitioning_expr(left.clone(), pfield)
                {
                    return Ok(Transformed::yes(
                        Expr::BinaryOp {
                            op: Eq,
                            left: new_expr,
                            right: resolved_col(pfield.field.name.as_ref()),
                        }
                        .arced(),
                    ));
                }

                Ok(Transformed::no(expr))
            }
            // Binary Op for NotEq
            // Should only work for Identity
            Expr::BinaryOp {
                op: NotEq,
                left,
                right,
            } => {
                if let Some(pfield) = get_pfield_for_col(left) {
                    if let Some(tfm) = pfield.transform
                        && tfm.supports_not_equals()
                        && let Some(new_expr) = apply_partitioning_expr(right.clone(), pfield)
                    {
                        return Ok(Transformed::yes(
                            Expr::BinaryOp {
                                op: NotEq,
                                left: resolved_col(pfield.field.name.as_ref()),
                                right: new_expr,
                            }
                            .arced(),
                        ));
                    }
                } else if let Some(pfield) = get_pfield_for_col(right)
                    && let Some(tfm) = pfield.transform
                    && tfm.supports_not_equals()
                    && let Some(new_expr) = apply_partitioning_expr(left.clone(), pfield)
                {
                    return Ok(Transformed::yes(
                        Expr::BinaryOp {
                            op: NotEq,
                            left: new_expr,
                            right: resolved_col(pfield.field.name.as_ref()),
                        }
                        .arced(),
                    ));
                }

                Ok(Transformed::no(expr))
            }
            // Binary Op for Lt | LtEq | Gt | GtEq
            // For non-identity transforms (e.g. Year, Month, Day, Hour, IcebergTruncate), we need to
            // relax the comparison boundary because the transform is lossy (e.g. a timestamp
            // `2024-03-15` maps to month `2024-03`, so `ts < 2024-03-15` must become
            // `month <= 2024-03` to avoid missing rows at the boundary).
            // For Identity transforms the partition value equals the source value exactly, so the
            // original operator is already precise and must NOT be relaxed.
            Expr::BinaryOp { op, left, right } if matches!(op, Lt | LtEq | Gt | GtEq) => {
                // Compute final_op once given the transform: identity transforms preserve the
                // original operator exactly; lossy transforms must relax the boundary.
                let compute_final_op = |tfm: PartitionTransform| {
                    if matches!(tfm, PartitionTransform::Identity) {
                        *op
                    } else {
                        match op {
                            Lt | LtEq => LtEq,
                            Gt | GtEq => GtEq,
                            _ => unreachable!("this branch only supports Lt | LtEq | Gt | GtEq"),
                        }
                    }
                };

                if let Some(pfield) = get_pfield_for_col(left) {
                    if let Some(tfm) = pfield.transform
                        && tfm.supports_comparison()
                        && let Some(new_expr) = apply_partitioning_expr(right.clone(), pfield)
                    {
                        return Ok(Transformed::yes(
                            Expr::BinaryOp {
                                op: compute_final_op(tfm),
                                left: resolved_col(pfield.field.name.as_ref()),
                                right: new_expr,
                            }
                            .arced(),
                        ));
                    }
                } else if let Some(pfield) = get_pfield_for_col(right)
                    && let Some(tfm) = pfield.transform
                    && tfm.supports_comparison()
                    && let Some(new_expr) = apply_partitioning_expr(left.clone(), pfield)
                {
                    return Ok(Transformed::yes(
                        Expr::BinaryOp {
                            op: compute_final_op(tfm),
                            left: new_expr,
                            right: resolved_col(pfield.field.name.as_ref()),
                        }
                        .arced(),
                    ));
                }

                Ok(Transformed::no(expr))
            }

            Expr::IsNull(expr) if let Some(pfield) = get_pfield_for_col(expr) => Ok(
                Transformed::yes(Expr::IsNull(resolved_col(pfield.field.name.as_ref())).arced()),
            ),
            Expr::NotNull(expr) if let Some(pfield) = get_pfield_for_col(expr) => Ok(
                Transformed::yes(Expr::NotNull(resolved_col(pfield.field.name.as_ref())).arced()),
            ),
            _ => Ok(Transformed::no(expr)),
        }
    };

    let with_part_cols = predicate.transform_down(|expr: ExprRef| {
        if let Expr::Not(inner) = expr.as_ref() {
            let inner = inner.clone().transform(|e| rewrite_leaf(e, true))?.data;
            Ok(Transformed::new(
                Expr::Not(inner).arced(),
                true,
                TreeNodeRecursion::Jump,
            ))
        } else {
            rewrite_leaf(expr, false)
        }
    })?;

    let with_part_cols = with_part_cols.data;

    // Filter to predicate clauses that only involve partition columns.
    let split = split_conjunction(&with_part_cols);
    let mut part_preds: Vec<ExprRef> = vec![];
    for e in split {
        let mut all_part_keys = true;
        e.apply(&mut |e: &ExprRef| {
            if let Expr::Column(Column::Resolved(ResolvedColumn::Basic(col_name))) = e.as_ref()
                && !pfields_map.contains_key(col_name.as_ref())
            {
                all_part_keys = false;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();

        // Push to partition preds vec.
        if all_part_keys {
            part_preds.push(e.clone());
        }
    }
    Ok(PredicateGroups::new(
        part_preds,
        data_preds,
        needs_filter_op_preds,
    ))
}

#[cfg(test)]
mod tests {
    use daft_dsl::{lit, resolved_col};
    use daft_schema::{dtype::DataType, field::Field};

    use super::*;

    fn pfield(transform: PartitionTransform) -> PartitionField {
        PartitionField::new(
            Field::new("i_part", DataType::Int64),
            Some(Field::new("i", DataType::Int64)),
            Some(transform),
        )
        .unwrap()
    }

    fn pushed(predicate: &ExprRef, transform: PartitionTransform) -> usize {
        rewrite_predicate_for_partitioning(predicate, &[pfield(transform)])
            .unwrap()
            .partition_only_filter
            .len()
    }

    #[test]
    fn lossy_transform_comparison_is_pushed_down() {
        let lt = resolved_col("i").lt(lit(10_i64));
        assert_eq!(pushed(&lt, PartitionTransform::IcebergTruncate(5)), 1);
        let eq = resolved_col("i").eq(lit(3_i64));
        assert_eq!(pushed(&eq, PartitionTransform::IcebergBucket(4)), 1);
    }

    /// Negating the superset a lossy transform produces gives a subset of the
    /// matching partitions, so a comparison under NOT must stay a data filter.
    #[test]
    fn lossy_transform_comparison_under_not_is_not_pushed_down() {
        let lt = resolved_col("i").lt(lit(10_i64)).not();
        assert_eq!(pushed(&lt, PartitionTransform::IcebergTruncate(5)), 0);
        let eq = resolved_col("i").eq(lit(3_i64)).not();
        assert_eq!(pushed(&eq, PartitionTransform::IcebergBucket(4)), 0);
    }

    #[test]
    fn identity_comparison_under_not_is_still_pushed_down() {
        let lt = resolved_col("i").lt(lit(10_i64)).not();
        let groups =
            rewrite_predicate_for_partitioning(&lt, &[pfield(PartitionTransform::Identity)])
                .unwrap();
        let expected = resolved_col("i_part")
            .lt(lit(10_i64).cast(&DataType::Int64))
            .not();
        assert_eq!(groups.partition_only_filter, vec![expected]);
    }
}
