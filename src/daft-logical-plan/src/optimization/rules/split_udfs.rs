use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use common_error::DaftResult;
use common_treenode::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use daft_core::prelude::{Schema, SchemaRef};
use daft_dsl::{
    Column, Expr, ExprRef, ResolvedColumn,
    functions::{BuiltinScalarFn, scalar::ScalarFn},
    is_udf,
    optimization::{get_required_columns, requires_computation},
    resolved_col,
};
use daft_functions_list::{ListFilter, ListMap};
use itertools::Itertools;

use super::OptimizerRule;
use crate::{
    LogicalPlan,
    ops::{Filter, Project, UDFProject},
};

/// Simple optimizer rule that checks if filters contain a UDF and if so, pulls it out of the filter.
/// Expectation is that this rule will run before SplitUDFs, so that the UDFs are split out of the filter expression.
#[derive(Default, Debug)]
pub struct SplitUDFsFromFilters {}

impl SplitUDFsFromFilters {
    pub fn new() -> Self {
        Self {}
    }

    pub fn try_optimize_filter(
        &self,
        count: &mut usize,
        filter: &Filter,
        plan: &Arc<LogicalPlan>,
    ) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
        if filter.predicate.exists(is_udf) {
            let col_name = format!("__SplitUDFsFromFilters_udf_{}__", count);
            *count += 1;

            let predicate_node = LogicalPlan::Project(Project::try_new(
                filter.input.clone(),
                filter
                    .input
                    .schema()
                    .field_names()
                    .map(resolved_col)
                    .chain(std::iter::once(
                        filter.predicate.clone().alias(col_name.as_str()),
                    ))
                    .collect(),
            )?)
            .into();

            let new_filter = Arc::new(LogicalPlan::Filter(Filter::try_new(
                predicate_node,
                resolved_col(col_name.as_str()),
            )?));

            let exclude_project = Project::try_new(
                new_filter,
                filter
                    .input
                    .schema()
                    .field_names()
                    .map(resolved_col)
                    .collect(),
            )?
            .into();

            Ok(Transformed::yes(exclude_project))
        } else {
            Ok(Transformed::no(plan.clone()))
        }
    }
}

impl OptimizerRule for SplitUDFsFromFilters {
    fn try_optimize(&self, plan: Arc<LogicalPlan>) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
        let mut udf_count = 0;
        plan.transform_down(|node| match node.as_ref() {
            LogicalPlan::Filter(filter) => self.try_optimize_filter(&mut udf_count, filter, &node),
            _ => Ok(Transformed::no(node)),
        })
    }
}

#[derive(Default, Debug)]
pub struct SplitUDFs {}

impl SplitUDFs {
    pub fn new() -> Self {
        Self {}
    }
}

/// Implement SplitUDFs as an OptimizerRule
/// * Splits PROJECT nodes into chains of (PROJECT -> ...UDF_PROJECTS -> PROJECT) ...
/// * Resultant PROJECT nodes will never contain any UDF expressions
/// * Each UDF_PROJECT node only contains a single UDF expression
///
/// Given a projection with 3 expressions that look like the following:
///
/// ┌─────────────────────────────────────────────── PROJECTION ────┐
/// │                                                               │
/// │        ┌─────┐              ┌─────┐              ┌─────┐      │
/// │        │ E1  │              │ E2  │              │ E3  │      │
/// │        │     │              │     │              │     │      │
/// │       UDF    │           Project  │           Project  │      │
/// │        └──┬──┘              └─┬┬──┘              └──┬──┘      │
/// │           │                ┌──┘└──┐                 │         │
/// │        ┌──▼──┐         ┌───▼─┐  ┌─▼───┐          ┌──▼────┐    │
/// │        │ E1a │         │ E2a │  │ E2b │          │col(E3)│    │
/// │        │     │         │     │  │     │          └───────┘    │
/// │       Any    │        UDF    │  │ Project                     │
/// │        └─────┘         └─────┘  └─────┘                       │
/// │                                                               │
/// └───────────────────────────────────────────────────────────────┘
///
/// We will attempt to split this recursively into "stages". We split a given projection by truncating each expression as follows:
///
/// 1. (See E1 -> E1') Expressions with (aliased) UDFs as root nodes have all their children truncated
/// 2. (See E2 -> E2') Expressions with children UDFs have each child UDF truncated
/// 3. (See E3) Expressions without any UDFs at all are not modified
///
/// The truncated children as well as any required `col` references are collected into a new set of [`remaining`]
/// expressions. The new [`truncated_exprs`] make up current stage, and the [`remaining`] exprs represent the projections
/// from prior stages that will need to be recursively split into more stages.
///
/// ┌───────────────────────────────────────────────────────────SPLIT: split_projection()
/// │                                                                                 │
/// │       TruncateRootUDF             TruncateAnyUDFChildren            No-Op       │
/// │   =======================     ==============================        =====       │
/// │           ┌─────┐                       ┌─────┐                    ┌─────┐      │
/// │           │ E1' │                       │ E2' │                    │ E3  │      │
/// │          UDF    │                    Stateless│                 Stateless│      │
/// │           └───┬─┘                       └─┬┬──┘                    └──┬──┘      │
/// │               │                       ┌───┘└───┐                      │         │
/// │          *--- ▼---*              *--- ▼---* ┌──▼──┐                ┌──▼────┐    │
/// │         / col(x) /              / col(y) /  │ E2b │                │col(E3)│    │
/// │        *--------*              *--------*   │ Stateless            └───────┘    │
/// │                                             └─────┘                             │
/// │                                                                                 │
/// │ [`truncated_exprs`]                                                             │
/// ├─- - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -─┤
/// │ [`remaining`]                                                                   │
/// │                                                                                 │
/// │          *----------*         *----------*  ┌────────┐             ┌───────┐    │
/// │         / alias(x) /         / alias(y) /   │col(E2b)│             │col(E3)│    │
/// │        *-----│----*         *-------│--*    └────────┘             └───────┘    │
/// │           ┌──▼──┐               ┌───▼─┐                                         │
/// │           │ E1a │               │ E2a │                                         │
/// │           │     │               │     │                                         │
/// │          Any    │              UDF    │                                         │
/// │           └─────┘               └─────┘                                         │
/// └─────────────────────────────────────────────────────────────────────────────────┘
///
/// We then perform recursion on [`remaining`] until [`remaining`] becomes only `col` references,
/// as this would indicate that no further work needs to be performed by the projection.
///
/// ┌───────────────────────────── Recursively split [`remaining`] ─┐
/// │                                                               │
/// │     *----------*     *----------*   ┌────────┐   ┌───────┐    │
/// │    / alias(x) /     / alias(y) /    │col(E2b)│   │col(E3)│    │
/// │   *-----│----*     *-------│--*     └────────┘   └───────┘    │
/// │      ┌──▼──┐           ┌───▼─┐                                │
/// │      │ E1a │           │ E2a │                                │
/// │      │     │           │     │                                │
/// │     Any    │          UDF    │                                │
/// │      └─────┘           └─────┘                                │
/// │                                                               │
/// └─┬─────────────────────────────────────────────────────────────┘
///   |
///   │    Then, we link this up with our current stage, which will be resolved into a chain of logical nodes:
///   |    * The first PROJECT contains all the stateless expressions (E2' and E3) and passes through all required columns.
///   |    * Subsequent UDF_PROJECT nodes each contain only one UDF, and passes through all required columns.
///   |    * The last PROJECT contains only `col` references, and correctly orders/prunes columns according to the original projection.
///   |
///   │
///   │    [`truncated_exprs`] resolved as a chain of logical nodes:
///   │    ┌─────────────────┐  ┌────────────────────┐                 ┌───────────┐
///   │    │ PROJECT         │  │    UDF_PROJECT     │                 │ PROJECT   │
///   │    │ -------         │  │ ------------------ │  ...UDF_PPs,    │ ----------│
///   └───►│ E2', E3, col(*) ├─►│ E1', col(*)        ├─  1 per each  ─►│ col("e1") │
///        │                 │  │                    │      UDF        │ col("e2") │
///        │                 │  │                    │                 │ col("e3") │
///        │                 │  │                    │                 │           │
///        └─────────────────┘  └────────────────────┘                 └───────────┘
impl OptimizerRule for SplitUDFs {
    fn try_optimize(&self, plan: Arc<LogicalPlan>) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
        plan.transform_down(|node| match node.as_ref() {
            LogicalPlan::Project(projection) => try_optimize_project(projection, node.clone()),
            _ => Ok(Transformed::no(node)),
        })
    }
}

// TreeNodeRewriter that assumes the Expression tree is rooted at a UDF (or alias of a UDF)
// and its children need to be truncated + replaced with Expr::Columns
struct TruncateRootUDF {
    pub(crate) new_children: Vec<ExprRef>,
    stage_idx: usize,
    expr_idx: usize,
    input_schema: SchemaRef,
}

impl TruncateRootUDF {
    fn new(stage_idx: usize, expr_idx: usize, input_schema: SchemaRef) -> Self {
        Self {
            new_children: Vec::new(),
            stage_idx,
            expr_idx,
            input_schema,
        }
    }
}

// TreeNodeRewriter that assumes the Expression tree has some children which are UDFs
// which needs to be truncated and replaced with Expr::Columns
struct TruncateAnyUDFChildren {
    pub(crate) new_children: Vec<ExprRef>,
    stage_idx: usize,
    expr_idx: usize,
    input_schema: SchemaRef,
    // Counted over the whole expression: calls under different parents need different names.
    num_truncated: usize,
    is_list_eval: bool,
}

impl TruncateAnyUDFChildren {
    fn new(stage_idx: usize, expr_idx: usize, input_schema: SchemaRef) -> Self {
        Self {
            new_children: Vec::new(),
            stage_idx,
            expr_idx,
            input_schema,
            num_truncated: 0,
            is_list_eval: false,
        }
    }
}

/// Performs truncation of Expressions which are assumed to be rooted at a UDF expression
///
/// This TreeNodeRewriter will truncate all children of the UDF expression like so:
///
/// 1. Add an `alias(...)` to the child and push it onto `self.new_children`
/// 2. Replace the child with a `col("...")`
/// 3. Add any `col("...")` leaf nodes to `self.new_children` (only once per unique column name)
impl TreeNodeRewriter for TruncateRootUDF {
    type Node = ExprRef;

    fn f_down(&mut self, node: Self::Node) -> DaftResult<common_treenode::Transformed<Self::Node>> {
        match node.as_ref() {
            // If we encounter a ColumnExpr, we add it to new_children only if it hasn't already been accounted for
            Expr::Column(Column::Resolved(ResolvedColumn::Basic(name))) => {
                if !self
                    .new_children
                    .iter()
                    .map(|e| e.name())
                    .contains(&name.as_ref())
                {
                    self.new_children.push(node.clone());
                }
                Ok(common_treenode::Transformed::no(node))
            }
            // TODO: UDFs inside of list.map()/list.filter() can not be split
            Expr::ScalarFn(ScalarFn::Builtin(BuiltinScalarFn { func: udf, .. }))
                if is_list_eval_type(udf.type_id()) =>
            {
                Ok(common_treenode::Transformed::no(node))
            }
            // Encountered actor pool UDF: chop off all children and add to self.next_children
            _ if is_udf(&node) => {
                let mut monotonically_increasing_expr_identifier = 0;
                let inputs = node.children();
                let new_inputs = inputs.iter().map(|e| {
                    if requires_computation(e.as_ref()) {
                        // Give the new child a deterministic name
                        let base = format!(
                            "__TruncateRootUDF_{}-{}-{}__",
                            self.stage_idx, self.expr_idx, monotonically_increasing_expr_identifier
                        );
                        let intermediate_expr_name = internal_name(base, &self.input_schema);
                        monotonically_increasing_expr_identifier += 1;

                        self.new_children
                            .push(e.clone().alias(intermediate_expr_name.as_str()));

                        resolved_col(intermediate_expr_name)
                    } else {
                        e.clone()
                    }
                });

                let new_truncated_node = node.with_new_children(new_inputs.collect()).arced();
                Ok(common_treenode::Transformed::yes(new_truncated_node))
            }
            _ => Ok(common_treenode::Transformed::no(node)),
        }
    }
}

/// Performs truncation of Expressions which are assumed to have some subtrees which contain UDF expressions
///
/// This TreeNodeRewriter will truncate UDF expressions from the tree like so:
///
/// 1. Add an `alias(...)` to any UDF child and push it onto `self.new_children`
/// 2. Replace the child with a `col("...")`
/// 3. Add any `col("...")` leaf nodes to `self.new_children` (only once per unique column name)
impl TreeNodeRewriter for TruncateAnyUDFChildren {
    type Node = ExprRef;

    fn f_down(&mut self, node: Self::Node) -> DaftResult<common_treenode::Transformed<Self::Node>> {
        match node.as_ref() {
            // Just continue
            _ if self.is_list_eval => Ok(common_treenode::Transformed::no(node)),
            // This rewriter should never encounter a UDF expression (they should always be truncated and replaced)
            _ if is_udf(&node) => {
                unreachable!("TruncateAnyUDFChildren should never run on a UDF expression");
            }
            // If we encounter a ColumnExpr, we add it to new_children only if it hasn't already been accounted for
            Expr::Column(Column::Resolved(ResolvedColumn::Basic(name))) => {
                if !self
                    .new_children
                    .iter()
                    .map(|e| e.name())
                    .contains(&name.as_ref())
                {
                    self.new_children.push(node.clone());
                }
                Ok(common_treenode::Transformed::no(node))
            }
            // TODO: UDFs inside of list.map()/list.filter() can not be split
            Expr::ScalarFn(ScalarFn::Builtin(BuiltinScalarFn { func: udf, .. }))
                if is_list_eval_type(udf.type_id()) =>
            {
                self.is_list_eval = true;
                Ok(common_treenode::Transformed::no(node))
            }
            // Attempt to truncate any children that are UDFs, replacing them with a Expr::Column
            expr => {
                // None of the direct children are UDFs, so we keep going
                if !node.children().iter().any(is_udf) {
                    return Ok(common_treenode::Transformed::no(node));
                }

                let inputs = expr.children();
                let new_inputs = inputs.iter().map(|e| {
                    if is_udf(e) {
                        let base = format!(
                            "__TruncateAnyUDFChildren_{}-{}-{}__",
                            self.stage_idx, self.expr_idx, self.num_truncated
                        );
                        let intermediate_expr_name = internal_name(base, &self.input_schema);
                        self.num_truncated += 1;

                        self.new_children
                            .push(e.clone().alias(intermediate_expr_name.as_str()));

                        resolved_col(intermediate_expr_name)
                    } else {
                        e.clone()
                    }
                });

                let new_truncated_node = node.with_new_children(new_inputs.collect()).arced();
                Ok(common_treenode::Transformed::yes(new_truncated_node))
            }
        }
    }
}

/// A name for a column that the rule adds, which no column of the projection's input has.
fn internal_name(mut name: String, input_schema: &Schema) -> String {
    while !input_schema.get_fields_with_name(&name).is_empty() {
        name.push('_');
    }
    name
}

fn is_list_eval_type(type_id: TypeId) -> bool {
    type_id == TypeId::of::<ListMap>() || type_id == TypeId::of::<ListFilter>()
}

fn is_list_eval(expr: &ExprRef) -> bool {
    matches!(expr.as_ref(), Expr::ScalarFn(ScalarFn::Builtin(BuiltinScalarFn { func, .. })) if is_list_eval_type(func.type_id()))
}

fn exists_skip_list_eval<F: FnMut(&ExprRef) -> bool>(expr: &ExprRef, mut f: F) -> bool {
    let mut found = false;
    expr.apply(|n| {
        Ok(if is_list_eval(n) {
            TreeNodeRecursion::Stop
        } else if matches!(n.as_ref(), daft_dsl::Expr::Coalesce(_)) {
            // Don't split UDFs inside Coalesce expressions to preserve short-circuit behavior
            TreeNodeRecursion::Stop
        } else if f(n) {
            found = true;
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })
    .unwrap();
    found
}

/// Splits a projection down into two sets of new projections: (truncated_exprs, new_children)
fn split_projection(
    projection: &[ExprRef],
    stage_idx: usize,
    input_schema: &SchemaRef,
) -> DaftResult<(Vec<ExprRef>, Vec<ExprRef>)> {
    let mut truncated_exprs = Vec::new();
    let (mut new_children_seen, mut new_children): (HashSet<String>, Vec<ExprRef>) =
        (HashSet::new(), Vec::new());

    fn is_udf_and_should_truncate_children(expr: &ExprRef) -> bool {
        let mut cond = true;
        expr.apply(|e| match e.as_ref() {
            Expr::Alias(..) => Ok(TreeNodeRecursion::Continue),
            _ if is_udf(e) => Ok(TreeNodeRecursion::Stop),
            _ => {
                cond = false;
                Ok(TreeNodeRecursion::Stop)
            }
        })
        .unwrap();
        cond
    }

    for (expr_idx, expr) in projection.iter().enumerate() {
        // Run the TruncateRootUDF TreeNodeRewriter
        if is_udf_and_should_truncate_children(expr) {
            let mut rewriter = TruncateRootUDF::new(stage_idx, expr_idx, input_schema.clone());
            let rewritten_root = expr.clone().rewrite(&mut rewriter)?.data;
            truncated_exprs.push(rewritten_root);
            for new_child in rewriter.new_children {
                if !new_children_seen.contains(new_child.name()) {
                    new_children_seen.insert(new_child.name().to_string());
                    new_children.push(new_child.clone());
                }
            }

        // Run the TruncateAnyUDFChildren TreeNodeRewriter
        } else if expr.exists(is_udf) {
            let mut rewriter =
                TruncateAnyUDFChildren::new(stage_idx, expr_idx, input_schema.clone());
            let rewritten_root = expr.clone().rewrite(&mut rewriter)?.data;
            truncated_exprs.push(rewritten_root);
            for new_child in rewriter.new_children {
                if !new_children_seen.contains(new_child.name()) {
                    new_children_seen.insert(new_child.name().to_string());
                    new_children.push(new_child.clone());
                }
            }

        // No need to rewrite the tree
        } else {
            truncated_exprs.push(expr.clone());
            for required_col_name in get_required_columns(expr) {
                #[expect(
                    clippy::set_contains_or_insert,
                    reason = "we are arcing it later; we might want to use contains separately unless there is a better way"
                )]
                if !new_children_seen.contains(&required_col_name) {
                    let colexpr = resolved_col(required_col_name.clone());
                    new_children_seen.insert(required_col_name);
                    new_children.push(colexpr);
                }
            }
        }
    }

    Ok((truncated_exprs, new_children))
}

fn try_optimize_project(
    projection: &Project,
    plan: Arc<LogicalPlan>,
) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
    // Add aliases to the expressions in the projection to preserve original names when splitting UDFs.
    // This is needed because when we split UDFs, we create new names for intermediates, but we would like
    // to have the same expression names as the original projection.
    let aliased_projection_exprs = projection
        .projection
        .iter()
        .map(|expr| {
            if expr.exists(is_udf) && !matches!(expr.as_ref(), Expr::Alias(..)) {
                expr.alias(expr.name())
            } else {
                expr.clone()
            }
        })
        .collect();

    let aliased_projection = Project::try_new(projection.input.clone(), aliased_projection_exprs)?;

    recursive_optimize_project(&aliased_projection, plan, 0)
}

fn recursive_optimize_project(
    projection: &Project,
    plan: Arc<LogicalPlan>,
    recursive_count: usize,
) -> DaftResult<Transformed<Arc<LogicalPlan>>> {
    // TODO: eliminate the need for recursive calls by doing a post-order traversal of the plan tree.

    // Base case: no UDFs at all
    let has_udfs = projection
        .projection
        .iter()
        .any(|expr| exists_skip_list_eval(expr, is_udf));
    if !has_udfs {
        return Ok(Transformed::no(plan));
    }

    log::debug!(
        "Optimizing: {}",
        projection
            .projection
            .iter()
            .map(|e| e.as_ref().to_string())
            .join(", ")
    );

    // Split the Projection into:
    // * remaining: remaining parts of the Project to recurse on
    // * truncated_exprs: current parts of the Project to split into (Project -> U
    let input_schema = projection.input.schema();
    let (truncated_exprs, remaining): (Vec<ExprRef>, Vec<ExprRef>) = split_projection(
        projection.projection.as_slice(),
        recursive_count,
        &input_schema,
    )?;

    log::debug!(
        "Truncated Exprs: {}",
        truncated_exprs
            .iter()
            .map(|e| e.as_ref().to_string())
            .join(", ")
    );
    log::debug!(
        "Remaining: {}",
        remaining.iter().map(|e| e.as_ref().to_string()).join(", ")
    );

    // Recurse if necessary (if there are any non-noop expressions left to run in `remaining`)
    let new_plan_child = if remaining
        .iter()
        .all(|e| matches!(e.as_ref(), Expr::Column(Column::Resolved(_))))
    {
        // Nothing remaining, we're done splitting and should wire the new node up with the child of the Project
        projection.input.clone()
    } else {
        // Recursively run the rule on the new child Project
        let new_project = Project::try_new(projection.input.clone(), remaining)?;
        let new_child_project = LogicalPlan::Project(new_project.clone()).arced();
        let optimized_child_plan =
            recursive_optimize_project(&new_project, new_child_project, recursive_count + 1)?;
        optimized_child_plan.data
    };

    // Start building a chain of `child -> Project -> ActorPoolProject -> ActorPoolProject -> ... -> Project`
    let (udf_stages, stateless_stages): (Vec<_>, Vec<_>) = truncated_exprs
        .into_iter()
        .partition(|expr| exists_skip_list_eval(expr, is_udf));

    // A UDF reads its arguments from the stage below it. A stage that wrote its output over a
    // column that a UDF further up still reads would hand that UDF the new values, so such an
    // output keeps an internal name until the final projection.
    let mut internal_names = HashMap::new();
    let mut rename_if_read_above = |expr: &ExprRef, udfs_above: &[ExprRef]| {
        let name = expr.name();
        let hides_udf_input = expr.input_mapping().as_deref() != Some(name)
            && udfs_above
                .iter()
                .any(|udf| get_required_columns(udf).iter().any(|c| c == name));
        if !hides_udf_input {
            return expr.clone();
        }
        let base = format!("__SplitUDFs_{}-{}__", recursive_count, internal_names.len());
        let new_name = internal_name(base, &input_schema);
        internal_names.insert(name.to_string(), new_name.clone());
        expr.alias(new_name)
    };
    let stateless_stages: Vec<ExprRef> = stateless_stages
        .iter()
        .map(|expr| rename_if_read_above(expr, &udf_stages))
        .collect();
    let udf_stages: Vec<ExprRef> = udf_stages
        .iter()
        .enumerate()
        .map(|(i, expr)| rename_if_read_above(expr, &udf_stages[i + 1..]))
        .collect();

    // Build the new stateless Project: [...all columns that came before it, ...stateless_projections]
    let passthrough_columns = {
        let stateless_stages_names: HashSet<String> = stateless_stages
            .iter()
            .map(|e| e.name().to_string())
            .collect();
        new_plan_child
            .schema()
            .names()
            .into_iter()
            .filter_map(|name| {
                if stateless_stages_names.contains(name.as_str()) {
                    None
                } else {
                    Some(resolved_col(name))
                }
            })
            .collect_vec()
    };
    let stateless_projection = passthrough_columns
        .into_iter()
        .chain(stateless_stages)
        .collect();
    let new_plan =
        LogicalPlan::Project(Project::try_new(new_plan_child, stateless_projection)?).arced();

    // Iteratively build UDFProject nodes: [...all columns that came before it, UDF]
    let new_plan = {
        let mut child = new_plan;

        for expr in udf_stages {
            let passthrough_columns = child
                .schema()
                .field_names()
                .map(resolved_col)
                .filter(|c| c.name() != expr.name())
                .collect();

            child = LogicalPlan::UDFProject(UDFProject::try_new(child, expr, passthrough_columns)?)
                .arced();
        }
        child
    };

    // One final project to select just the columns we need
    // This will help us do the necessary column pruning and reordering
    let final_selection_project = LogicalPlan::Project(Project::try_new(
        new_plan,
        projection
            .projection
            .iter()
            .map(|e| match internal_names.get(e.name()) {
                Some(new_name) => resolved_col(new_name.as_str()).alias(e.name()),
                None => resolved_col(e.name()),
            })
            .collect(),
    )?)
    .arced();

    Ok(Transformed::yes(final_selection_project))
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, sync::Arc};

    use common_error::DaftResult;
    use common_hashable_float_wrapper::FloatWrapper;
    use daft_core::prelude::*;
    use daft_dsl::{
        Expr, ExprRef,
        functions::{
            python::{OnError, RuntimePyObject},
            scalar::ScalarFn,
        },
        lit,
        python_udf::{BatchPyFn, PyScalarFn, RowWisePyFn},
        resolved_col,
    };
    use indoc::indoc;
    use test_log::test;

    use super::SplitUDFs;
    use crate::{
        LogicalPlan,
        optimization::{
            optimizer::{RuleBatch, RuleExecutionStrategy},
            rules::{PushDownProjection, SplitUDFsFromFilters},
            test::assert_optimized_plan_with_rules_repr_eq,
        },
        test::{dummy_scan_node, dummy_scan_operator},
    };

    /// Helper that creates an optimizer with the SplitExprByUDF rule registered, optimizes
    /// the provided plan with said optimizer, and compares the optimized plan with
    /// the provided expected plan.
    fn assert_optimized_plan_eq(plan: Arc<LogicalPlan>, expected_repr: &str) -> DaftResult<()> {
        assert_optimized_plan_with_rules_repr_eq(
            plan,
            expected_repr,
            vec![RuleBatch::new(
                vec![Box::new(SplitUDFs::new())],
                RuleExecutionStrategy::Once,
            )],
        )
    }

    /// Helper that creates an optimizer with the SplitExprByUDF rule registered, optimizes
    /// the provided plan with said optimizer, and compares the optimized plan with
    /// the provided expected plan.
    fn assert_optimized_plan_eq_with_projection_pushdown(
        plan: Arc<LogicalPlan>,
        expected_repr: &str,
    ) -> DaftResult<()> {
        assert_optimized_plan_with_rules_repr_eq(
            plan,
            expected_repr,
            vec![
                RuleBatch::new(
                    vec![
                        Box::new(PushDownProjection::new()),
                        Box::new(SplitUDFs::new()),
                    ],
                    RuleExecutionStrategy::Once,
                ),
                RuleBatch::new(
                    vec![Box::new(PushDownProjection::new())],
                    RuleExecutionStrategy::FixedPoint(None),
                ),
            ],
        )
    }

    fn create_actor_pool_udf(inputs: Vec<ExprRef>) -> ExprRef {
        Expr::ScalarFn(ScalarFn::Python(PyScalarFn::RowWise(RowWisePyFn {
            func_id: Arc::from("foo"),
            function_name: Arc::from("foo"),
            cls: RuntimePyObject::new_none(),
            method: RuntimePyObject::new_none(),
            builtin_name: false,
            is_async: false,
            return_dtype: DataType::Utf8,
            original_args: RuntimePyObject::new_none(),
            args: inputs,
            cpus: Some(FloatWrapper(8.0)),
            gpus: FloatWrapper(1.0),
            use_process: None,
            max_concurrency: NonZeroUsize::new(8),
            max_retries: None,
            on_error: OnError::Raise,
            ray_options: None,
        })))
        .arced()
    }

    fn create_filter_udf(inputs: Vec<ExprRef>) -> ExprRef {
        Expr::ScalarFn(ScalarFn::Python(PyScalarFn::Batch(BatchPyFn {
            func_id: Arc::from("foo"),
            function_name: Arc::from("foo"),
            cls: RuntimePyObject::new_none(),
            method: RuntimePyObject::new_none(),
            builtin_name: false,
            is_async: false,
            return_dtype: DataType::Boolean,
            cpus: None,
            gpus: FloatWrapper(0.0),
            use_process: None,
            max_concurrency: None,
            batch_size: Some(32),
            original_args: RuntimePyObject::new_none(),
            args: inputs,
            max_retries: None,
            on_error: OnError::Raise,
            ray_options: None,
        })))
        .arced()
    }

    #[test]
    fn test_with_column_actor_pool_udf_happypath() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Utf8)]);
        let scan_plan = dummy_scan_node(scan_op);
        let actor_pool_project_expr = create_actor_pool_udf(vec![resolved_col("a")]);

        // Add a Projection with actor pool UDF and resource request
        let project_plan = scan_plan
            .with_columns(vec![actor_pool_project_expr.alias("b")])?
            .build();

        // Project([col("a")]) --> ActorPoolProject([col("a"), foo(col("a")).alias("b")]) --> Project([col("a"), col("b")])
        assert_optimized_plan_eq(
            project_plan,
            indoc! { "
            Project: col(a), col(b)
              UDF foo:
              Expr = foo(col(a)) as b
              Passthrough Columns = col(a)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                Project: col(a)
                  DummyScanOperator
                  File schema = a#Utf8
                  Partitioning keys = []
                  Output schema = a#Utf8
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_multiple_with_column_parallel() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("b", DataType::Utf8),
        ]);
        let scan_plan = dummy_scan_node(scan_op);
        let project_plan = scan_plan
            .with_columns(vec![
                create_actor_pool_udf(vec![create_actor_pool_udf(vec![resolved_col("a")])])
                    .alias("a_prime"),
                create_actor_pool_udf(vec![create_actor_pool_udf(vec![resolved_col("b")])])
                    .alias("b_prime"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
            Project: col(a), col(b), col(a_prime), col(b_prime)
              UDF foo:
              Expr = foo(col(__TruncateRootUDF_0-3-0__)) as b_prime
              Passthrough Columns = col(__TruncateRootUDF_0-2-0__), col(__TruncateRootUDF_0-3-0__), col(a), col(b), col(a_prime)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                UDF foo:
                Expr = foo(col(__TruncateRootUDF_0-2-0__)) as a_prime
                Passthrough Columns = col(__TruncateRootUDF_0-2-0__), col(__TruncateRootUDF_0-3-0__), col(a), col(b)
                Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
                Resource request = { num_cpus = 8, num_gpus = 1 }
                  Project: col(__TruncateRootUDF_0-2-0__), col(__TruncateRootUDF_0-3-0__), col(a), col(b)
                    Project: col(a), col(b), col(__TruncateRootUDF_0-2-0__), col(__TruncateRootUDF_0-3-0__)
                      UDF foo:
                      Expr = foo(col(b)) as __TruncateRootUDF_0-3-0__
                      Passthrough Columns = col(a), col(b), col(__TruncateRootUDF_0-2-0__)
                      Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
                      Resource request = { num_cpus = 8, num_gpus = 1 }
                        UDF foo:
                        Expr = foo(col(a)) as __TruncateRootUDF_0-2-0__
                        Passthrough Columns = col(a), col(b)
                        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
                        Resource request = { num_cpus = 8, num_gpus = 1 }
                          Project: col(a), col(b)
                            DummyScanOperator
                            File schema = a#Utf8, b#Utf8
                            Partitioning keys = []
                            Output schema = a#Utf8, b#Utf8
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_multiple_with_column_serial() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Utf8)]);
        let scan_plan = dummy_scan_node(scan_op);
        let stacked_actor_pool_project_expr =
            create_actor_pool_udf(vec![create_actor_pool_udf(vec![resolved_col("a")])]);

        // Add a Projection with actor pool UDF and resource request
        // Project([col("a"), foo(foo(col("a"))).alias("b")])
        let project_plan = scan_plan
            .with_columns(vec![stacked_actor_pool_project_expr.alias("b")])?
            .build();

        assert_optimized_plan_eq(
            project_plan.clone(),
            indoc! {"
Project: col(a), col(b)
  UDF foo:
  Expr = foo(col(__TruncateRootUDF_0-1-0__)) as b
  Passthrough Columns = col(__TruncateRootUDF_0-1-0__), col(a)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    Project: col(__TruncateRootUDF_0-1-0__), col(a)
      Project: col(a), col(__TruncateRootUDF_0-1-0__)
        UDF foo:
        Expr = foo(col(a)) as __TruncateRootUDF_0-1-0__
        Passthrough Columns = col(a)
        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
        Resource request = { num_cpus = 8, num_gpus = 1 }
          Project: col(a)
            DummyScanOperator
            File schema = a#Utf8
            Partitioning keys = []
            Output schema = a#Utf8
"},
        )?;

        // With Projection Pushdown, elide intermediate Projects and also perform column pushdown
        // We can't get rid of the extra Project without a projection push-up style rule because
        // pushdown rules don't have downstream context about reordering
        assert_optimized_plan_eq_with_projection_pushdown(
            project_plan,
            indoc! {"
UDF foo:
Expr = foo(col(__TruncateRootUDF_0-1-0__)) as b
Passthrough Columns = col(a)
Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
Resource request = { num_cpus = 8, num_gpus = 1 }
  Project: col(__TruncateRootUDF_0-1-0__), col(a)
    UDF foo:
    Expr = foo(col(a)) as __TruncateRootUDF_0-1-0__
    Passthrough Columns = col(a)
    Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
    Resource request = { num_cpus = 8, num_gpus = 1 }
      DummyScanOperator
      File schema = a#Utf8
      Partitioning keys = []
      Output schema = a#Utf8
"},
        )?;
        Ok(())
    }

    #[test]
    fn test_multiple_with_column_serial_no_alias() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Utf8)]);
        let scan_plan = dummy_scan_node(scan_op);
        let stacked_actor_pool_project_expr =
            create_actor_pool_udf(vec![create_actor_pool_udf(vec![resolved_col("a")])]);

        // Add a Projection with actor pool UDF and resource request
        let project_plan = scan_plan
            .select(vec![stacked_actor_pool_project_expr])?
            .build();

        assert_optimized_plan_eq(
            project_plan.clone(),
            indoc! {"
Project: col(a)
  UDF foo:
  Expr = foo(col(__TruncateRootUDF_0-0-0__)) as a
  Passthrough Columns = col(__TruncateRootUDF_0-0-0__)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    Project: col(__TruncateRootUDF_0-0-0__)
      Project: col(__TruncateRootUDF_0-0-0__)
        UDF foo:
        Expr = foo(col(a)) as __TruncateRootUDF_0-0-0__
        Passthrough Columns = col(a)
        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
        Resource request = { num_cpus = 8, num_gpus = 1 }
          Project: col(a)
            DummyScanOperator
            File schema = a#Utf8
            Partitioning keys = []
            Output schema = a#Utf8
"},
        )?;

        assert_optimized_plan_eq_with_projection_pushdown(
            project_plan,
            indoc! {"
UDF foo:
Expr = foo(col(__TruncateRootUDF_0-0-0__)) as a
Passthrough Columns = None
Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
Resource request = { num_cpus = 8, num_gpus = 1 }
  UDF foo:
  Expr = foo(col(a)) as __TruncateRootUDF_0-0-0__
  Passthrough Columns = None
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    DummyScanOperator
    File schema = a#Utf8
    Partitioning keys = []
    Output schema = a#Utf8
"},
        )?;
        Ok(())
    }

    #[test]
    fn test_multiple_with_column_serial_multiarg() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("b", DataType::Utf8),
        ]);
        let scan_plan = dummy_scan_node(scan_op);
        let stacked_actor_pool_project_expr = create_actor_pool_udf(vec![
            create_actor_pool_udf(vec![resolved_col("a")]),
            create_actor_pool_udf(vec![resolved_col("b")]),
        ]);

        // Add a Projection with actor pool UDF and resource request
        // Project([foo(foo(col("a")), foo(col("b"))).alias("c")])
        let project_plan = scan_plan
            .select(vec![stacked_actor_pool_project_expr.alias("c")])?
            .build();

        assert_optimized_plan_eq(
            project_plan.clone(),
            indoc! {"
Project: col(c)
  UDF foo:
  Expr = foo(col(__TruncateRootUDF_0-0-0__), col(__TruncateRootUDF_0-0-1__)) as c
  Passthrough Columns = col(__TruncateRootUDF_0-0-0__), col(__TruncateRootUDF_0-0-1__)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    Project: col(__TruncateRootUDF_0-0-0__), col(__TruncateRootUDF_0-0-1__)
      Project: col(__TruncateRootUDF_0-0-0__), col(__TruncateRootUDF_0-0-1__)
        UDF foo:
        Expr = foo(col(b)) as __TruncateRootUDF_0-0-1__
        Passthrough Columns = col(a), col(b), col(__TruncateRootUDF_0-0-0__)
        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
        Resource request = { num_cpus = 8, num_gpus = 1 }
          UDF foo:
          Expr = foo(col(a)) as __TruncateRootUDF_0-0-0__
          Passthrough Columns = col(a), col(b)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            Project: col(a), col(b)
              DummyScanOperator
              File schema = a#Utf8, b#Utf8
              Partitioning keys = []
              Output schema = a#Utf8, b#Utf8
"},
        )?;

        // With Projection Pushdown, elide intermediate Projects and also perform column pushdown
        assert_optimized_plan_eq_with_projection_pushdown(
            project_plan,
            indoc! {"
UDF foo:
Expr = foo(col(__TruncateRootUDF_0-0-0__), col(__TruncateRootUDF_0-0-1__)) as c
Passthrough Columns = None
Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
Resource request = { num_cpus = 8, num_gpus = 1 }
  UDF foo:
  Expr = foo(col(b)) as __TruncateRootUDF_0-0-1__
  Passthrough Columns = col(__TruncateRootUDF_0-0-0__)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    UDF foo:
    Expr = foo(col(a)) as __TruncateRootUDF_0-0-0__
    Passthrough Columns = col(b)
    Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
    Resource request = { num_cpus = 8, num_gpus = 1 }
      DummyScanOperator
      File schema = a#Utf8, b#Utf8
      Partitioning keys = []
      Output schema = a#Utf8, b#Utf8
"},
        )?;
        Ok(())
    }

    #[test]
    fn test_multiple_with_column_serial_multiarg_with_intermediate_stateless() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Int64),
        ]);
        let scan_plan = dummy_scan_node(scan_op);
        let stacked_actor_pool_project_expr = create_actor_pool_udf(vec![
            create_actor_pool_udf(vec![resolved_col("a")])
                .add(create_actor_pool_udf(vec![resolved_col("b")])),
        ]);

        // Add a Projection with actor pool UDF and resource request
        // Project([foo(foo(col("a")) + foo(col("b"))).alias("c")])
        let project_plan = scan_plan
            .select(vec![stacked_actor_pool_project_expr.alias("c")])?
            .build();

        assert_optimized_plan_eq(
            project_plan.clone(),
            indoc! {"
Project: col(c)
  UDF foo:
  Expr = foo(col(__TruncateRootUDF_0-0-0__)) as c
  Passthrough Columns = col(__TruncateRootUDF_0-0-0__)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    Project: col(__TruncateRootUDF_0-0-0__)
      Project: col(__TruncateRootUDF_0-0-0__)
        Project: col(__TruncateAnyUDFChildren_1-0-0__), col(__TruncateAnyUDFChildren_1-0-1__), col(__TruncateAnyUDFChildren_1-0-0__) + col(__TruncateAnyUDFChildren_1-0-1__) as __TruncateRootUDF_0-0-0__
          Project: col(__TruncateAnyUDFChildren_1-0-0__), col(__TruncateAnyUDFChildren_1-0-1__)
            UDF foo:
            Expr = foo(col(b)) as __TruncateAnyUDFChildren_1-0-1__
            Passthrough Columns = col(a), col(b), col(__TruncateAnyUDFChildren_1-0-0__)
            Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
            Resource request = { num_cpus = 8, num_gpus = 1 }
              UDF foo:
              Expr = foo(col(a)) as __TruncateAnyUDFChildren_1-0-0__
              Passthrough Columns = col(a), col(b)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                Project: col(a), col(b)
                  DummyScanOperator
                  File schema = a#Int64, b#Int64
                  Partitioning keys = []
                  Output schema = a#Int64, b#Int64
"},
        )?;

        // With Projection Pushdown, elide intermediate Projects and also perform column pushdown
        assert_optimized_plan_eq_with_projection_pushdown(
            project_plan,
            indoc! {"
UDF foo:
Expr = foo(col(__TruncateRootUDF_0-0-0__)) as c
Passthrough Columns = None
Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
Resource request = { num_cpus = 8, num_gpus = 1 }
  Project: col(__TruncateAnyUDFChildren_1-0-0__) + col(__TruncateAnyUDFChildren_1-0-1__) as __TruncateRootUDF_0-0-0__
    UDF foo:
    Expr = foo(col(b)) as __TruncateAnyUDFChildren_1-0-1__
    Passthrough Columns = col(__TruncateAnyUDFChildren_1-0-0__)
    Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
    Resource request = { num_cpus = 8, num_gpus = 1 }
      UDF foo:
      Expr = foo(col(a)) as __TruncateAnyUDFChildren_1-0-0__
      Passthrough Columns = col(b)
      Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
      Resource request = { num_cpus = 8, num_gpus = 1 }
        DummyScanOperator
        File schema = a#Int64, b#Int64
        Partitioning keys = []
        Output schema = a#Int64, b#Int64
"},
        )?;
        Ok(())
    }

    #[test]
    fn test_nested_with_column_same_names() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Int64)]);
        let scan_plan = dummy_scan_node(scan_op);
        let stacked_actor_pool_project_expr = create_actor_pool_udf(vec![
            resolved_col("a").add(create_actor_pool_udf(vec![resolved_col("a")])),
        ]);

        // Add a Projection with actor pool UDF and resource request
        // Project([foo(col("a") + foo(col("a"))).alias("c")])
        let project_plan = scan_plan
            .select(vec![
                resolved_col("a"),
                stacked_actor_pool_project_expr.alias("c"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
Project: col(a), col(c)
  UDF foo:
  Expr = foo(col(__TruncateRootUDF_0-1-0__)) as c
  Passthrough Columns = col(__TruncateRootUDF_0-1-0__), col(a)
  Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
  Resource request = { num_cpus = 8, num_gpus = 1 }
    Project: col(__TruncateRootUDF_0-1-0__), col(a)
      Project: col(a), col(__TruncateRootUDF_0-1-0__)
        Project: col(__TruncateAnyUDFChildren_1-1-0__), col(a), col(a) + col(__TruncateAnyUDFChildren_1-1-0__) as __TruncateRootUDF_0-1-0__
          Project: col(a), col(__TruncateAnyUDFChildren_1-1-0__)
            UDF foo:
            Expr = foo(col(a)) as __TruncateAnyUDFChildren_1-1-0__
            Passthrough Columns = col(a)
            Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
            Resource request = { num_cpus = 8, num_gpus = 1 }
              Project: col(a)
                DummyScanOperator
                File schema = a#Int64
                Partitioning keys = []
                Output schema = a#Int64
"},
        )?;
        Ok(())
    }

    #[test]
    fn test_stateless_expr_with_only_some_actor_pool_children() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Int64)]);
        let scan_plan = dummy_scan_node(scan_op);

        // (col("a") + col("a"))  +  foo(col("a"))
        let actor_pool_project_expr = resolved_col("a")
            .add(resolved_col("a"))
            .add(create_actor_pool_udf(vec![resolved_col("a")]))
            .alias("result");
        let project_plan = scan_plan
            .select(vec![resolved_col("a"), actor_pool_project_expr])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(a), col(result)
          Project: col(__TruncateAnyUDFChildren_0-1-0__), col(a), [col(a) + col(a)] + col(__TruncateAnyUDFChildren_0-1-0__) as result
            Project: col(a), col(__TruncateAnyUDFChildren_0-1-0__)
              UDF foo:
              Expr = foo(col(a)) as __TruncateAnyUDFChildren_0-1-0__
              Passthrough Columns = col(a)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                Project: col(a)
                  DummyScanOperator
                  File schema = a#Int64
                  Partitioning keys = []
                  Output schema = a#Int64
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_udf_input_overwritten_by_stateless_expr() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Int64)]);
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![
                create_actor_pool_udf(vec![resolved_col("a")]).alias("b"),
                resolved_col("a").add(lit(1)).alias("a"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(b), col(__SplitUDFs_0-0__) as a
          UDF foo:
          Expr = foo(col(a)) as b
          Passthrough Columns = col(a), col(__SplitUDFs_0-0__)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            Project: col(a), col(a) + lit(1) as __SplitUDFs_0-0__
              DummyScanOperator
              File schema = a#Int64
              Partitioning keys = []
              Output schema = a#Int64
        "},
        )?;
        Ok(())
    }

    /// Writing over a column that no UDF further up reads needs no internal name.
    #[test]
    fn test_overwritten_column_that_no_later_udf_reads() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Int64),
        ]);
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![
                create_actor_pool_udf(vec![resolved_col("a")]).alias("a"),
                resolved_col("b").add(lit(1)).alias("b"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(a), col(b)
          UDF foo:
          Expr = foo(col(a)) as a
          Passthrough Columns = col(b)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            Project: col(a), col(b) + lit(1) as b
              DummyScanOperator
              File schema = a#Int64, b#Int64
              Partitioning keys = []
              Output schema = a#Int64, b#Int64
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_udf_input_overwritten_by_earlier_udf() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("b", DataType::Utf8),
        ]);
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![
                create_actor_pool_udf(vec![resolved_col("b")]).alias("a"),
                create_actor_pool_udf(vec![resolved_col("a")]).alias("c"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(__SplitUDFs_0-0__) as a, col(c)
          UDF foo:
          Expr = foo(col(a)) as c
          Passthrough Columns = col(a), col(b), col(__SplitUDFs_0-0__)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            UDF foo:
            Expr = foo(col(b)) as __SplitUDFs_0-0__
            Passthrough Columns = col(a), col(b)
            Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
            Resource request = { num_cpus = 8, num_gpus = 1 }
              Project: col(a), col(b)
                DummyScanOperator
                File schema = a#Utf8, b#Utf8
                Partitioning keys = []
                Output schema = a#Utf8, b#Utf8
        "},
        )?;
        Ok(())
    }

    /// Only the output that hides a later UDF's input gets an internal name.
    #[test]
    fn test_udfs_that_swap_two_columns() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("b", DataType::Utf8),
        ]);
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![
                create_actor_pool_udf(vec![resolved_col("a")]).alias("b"),
                create_actor_pool_udf(vec![resolved_col("b")]).alias("a"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(__SplitUDFs_0-0__) as b, col(a)
          UDF foo:
          Expr = foo(col(b)) as a
          Passthrough Columns = col(b), col(__SplitUDFs_0-0__)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            UDF foo:
            Expr = foo(col(a)) as __SplitUDFs_0-0__
            Passthrough Columns = col(a), col(b)
            Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
            Resource request = { num_cpus = 8, num_gpus = 1 }
              Project: col(a), col(b)
                DummyScanOperator
                File schema = a#Utf8, b#Utf8
                Partitioning keys = []
                Output schema = a#Utf8, b#Utf8
        "},
        )?;
        Ok(())
    }

    /// Two calls of one expression under different parents each need a name of their own.
    #[test]
    fn test_udfs_under_different_parents() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("b", DataType::Utf8),
        ]);
        let expr = create_actor_pool_udf(vec![resolved_col("a")])
            .add(lit("x"))
            .add(create_actor_pool_udf(vec![resolved_col("b")]));
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![expr.alias("c")])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(c)
          Project: col(__TruncateAnyUDFChildren_0-0-0__), col(__TruncateAnyUDFChildren_0-0-1__), [col(__TruncateAnyUDFChildren_0-0-1__) + lit(\"x\")] + col(__TruncateAnyUDFChildren_0-0-0__) as c
            Project: col(__TruncateAnyUDFChildren_0-0-0__), col(__TruncateAnyUDFChildren_0-0-1__)
              UDF foo:
              Expr = foo(col(a)) as __TruncateAnyUDFChildren_0-0-1__
              Passthrough Columns = col(a), col(b), col(__TruncateAnyUDFChildren_0-0-0__)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                UDF foo:
                Expr = foo(col(b)) as __TruncateAnyUDFChildren_0-0-0__
                Passthrough Columns = col(a), col(b)
                Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
                Resource request = { num_cpus = 8, num_gpus = 1 }
                  Project: col(a), col(b)
                    DummyScanOperator
                    File schema = a#Utf8, b#Utf8
                    Partitioning keys = []
                    Output schema = a#Utf8, b#Utf8
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_input_column_with_an_internal_name() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Utf8),
            Field::new("__TruncateRootUDF_0-0-0__", DataType::Utf8),
        ]);
        let project_plan = dummy_scan_node(scan_op)
            .select(vec![
                create_actor_pool_udf(vec![resolved_col("a").add(lit("x"))]).alias("r"),
                resolved_col("__TruncateRootUDF_0-0-0__"),
            ])?
            .build();

        assert_optimized_plan_eq(
            project_plan,
            indoc! {"
        Project: col(r), col(__TruncateRootUDF_0-0-0__)
          UDF foo:
          Expr = foo(col(__TruncateRootUDF_0-0-0___)) as r
          Passthrough Columns = col(__TruncateRootUDF_0-0-0___), col(__TruncateRootUDF_0-0-0__)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            Project: col(__TruncateRootUDF_0-0-0___), col(__TruncateRootUDF_0-0-0__)
              Project: col(a) + lit(\"x\") as __TruncateRootUDF_0-0-0___, col(__TruncateRootUDF_0-0-0__)
                DummyScanOperator
                File schema = a#Utf8, __TruncateRootUDF_0-0-0__#Utf8
                Partitioning keys = []
                Output schema = a#Utf8, __TruncateRootUDF_0-0-0__#Utf8
        "},
        )?;
        Ok(())
    }

    /// Projection<-UDFProject prunes columns from the UDFProject
    #[test]
    fn test_projection_pushdown_into_udf_project() -> DaftResult<()> {
        use crate::ops::{Project, UDFProject};

        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Boolean),
            Field::new("c", DataType::Int64),
        ]);
        let scan_node = dummy_scan_node(scan_op);
        let mock_udf = create_actor_pool_udf(vec![resolved_col("c")]);

        // Select the `udf_results` column, so the UDFProject should apply column pruning to the other columns
        let udf_project = LogicalPlan::UDFProject(UDFProject::try_new(
            scan_node.build(),
            mock_udf.alias("udf_results"),
            vec![resolved_col("a"), resolved_col("b")],
        )?)
        .arced();
        let project = LogicalPlan::Project(Project::try_new(
            udf_project,
            vec![resolved_col("udf_results")],
        )?)
        .arced();

        assert_optimized_plan_eq_with_projection_pushdown(
            project,
            indoc! {"
        UDF foo:
        Expr = foo(col(c)) as udf_results
        Passthrough Columns = None
        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
        Resource request = { num_cpus = 8, num_gpus = 1 }
          DummyScanOperator
          File schema = a#Int64, b#Boolean, c#Int64
          Partitioning keys = []
          Projection pushdown = [c]
          Output schema = c#Int64
        "},
        )?;
        Ok(())
    }

    /// Projection<-UDFProject<-UDFProject prunes columns from both UDFProjects
    #[test]
    fn test_projection_pushdown_into_double_udf_project() -> DaftResult<()> {
        use crate::ops::{Project, UDFProject};

        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Boolean),
            Field::new("c", DataType::Int64),
        ]);
        let scan_node = dummy_scan_node(scan_op).build();
        let mock_udf = create_actor_pool_udf(vec![resolved_col("a")]);

        // Select the `udf_results` column, so the UDFProject should apply column pruning to the other columns
        let plan = LogicalPlan::UDFProject(UDFProject::try_new(
            scan_node,
            mock_udf.alias("udf_results_0"),
            vec![resolved_col("a"), resolved_col("b")],
        )?)
        .arced();

        let plan = LogicalPlan::UDFProject(UDFProject::try_new(
            plan,
            mock_udf.alias("udf_results_1"),
            vec![
                resolved_col("a"),
                resolved_col("b"),
                resolved_col("udf_results_0"),
            ],
        )?)
        .arced();

        let plan = LogicalPlan::Project(Project::try_new(
            plan,
            vec![resolved_col("udf_results_0"), resolved_col("udf_results_1")],
        )?)
        .arced();

        assert_optimized_plan_eq_with_projection_pushdown(
            plan,
            indoc! {"
        UDF foo:
        Expr = foo(col(a)) as udf_results_1
        Passthrough Columns = col(udf_results_0)
        Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
        Resource request = { num_cpus = 8, num_gpus = 1 }
          UDF foo:
          Expr = foo(col(a)) as udf_results_0
          Passthrough Columns = col(a)
          Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
          Resource request = { num_cpus = 8, num_gpus = 1 }
            DummyScanOperator
            File schema = a#Int64, b#Boolean, c#Int64
            Partitioning keys = []
            Projection pushdown = [a]
            Output schema = a#Int64
        "},
        )?;
        Ok(())
    }

    /// Projection<-UDFProject prunes UDFProject entirely if the UDF column is pruned
    #[test]
    fn test_projection_pushdown_into_udf_project_completely_removed() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Boolean),
            Field::new("c", DataType::Int64),
        ]);
        let mock_udf = create_actor_pool_udf(vec![resolved_col("c")]);
        let plan = dummy_scan_node(scan_op)
            .with_columns(vec![mock_udf.alias("udf_results")])?
            // Select only col("a"), so the udf is redundant and should be removed
            .select(vec![resolved_col("a")])?
            .build();

        // Optimized plan will push the projection all the way down into the scan
        assert_optimized_plan_eq_with_projection_pushdown(
            plan,
            indoc! {"
            DummyScanOperator
            File schema = a#Int64, b#Boolean, c#Int64
            Partitioning keys = []
            Projection pushdown = [a]
            Output schema = a#Int64
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_projection_pushdown_into_udf_and_reorder() -> DaftResult<()> {
        let mock_udf = create_actor_pool_udf(vec![resolved_col("c")]);

        let scan_op = dummy_scan_operator(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Int64),
            Field::new("c", DataType::Int64),
        ]);
        let plan = dummy_scan_node(scan_op)
            .with_columns(vec![mock_udf.alias("udf_results")])?
            .select(vec![
                resolved_col("a"),
                resolved_col("udf_results"),
                resolved_col("b"),
            ])?
            .build();

        assert_optimized_plan_eq(
            plan,
            indoc! {"
            Project: col(a), col(udf_results), col(b)
              Project: col(a), col(b), col(c), col(udf_results)
                UDF foo:
                Expr = foo(col(c)) as udf_results
                Passthrough Columns = col(a), col(b), col(c)
                Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
                Resource request = { num_cpus = 8, num_gpus = 1 }
                  Project: col(a), col(b), col(c)
                    DummyScanOperator
                    File schema = a#Int64, b#Int64, c#Int64
                    Partitioning keys = []
                    Output schema = a#Int64, b#Int64, c#Int64
        "},
        )?;
        Ok(())
    }

    #[test]
    fn test_split_udf_in_filter_top() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Int64)]);
        let scan_node = dummy_scan_node(scan_op);
        let udf = create_filter_udf(vec![resolved_col("a")]);
        let plan = scan_node.filter(udf)?.build();

        assert_optimized_plan_with_rules_repr_eq(
            plan,
            indoc! {"
        Project: col(a)
          Filter: col(__SplitUDFsFromFilters_udf_0__)
            UDF foo:
            Expr = foo(col(a)) as __SplitUDFsFromFilters_udf_0__
            Passthrough Columns = col(a)
            Properties = { batch_size = 32, on_error = raise, async = false, scalar = false }
            Resource request = { num_gpus = 0 }
              DummyScanOperator
              File schema = a#Int64
              Partitioning keys = []
              Output schema = a#Int64
        "},
            vec![RuleBatch::new(
                vec![
                    Box::new(SplitUDFsFromFilters::new()),
                    Box::new(SplitUDFs::new()),
                    Box::new(PushDownProjection::new()),
                ],
                RuleExecutionStrategy::Once,
            )],
        )?;
        Ok(())
    }

    #[test]
    fn test_split_udf_in_filter_middle() -> DaftResult<()> {
        let scan_op = dummy_scan_operator(vec![Field::new("a", DataType::Int64)]);
        let scan_node = dummy_scan_node(scan_op);
        let condition = create_actor_pool_udf(vec![resolved_col("a")]).not_eq(lit("hello"));
        let plan = scan_node.filter(condition)?.build();

        assert_optimized_plan_with_rules_repr_eq(
            plan,
            indoc! {r#"
        Project: col(a)
          Filter: col(__SplitUDFsFromFilters_udf_0__)
            Project: col(a), col(__TruncateAnyUDFChildren_0-1-0__) != lit("hello") as __SplitUDFsFromFilters_udf_0__
              UDF foo:
              Expr = foo(col(a)) as __TruncateAnyUDFChildren_0-1-0__
              Passthrough Columns = col(a)
              Properties = { concurrency = 8, on_error = raise, async = false, scalar = false }
              Resource request = { num_cpus = 8, num_gpus = 1 }
                DummyScanOperator
                File schema = a#Int64
                Partitioning keys = []
                Output schema = a#Int64
        "#},
            vec![RuleBatch::new(
                vec![
                    Box::new(SplitUDFsFromFilters::new()),
                    Box::new(SplitUDFs::new()),
                    Box::new(PushDownProjection::new()),
                ],
                RuleExecutionStrategy::Once,
            )],
        )?;
        Ok(())
    }
}
