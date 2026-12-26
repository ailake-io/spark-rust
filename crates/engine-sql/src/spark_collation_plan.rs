//! Collation semantics on logical plans (DataFrame API, and SQL over views
//! whose columns carry a collation in their field metadata): comparisons,
//! `IN`, `BETWEEN`, `LIKE`, `contains`/`startswith`/`endswith`, sort keys,
//! join keys, grouping/DISTINCT under a column's collation, the collation of
//! string-function results in the output schema, and Spark's error for an
//! indeterminate collation. SQL text is rewritten earlier
//! (`spark_collation::rewrite_collations`); what it produced (collation key
//! calls) has no collation here, so this pass leaves it alone.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ExprSchema, Result, ScalarValue, plan_err};
use datafusion::logical_expr::expr::{Alias, InList, Like, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Aggregate, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF};
use datafusion::optimizer::AnalyzerRule;

use crate::spark_collation::{
    COLLATE_INPUT, COLLATION_METADATA_KEY, CollateInput, CollationFunction, FOLD, INDETERMINATE, KEY,
};

#[derive(Debug, Default)]
pub(crate) struct SparkCollationRule;

#[derive(Clone, Copy, PartialEq)]
struct Collation {
    name: &'static str,
    explicit: bool,
}

const BINARY: &str = "UTF8_BINARY";
const PROPAGATING: [&str; 17] = [
    "upper", "lower", "trim", "ltrim", "rtrim", "btrim", "concat", "substring", "substr", "lpad", "rpad",
    "replace", "translate", "regexp_replace", "initcap", "reverse", "repeat",
];

fn intern(name: &str) -> Option<&'static str> {
    if name == INDETERMINATE {
        return Some(INDETERMINATE);
    }
    crate::spark_collation::canonical(name)
}

fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn combine(a: Option<Collation>, b: Option<Collation>) -> Result<Option<Collation>> {
    Ok(match (a, b) {
        (Some(a), Some(b)) if a.name != b.name => match (a.explicit, b.explicit) {
            (true, true) => {
                return plan_err!(
                    "[COLLATION_MISMATCH.EXPLICIT] Could not determine which collation to use for string functions and operators. Error occurred due to the mismatch between explicit collations: [\"STRING COLLATE {}\", \"STRING COLLATE {}\"]. Decide on a single explicit collation and remove others. SQLSTATE: 42P21",
                    a.name,
                    b.name
                );
            }
            (true, false) => Some(a),
            (false, true) => Some(b),
            (false, false) => Some(Collation { name: INDETERMINATE, explicit: false }),
        },
        (Some(a), Some(b)) => Some(if a.explicit { a } else { b }),
        (a, b) => a.or(b),
    })
}

fn literal_name(expr: Option<&Expr>) -> Option<&'static str> {
    match expr {
        Some(Expr::Literal(ScalarValue::Utf8(Some(name)), _)) => intern(name),
        _ => None,
    }
}

fn collation_of(expr: &Expr, schema: &DFSchema) -> Result<Option<Collation>> {
    Ok(match expr {
        Expr::Column(column) => match schema.field_from_column(column) {
            Ok(field) => match field.metadata().get(COLLATION_METADATA_KEY).and_then(|n| intern(n)) {
                Some(name) => Some(Collation { name, explicit: false }),
                None if is_text(field.data_type()) => Some(Collation { name: BINARY, explicit: false }),
                None => None,
            },
            Err(_) => None,
        },
        Expr::Alias(alias) => collation_of(&alias.expr, schema)?,
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::StringConcat, right }) => {
            combine(collation_of(left, schema)?, collation_of(right, schema)?)?
        }
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            if name == COLLATE_INPUT || name == "collate" {
                literal_name(function.args.get(1)).map(|name| Collation { name, explicit: true })
            } else if PROPAGATING.contains(&name) {
                let mut out = None;
                for arg in &function.args {
                    out = combine(out, collation_of(arg, schema)?)?;
                }
                out
            } else {
                None
            }
        }
        Expr::AggregateFunction(function)
            if matches!(function.func.name(), "min" | "max" | "first_value" | "last_value" | "any_value") =>
        {
            match function.params.args.first() {
                Some(arg) => collation_of(arg, schema)?,
                None => None,
            }
        }
        _ => None,
    })
}

fn udf(name: &'static str) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(CollationFunction::new(name)))
}

fn call(func: Arc<ScalarUDF>, expr: Expr, name: &str) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(func, vec![expr, Expr::Literal(ScalarValue::Utf8(Some(name.to_owned())), None)]))
}

fn key(expr: Expr, name: &str) -> Expr {
    call(udf(KEY), expr, name)
}

fn fold(expr: Expr, name: &str) -> Expr {
    call(udf(FOLD), expr, name)
}

fn collate_output(expr: Expr, name: &str) -> Expr {
    call(Arc::new(ScalarUDF::new_from_impl(CollateInput::new(COLLATE_INPUT))), expr, name)
}

fn folds(name: &str) -> bool {
    name == "UTF8_LCASE" || name.starts_with("UTF8_LCASE_") || name.contains("_CI") || name.contains("_AI")
}

fn spark_text(expr: &Expr) -> String {
    match expr {
        Expr::Column(column) => column.name.clone(),
        Expr::Alias(alias) => alias.name.clone(),
        Expr::Literal(
            ScalarValue::Utf8(Some(text)) | ScalarValue::Utf8View(Some(text)) | ScalarValue::LargeUtf8(Some(text)),
            _,
        ) => text.clone(),
        Expr::BinaryExpr(binary) => format!("({} {} {})", spark_text(&binary.left), binary.op, spark_text(&binary.right)),
        Expr::ScalarFunction(function) => format!(
            "{}({})",
            function.func.name(),
            function.args.iter().map(spark_text).collect::<Vec<_>>().join(", ")
        ),
        Expr::AggregateFunction(function) => format!(
            "{}({})",
            function.func.name(),
            function.params.args.iter().map(spark_text).collect::<Vec<_>>().join(", ")
        ),
        other => other.to_string(),
    }
}

/// Spark's name of `expr` once string literals take the collation they meet
/// (`(a = 'x' collate UTF8_LCASE)`, `concat(a, 'z' collate UTF8_LCASE)`).
fn collated_text(expr: &Expr, schema: &DFSchema, context: Option<&str>) -> Result<String> {
    let text = |e: &Expr, c: Option<&str>| collated_text(e, schema, c);
    let plain = |c: Option<Collation>| c.map(|c| c.name).filter(|n| *n != BINARY && *n != INDETERMINATE);
    Ok(match expr {
        Expr::Literal(
            ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)) | ScalarValue::LargeUtf8(Some(value)),
            _,
        ) => match context {
            Some(name) => format!("'{value}' collate {name}"),
            None => value.clone(),
        },
        Expr::BinaryExpr(binary) => {
            let shared = plain(combine(collation_of(&binary.left, schema)?, collation_of(&binary.right, schema)?)?);
            format!("({} {} {})", text(&binary.left, shared)?, binary.op, text(&binary.right, shared)?)
        }
        Expr::ScalarFunction(function) if PROPAGATING.contains(&function.func.name()) => {
            let shared = plain(collation_of(expr, schema)?);
            let args = function.args.iter().map(|a| text(a, shared)).collect::<Result<Vec<_>>>()?;
            format!("{}({})", function.func.name(), args.join(", "))
        }
        Expr::ScalarFunction(function) => {
            let args = function.args.iter().map(|a| text(a, None)).collect::<Result<Vec<_>>>()?;
            format!("{}({})", function.func.name(), args.join(", "))
        }
        other => spark_text(other),
    })
}

/// The root projection's automatic names (those equal to the plain text of
/// their expression) get the collated literal spelling; no plan node refers
/// to the root's names, so renaming is safe there only.
fn rename_root(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(projection) = &plan else {
        return Ok(plan);
    };
    let schema = projection.input.schema().clone();
    let mut changed = false;
    let mut exprs = Vec::with_capacity(projection.expr.len());
    for expr in &projection.expr {
        if let Expr::Alias(alias) = expr {
            let original = strip_keys(&alias.expr);
            if plain_text(&original) == alias.name {
                let name = collated_text(&original, &schema, None)?;
                if name != alias.name {
                    changed = true;
                    exprs.push(Expr::Alias(Alias::new(alias.expr.as_ref().clone(), alias.relation.clone(), name)));
                    continue;
                }
            }
        }
        exprs.push(expr.clone());
    }
    if !changed {
        return Ok(plan);
    }
    Ok(LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new(exprs, projection.input.clone())?))
}

/// `expr` without the collation key/fold/output calls this pass added.
fn strip_keys(expr: &Expr) -> Expr {
    let expr = match expr {
        Expr::ScalarFunction(f) if f.func.name() == COLLATE_INPUT && f.args.len() == 2 => &f.args[0],
        other => other,
    };
    expr.clone()
        .transform_up(|e| match e {
            Expr::ScalarFunction(f) if matches!(f.func.name(), KEY | FOLD) => {
                Ok(Transformed::yes(f.args.into_iter().next().unwrap_or(Expr::Literal(ScalarValue::Null, None))))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| expr.clone())
}

/// Plain Spark text of `expr` (literals unquoted), as Connect names it.
fn plain_text(expr: &Expr) -> String {
    match expr {
        Expr::BinaryExpr(binary) => format!("({} {} {})", plain_text(&binary.left), binary.op, plain_text(&binary.right)),
        Expr::ScalarFunction(function) => format!(
            "{}({})",
            function.func.name(),
            function.args.iter().map(plain_text).collect::<Vec<_>>().join(", ")
        ),
        other => spark_text(other),
    }
}

fn indeterminate(expr: &Expr) -> Result<Transformed<Expr>> {
    plan_err!(
        "[INDETERMINATE_COLLATION_IN_EXPRESSION] Data type of \"{}\" has indeterminate collation. Use COLLATE clause to set the collation explicitly. SQLSTATE: 42P22",
        spark_text(expr)
    )
}

/// The non-binary collation shared by `exprs` (error when indeterminate).
fn shared(exprs: &[&Expr], schema: &DFSchema, whole: &Expr) -> Result<Option<&'static str>> {
    let mut out = None;
    for expr in exprs {
        out = combine(out, collation_of(expr, schema)?)?;
    }
    match out {
        Some(c) if c.name == INDETERMINATE => indeterminate(whole).map(|_| None),
        Some(c) if c.name != BINARY => Ok(Some(c.name)),
        _ => Ok(None),
    }
}

/// Comparisons and string predicates under their inputs' collation.
fn rewrite(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) =>
        {
            let whole = Expr::BinaryExpr(BinaryExpr { left: left.clone(), op, right: right.clone() });
            match shared(&[&left, &right], schema, &whole)? {
                Some(name) => Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                    left: Box::new(key(*left, name)),
                    op,
                    right: Box::new(key(*right, name)),
                }))),
                None => Ok(Transformed::no(whole)),
            }
        }
        Expr::InList(InList { expr: item, list, negated }) => {
            let whole = Expr::InList(InList { expr: item.clone(), list: list.clone(), negated });
            let mut all: Vec<&Expr> = vec![&item];
            all.extend(list.iter());
            match shared(&all, schema, &whole)? {
                Some(name) => Ok(Transformed::yes(Expr::InList(InList {
                    expr: Box::new(key(*item, name)),
                    list: list.into_iter().map(|e| key(e, name)).collect(),
                    negated,
                }))),
                None => Ok(Transformed::no(whole)),
            }
        }
        Expr::Like(like) if !like.case_insensitive => {
            let whole = Expr::Like(like.clone());
            match shared(&[&like.expr, &like.pattern], schema, &whole)?.filter(|n| folds(n)) {
                Some(name) => Ok(Transformed::yes(Expr::Like(Like {
                    expr: Box::new(fold(*like.expr, name)),
                    pattern: Box::new(fold(*like.pattern, name)),
                    ..like
                }))),
                None => Ok(Transformed::no(whole)),
            }
        }
        Expr::ScalarFunction(function)
            if matches!(function.func.name(), "contains" | "starts_with" | "ends_with" | "startswith" | "endswith")
                && function.args.len() == 2 =>
        {
            let whole = Expr::ScalarFunction(function.clone());
            let refs: Vec<&Expr> = function.args.iter().collect();
            match shared(&refs, schema, &whole)?.filter(|n| folds(n)) {
                Some(name) => Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
                    func: function.func,
                    args: function.args.into_iter().map(|e| fold(e, name)).collect(),
                }))),
                None => Ok(Transformed::no(whole)),
            }
        }
        Expr::ScalarFunction(function) if function.func.name() != "concat" && PROPAGATING.contains(&function.func.name()) => {
            let whole = Expr::ScalarFunction(function);
            match collation_of(&whole, schema)? {
                Some(c) if c.name == INDETERMINATE => indeterminate(&whole),
                _ => Ok(Transformed::no(whole)),
            }
        }
        other => Ok(Transformed::no(other)),
    }
}

fn keyed(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    Ok(match collation_of(&expr, schema)? {
        Some(c) if c.name != BINARY && c.name != INDETERMINATE => key(expr, c.name),
        _ => expr,
    })
}

/// GROUP BY a collated key: group by its collation key and output one of the
/// group's values (`first_value`), as Spark does.
fn rewrite_aggregate(aggregate: Aggregate) -> Result<Transformed<LogicalPlan>> {
    let schema = aggregate.input.schema().clone();
    let collated: Vec<Option<&'static str>> = aggregate
        .group_expr
        .iter()
        .map(|e| {
            Ok(collation_of(e, &schema)?.map(|c| c.name).filter(|n| *n != BINARY && *n != INDETERMINATE))
        })
        .collect::<Result<_>>()?;
    // collect_list/collect_set of collated strings: `array<string collate X>`.
    let elements: Vec<Option<&'static str>> = aggregate
        .aggr_expr
        .iter()
        .map(|e| {
            let inner = match e {
                Expr::Alias(alias) => alias.expr.as_ref(),
                other => other,
            };
            Ok(match inner {
                // Spark refuses collect_set over a collated (non-binary) string.
                Expr::AggregateFunction(f)
                    if (f.func.name() == "collect_set" || (f.func.name() == "array_agg" && f.params.distinct))
                        && f.params.args.first().is_some_and(|arg| {
                            collation_of(arg, &schema)
                                .ok()
                                .flatten()
                                .is_some_and(|c| c.name != BINARY && c.name != INDETERMINATE)
                        }) =>
                {
                    let name = match e {
                        Expr::Alias(alias) => alias.name.clone(),
                        other => spark_text(other),
                    };
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] Cannot resolve \"{name}\" due to data type mismatch: The input of `collect_set` can't be \"MAP\" or \"COLLATED STRING\" type data. SQLSTATE: 42K09"
                    );
                }
                Expr::AggregateFunction(f)
                    if matches!(f.func.name(), "array_agg" | "collect_list" | "collect_set") =>
                {
                    match f.params.args.first() {
                        Some(arg) => collation_of(arg, &schema)?.map(|c| c.name).filter(|n| *n != BINARY),
                        None => None,
                    }
                }
                _ => None,
            })
        })
        .collect::<Result<_>>()?;
    if (collated.iter().all(Option::is_none) && elements.iter().all(Option::is_none))
        || aggregate.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_)))
    {
        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
    }
    let output = aggregate.schema.clone();
    let groups = aggregate.group_expr.len();
    let mut group_expr = Vec::with_capacity(groups);
    let mut aggr_expr = aggregate.aggr_expr.clone();
    for (index, (expr, collation)) in aggregate.group_expr.iter().zip(&collated).enumerate() {
        match collation {
            Some(name) => {
                group_expr.push(key(expr.clone(), name).alias(format!("__collation_key_{index}")));
                aggr_expr.push(
                    datafusion::functions_aggregate::expr_fn::first_value(expr.clone(), vec![])
                        .alias(format!("__collation_value_{index}")),
                );
            }
            None => group_expr.push(expr.clone()),
        }
    }
    let grouped = LogicalPlan::Aggregate(Aggregate::try_new(aggregate.input, group_expr, aggr_expr)?);
    let mut projection = Vec::with_capacity(output.fields().len());
    for (index, (qualifier, field)) in output.iter().enumerate() {
        let source = match collated.get(index).copied().flatten() {
            Some(name) => collate_output(
                Expr::Column(Column::new_unqualified(format!("__collation_value_{index}"))),
                name,
            ),
            None if index < groups => Expr::Column(grouped.schema().columns()[index].clone()),
            None => {
                let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
                match elements.get(index - groups).copied().flatten() {
                    Some(name) => call(Arc::new(ScalarUDF::new_from_impl(CollateElements::new())), column, name),
                    None => column,
                }
            }
        };
        projection.push(Expr::Alias(Alias::new(source, qualifier.cloned(), field.name())));
    }
    Ok(Transformed::yes(LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new(
        projection,
        Arc::new(grouped),
    )?)))
}

/// `spark_collate_elements(list, name)`: the list's string elements take
/// the collation (field metadata on the element, data unchanged).
#[derive(Debug, PartialEq, Eq, Hash)]
struct CollateElements {
    signature: datafusion::logical_expr::Signature,
}

impl CollateElements {
    fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(2, datafusion::logical_expr::Volatility::Immutable),
        }
    }

    fn element(field: &datafusion::arrow::datatypes::FieldRef, name: Option<&str>) -> datafusion::arrow::datatypes::FieldRef {
        let mut metadata = field.metadata().clone();
        if let Some(name) = name {
            metadata.insert(COLLATION_METADATA_KEY.to_owned(), name.to_owned());
        }
        Arc::new(field.as_ref().clone().with_metadata(metadata))
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for CollateElements {
    fn name(&self) -> &str {
        "spark_collate_elements"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let field = &args.arg_fields[0];
        let name = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => intern(name),
            _ => None,
        };
        let data_type = match field.data_type() {
            DataType::List(element) => DataType::List(Self::element(element, name)),
            DataType::LargeList(element) => DataType::LargeList(Self::element(element, name)),
            other => other.clone(),
        };
        Ok(Arc::new(field.as_ref().clone().with_data_type(data_type)))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, ListArray};
        use datafusion::logical_expr::ColumnarValue;
        let DataType::List(element) = args.return_field.data_type() else {
            return Ok(args.args[0].clone());
        };
        let array = args.args[0].to_array(args.number_rows)?;
        let list = array.as_list::<i32>();
        let retagged = ListArray::new(element.clone(), list.offsets().clone(), list.values().clone(), list.nulls().cloned());
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&retagged, 0)?),
            ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(retagged)),
        })
    }
}

fn uses_collations(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        let collated = node.schema().fields().iter().any(|f| f.metadata().contains_key(COLLATION_METADATA_KEY))
            || node.expressions().iter().any(|e| {
                e.exists(|e| {
                    Ok(matches!(e, Expr::ScalarFunction(f) if f.func.name() == COLLATE_INPUT || f.func.name() == "collate"))
                })
                .unwrap_or(false)
            });
        found |= collated;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

impl AnalyzerRule for SparkCollationRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        if !uses_collations(&plan) {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|plan| {
            let plan = plan.recompute_schema()?;
            let plan = match plan {
                LogicalPlan::Distinct(datafusion::logical_expr::Distinct::All(input))
                    if input.schema().fields().iter().any(|f| {
                        f.metadata().get(COLLATION_METADATA_KEY).is_some_and(|n| n != BINARY)
                    }) =>
                {
                    let groups: Vec<Expr> = input.schema().columns().into_iter().map(Expr::Column).collect();
                    let aggregate = Aggregate::try_new(input, groups, vec![])?;
                    return rewrite_aggregate(aggregate);
                }
                LogicalPlan::Aggregate(aggregate) => {
                    let rewritten = rewrite_aggregate(aggregate)?;
                    if rewritten.transformed {
                        return Ok(rewritten);
                    }
                    rewritten.data
                }
                other => other,
            };
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            let top_keys = matches!(plan, LogicalPlan::Sort(_) | LogicalPlan::Join(_));
            let projection = matches!(plan, LogicalPlan::Projection(_));
            let rewritten = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let mut out = expr.transform_up(|e| rewrite(e, &schema))?;
                if top_keys && matches!(out.data, Expr::Column(_) | Expr::ScalarFunction(_) | Expr::Alias(_)) {
                    let before = out.data.clone();
                    let after = keyed(out.data, &schema)?;
                    let changed = out.transformed || after != before;
                    out = Transformed::new_transformed(after, changed);
                }
                if projection {
                    // array(a, ...) of collated strings: the elements keep it.
                    let inner = match &out.data {
                        Expr::Alias(alias) => alias.expr.as_ref(),
                        other => other,
                    };
                    if let Expr::ScalarFunction(f) = inner {
                        if matches!(f.func.name(), "make_array" | "array") {
                            let mut shared_collation = None;
                            for arg in &f.args {
                                shared_collation = combine(shared_collation, collation_of(arg, &schema)?)?;
                            }
                            if let Some(c) = shared_collation.filter(|c| c.name != BINARY) {
                                let wrap = |e: Expr| call(Arc::new(ScalarUDF::new_from_impl(CollateElements::new())), e, c.name);
                                out = Transformed::yes(match out.data {
                                    Expr::Alias(alias) => Expr::Alias(Alias::new(wrap(*alias.expr), alias.relation, alias.name)),
                                    other => wrap(other),
                                });
                            }
                        }
                    }
                    // A string function's result keeps its collation in the schema.
                    let carries = out
                        .data
                        .to_field(&schema)
                        .map(|(_, f)| f.metadata().contains_key(COLLATION_METADATA_KEY))
                        .unwrap_or(true);
                    if !carries {
                        if let Some(c) = collation_of(&out.data, &schema)? {
                            if c.name != BINARY {
                                out = Transformed::yes(match out.data {
                                    Expr::Alias(alias) => Expr::Alias(Alias::new(
                                        collate_output(*alias.expr, c.name),
                                        alias.relation,
                                        alias.name,
                                    )),
                                    other => collate_output(other, c.name),
                                });
                            }
                        }
                    }
                }
                Ok(out.update_data(|e| name.restore(e)))
            })?;
            if rewritten.transformed {
                Ok(Transformed::yes(rewritten.data.recompute_schema()?))
            } else {
                Ok(rewritten)
            }
        })
        .map(|t| t.data)
        .and_then(rename_root)
    }

    fn name(&self) -> &str {
        "spark_collation"
    }
}
