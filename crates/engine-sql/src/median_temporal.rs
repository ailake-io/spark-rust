//! Temporal half of Spark's continuous `median` aggregate.
//!
//! DataFusion's built-in median accepts numeric values only. Spark also accepts
//! ANSI year-month/day-time intervals and TIME. This UDAF is intentionally
//! registered under an internal name; the SQL analyzer should rewrite
//! `median(x)` to `spark_temporal_median(x)` only when `x` has one of these
//! temporal types, leaving DataFusion's numeric median untouched.

use std::mem::size_of_val;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::logical_plan::Aggregate;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Expr, ExprSchemable, LogicalPlan, Signature,
    TypeSignature, Volatility,
};
use sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, ObjectNamePart, Query,
    SelectItem, SetExpr, TableFactor, Visit, VisitMut, Visitor, VisitorMut,
};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkTemporalMedianFunction {
    signature: Signature,
}

/// Rewrites temporal SQL queries before DataFusion resolves the numeric-only
/// built-in `median` signature. The query-level temporal guard keeps ordinary
/// numeric median calls on DataFusion's implementation. Registered table
/// schemas supply temporal column names because SQL parsing alone cannot infer
/// catalog column types.
pub(crate) fn rewrite_temporal_median_sql_with_columns(
    sql: &str,
    registered_temporal_columns: &std::collections::HashMap<
        String,
        std::collections::HashSet<String>,
    >,
) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    let mut columns = TemporalColumnCollector {
        columns: TemporalColumns::default(),
        registered_temporal_columns: registered_temporal_columns
            .iter()
            .map(|(table, names)| {
                (
                    normalize_identifier(table),
                    names
                        .iter()
                        .map(|name| normalize_identifier(name))
                        .collect(),
                )
            })
            .collect(),
    };
    // CTEs can project aliases over other CTEs (or over derived table values).
    // Revisit until no newly inferred temporal output names are discovered.
    loop {
        let previous_count = columns.columns.inferred_names.len();
        let _ = statements.visit(&mut columns);
        if columns.columns.inferred_names.len() == previous_count {
            break;
        }
    }
    let mut rewriter = TemporalMedianSqlRewriter {
        temporal_columns: columns.columns,
        changed: false,
    };
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct TemporalColumnCollector {
    columns: TemporalColumns,
    registered_temporal_columns:
        std::collections::HashMap<String, std::collections::HashSet<String>>,
}

#[derive(Clone, Default)]
struct TemporalColumns {
    inferred_names: std::collections::HashSet<String>,
    relations: std::collections::HashMap<String, std::collections::HashSet<String>>,
}

impl TemporalColumns {
    fn contains_unqualified(&self, name: &str) -> bool {
        let normalized = normalize_identifier(name);
        self.inferred_names.contains(&normalized)
            || self
                .relations
                .values()
                .filter(|columns| columns.contains(&normalized))
                .count()
                == 1
    }

    fn contains_compound(&self, identifiers: &[sqlparser::ast::Ident]) -> bool {
        let Some(column) = identifiers.last() else {
            return false;
        };
        let column = normalize_identifier(&column.value);
        let qualifiers = identifiers[..identifiers.len() - 1]
            .iter()
            .map(|identifier| normalize_identifier(&identifier.value))
            .collect::<Vec<_>>();
        let full_qualifier = qualifiers.join(".");
        if let Some(columns) = self.relations.get(&full_qualifier) {
            return columns.contains(&column);
        }
        if let Some(simple_qualifier) = qualifiers.last() {
            if let Some(columns) = self.relations.get(simple_qualifier) {
                return columns.contains(&column);
            }
        }
        self.inferred_names.contains(&column)
    }
}

impl TemporalColumnCollector {
    fn collect_projected_columns(
        &mut self,
        body: &SetExpr,
        column_aliases: &[sqlparser::ast::TableAliasColumnDef],
    ) {
        let SetExpr::Select(select) = body else {
            return;
        };
        for (index, item) in select.projection.iter().enumerate() {
            let (expression, source_name, output_name) = match item {
                SelectItem::ExprWithAlias { expr, alias } => {
                    (Some(expr), None, Some(alias.value.as_str()))
                }
                SelectItem::UnnamedExpr(SqlExpr::Identifier(identifier)) => (
                    None,
                    Some(identifier.value.as_str()),
                    Some(identifier.value.as_str()),
                ),
                SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                    let Some(identifier) = parts.last() else {
                        continue;
                    };
                    (
                        None,
                        Some(identifier.value.as_str()),
                        Some(identifier.value.as_str()),
                    )
                }
                _ => continue,
            };
            let output_name = column_aliases
                .get(index)
                .map(|column| column.name.value.as_str())
                .or(output_name);
            if let Some(output_name) = output_name {
                if expression
                    .is_some_and(|expression| is_temporal_expression(expression, &self.columns))
                    || source_name.is_some_and(|name| {
                        self.columns
                            .inferred_names
                            .contains(&normalize_identifier(name))
                    })
                {
                    self.columns
                        .inferred_names
                        .insert(normalize_identifier(output_name));
                }
            }
        }
    }
}

impl Visitor for TemporalColumnCollector {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.collect_projected_columns(&cte.query.body, &cte.alias.columns);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, alias, .. } = factor {
            let normalized_name = normalize_identifier(&name.to_string());
            let simple_name = name
                .0
                .last()
                .map(ToString::to_string)
                .map(|name| normalize_identifier(&name));
            let temporal_names = self
                .registered_temporal_columns
                .get(&normalized_name)
                .or_else(|| {
                    simple_name
                        .as_ref()
                        .and_then(|name| self.registered_temporal_columns.get(name))
                });
            if let Some(temporal_names) = temporal_names {
                let relation = alias
                    .as_ref()
                    .map(|alias| normalize_identifier(&alias.name.value))
                    .or(simple_name)
                    .unwrap_or(normalized_name);
                self.columns
                    .relations
                    .insert(relation, temporal_names.clone());
            }
            return ControlFlow::Continue(());
        }
        let TableFactor::Derived {
            subquery, alias, ..
        } = factor
        else {
            return ControlFlow::Continue(());
        };
        match subquery.body.as_ref() {
            SetExpr::Values(values) => {
                let Some(alias) = alias else {
                    return ControlFlow::Continue(());
                };
                for (index, column) in alias.columns.iter().enumerate() {
                    if values.rows.iter().any(|row| {
                        row.get(index).is_some_and(|expression| {
                            is_temporal_expression(expression, &self.columns)
                        })
                    }) {
                        self.columns
                            .inferred_names
                            .insert(normalize_identifier(&column.name.value));
                    }
                }
            }
            SetExpr::Select(select) => {
                for (index, item) in select.projection.iter().enumerate() {
                    let (expression, source_name, output_name) = match item {
                        SelectItem::ExprWithAlias { expr, alias } => {
                            (Some(expr), None, alias.value.as_str())
                        }
                        SelectItem::UnnamedExpr(SqlExpr::Identifier(identifier)) => (
                            None,
                            Some(identifier.value.as_str()),
                            identifier.value.as_str(),
                        ),
                        SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                            let Some(identifier) = parts.last() else {
                                continue;
                            };
                            (
                                None,
                                Some(identifier.value.as_str()),
                                identifier.value.as_str(),
                            )
                        }
                        _ => continue,
                    };
                    let output_name = alias
                        .as_ref()
                        .and_then(|alias| alias.columns.get(index))
                        .map(|column| column.name.value.as_str())
                        .unwrap_or(output_name);
                    if expression
                        .is_some_and(|expression| is_temporal_expression(expression, &self.columns))
                        || source_name.is_some_and(|name| {
                            self.columns
                                .inferred_names
                                .contains(&normalize_identifier(name))
                        })
                    {
                        self.columns
                            .inferred_names
                            .insert(normalize_identifier(output_name));
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

struct TemporalMedianSqlRewriter {
    temporal_columns: TemporalColumns,
    changed: bool,
}

impl VisitorMut for TemporalMedianSqlRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut SqlExpr) -> ControlFlow<Self::Break> {
        let SqlExpr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let rewrite = function
            .name
            .0
            .last()
            .is_some_and(|part| matches!(part, ObjectNamePart::Identifier(name) if name.value.eq_ignore_ascii_case("median")))
            && function_has_temporal_argument(function, &self.temporal_columns);
        let Some(ObjectNamePart::Identifier(name)) = function.name.0.last_mut() else {
            return ControlFlow::Continue(());
        };
        if rewrite {
            name.value = "spark_temporal_median".to_owned();
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

fn function_has_temporal_argument(
    function: &sqlparser::ast::Function,
    temporal_columns: &TemporalColumns,
) -> bool {
    let FunctionArguments::List(arguments) = &function.args else {
        return false;
    };
    arguments.args.iter().any(|argument| {
        let expression = match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expression))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(expression),
                ..
            }
            | FunctionArg::ExprNamed {
                arg: FunctionArgExpr::Expr(expression),
                ..
            } => expression,
            _ => return false,
        };
        is_temporal_expression(expression, temporal_columns)
    })
}

fn is_temporal_expression(expression: &SqlExpr, temporal_columns: &TemporalColumns) -> bool {
    let mut detector = TemporalExpressionDetector {
        temporal_columns,
        found: false,
    };
    let _ = expression.visit(&mut detector);
    detector.found
}

struct TemporalExpressionDetector<'a> {
    temporal_columns: &'a TemporalColumns,
    found: bool,
}

impl Visitor for TemporalExpressionDetector<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &SqlExpr) -> ControlFlow<Self::Break> {
        let is_temporal = match expression {
            SqlExpr::Interval(_) => true,
            SqlExpr::TypedString(value) => is_temporal_sql_type(&value.data_type),
            SqlExpr::Cast { data_type, .. } => is_temporal_sql_type(data_type),
            SqlExpr::Identifier(identifier) => self
                .temporal_columns
                .contains_unqualified(&identifier.value),
            SqlExpr::CompoundIdentifier(identifiers) => {
                self.temporal_columns.contains_compound(identifiers)
            }
            _ => false,
        };
        if is_temporal {
            self.found = true;
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

fn normalize_identifier(identifier: &str) -> String {
    identifier.to_ascii_lowercase()
}

fn is_temporal_sql_type(data_type: &sqlparser::ast::DataType) -> bool {
    matches!(
        data_type,
        sqlparser::ast::DataType::Time(..) | sqlparser::ast::DataType::Interval { .. }
    )
}

impl SparkTemporalMedianFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkTemporalMedianFunction {
    fn name(&self) -> &str {
        "spark_temporal_median"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [data_type] = args else {
            return Err(DataFusionError::Plan(format!(
                "median expects one argument, got {}",
                args.len()
            )));
        };
        if is_temporal_type(data_type) {
            Ok(data_type.clone())
        } else {
            Err(DataFusionError::Plan(format!(
                "spark_temporal_median requires an ANSI interval or TIME value, got {data_type}"
            )))
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let [field] = fields else {
            return Err(DataFusionError::Plan(
                "median expects one argument".to_owned(),
            ));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[field.data_type().clone()])?,
            true,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let input = args
            .input_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("median requires a value argument".to_owned()))?;
        let values = DataType::List(Arc::new(Field::new(
            "item",
            input.data_type().clone(),
            false,
        )));
        Ok(vec![Arc::new(Field::new(
            format!("{}_values", args.name),
            values,
            false,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let return_type = args.return_type().clone();
        if !is_temporal_type(&return_type) {
            return Err(DataFusionError::Plan(format!(
                "spark_temporal_median requires an ANSI interval or TIME value, got {return_type}"
            )));
        }
        Ok(Box::new(TemporalMedianAccumulator {
            return_type,
            values: Vec::new(),
        }))
    }
}

fn is_temporal_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
            | DataType::Interval(IntervalUnit::MonthDayNano)
            | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
    )
}

/// Rewrites only temporal `median` aggregates to the native interval/TIME UDAF.
/// Numeric median remains DataFusion's existing implementation.
pub(crate) fn rewrite_temporal_median(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(plan
        .transform_down_with_subqueries(|plan| {
            let LogicalPlan::Aggregate(aggregate) = plan else {
                return Ok(Transformed::no(plan));
            };
            let input_schema = aggregate.input.schema();
            let mut changed = false;
            let aggregate_expressions = aggregate
                .aggr_expr
                .iter()
                .cloned()
                .map(|expression| {
                    expression
                        .transform_up(|expression| {
                            let Expr::AggregateFunction(mut function) = expression else {
                                return Ok(Transformed::no(expression));
                            };
                            if !function.func.name().eq_ignore_ascii_case("median")
                                || function.params.args.len() != 1
                            {
                                return Ok(Transformed::no(Expr::AggregateFunction(function)));
                            }
                            let data_type =
                                function.params.args[0].get_type(input_schema.as_ref())?;
                            if !is_temporal_type(&data_type) {
                                return Ok(Transformed::no(Expr::AggregateFunction(function)));
                            }
                            function.func = Arc::new(AggregateUDF::new_from_impl(
                                SparkTemporalMedianFunction::new(),
                            ));
                            changed = true;
                            Ok(Transformed::yes(Expr::AggregateFunction(function)))
                        })
                        .map(|transformed| transformed.data)
                })
                .collect::<Result<Vec<_>>>()?;
            if !changed {
                return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
            }
            let aggregate = Aggregate::try_new_with_schema(
                aggregate.input,
                aggregate.group_expr,
                aggregate_expressions,
                aggregate.schema,
            )?;
            Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
        })?
        .data)
}

#[derive(Debug)]
struct TemporalMedianAccumulator {
    return_type: DataType,
    values: Vec<ScalarValue>,
}

impl TemporalMedianAccumulator {
    fn push(&mut self, value: ScalarValue) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        if self.values.len() == 1_000_000 {
            return Err(DataFusionError::Execution(
                "median exceeds the local value limit of 1000000".to_owned(),
            ));
        }
        self.values.push(value);
        Ok(())
    }

    fn sorted(&self) -> Vec<ScalarValue> {
        let mut values = self.values.clone();
        values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        values
    }

    fn median(&self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let values = self.sorted();
        let interval_basis = interval_basis(&values);
        let middle = values.len() / 2;
        if values.len() % 2 == 1 {
            return Ok(values[middle].clone());
        }
        let lower = coordinate(&values[middle - 1], interval_basis)?;
        let upper = coordinate(&values[middle], interval_basis)?;
        // Spark interpolates the complete value at p = 0.5, then truncates the
        // result toward zero to the interval/TIME storage precision. Truncating
        // the delta first is incorrect for negative values and intervals that
        // cross zero (for example, (-3 + 2) / 2 is 0, not -3 + 5 / 2 = -1).
        let midpoint = lower
            .checked_add(upper)
            .ok_or_else(|| DataFusionError::Execution("median midpoint overflow".into()))?
            / 2;
        scalar_from_coordinate(&self.return_type, midpoint, interval_basis)
    }
}

#[derive(Clone, Copy)]
enum IntervalBasis {
    YearMonth,
    DayTime,
}

fn interval_basis(values: &[ScalarValue]) -> IntervalBasis {
    if values.iter().any(|value| {
        matches!(value, ScalarValue::IntervalMonthDayNano(Some(value)) if value.months != 0)
    }) {
        IntervalBasis::YearMonth
    } else if values.iter().any(|value| {
        matches!(value, ScalarValue::IntervalMonthDayNano(Some(value)) if value.days != 0 || value.nanoseconds != 0)
    }) {
        IntervalBasis::DayTime
    } else {
        IntervalBasis::YearMonth
    }
}

fn coordinate(value: &ScalarValue, interval_basis: IntervalBasis) -> Result<i128> {
    let invalid =
        || DataFusionError::Internal(format!("unexpected temporal median value {value:?}"));
    Ok(match value {
        ScalarValue::IntervalYearMonth(Some(months)) => i128::from(*months),
        ScalarValue::IntervalDayTime(Some(packed)) => {
            i128::from(packed.days) * 86_400_000 + i128::from(packed.milliseconds)
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) => match interval_basis {
            IntervalBasis::YearMonth if value.days == 0 && value.nanoseconds == 0 => {
                i128::from(value.months)
            }
            IntervalBasis::DayTime if value.months == 0 => {
                i128::from(value.days) * 86_400_000_000_000 + i128::from(value.nanoseconds)
            }
            _ => return Err(invalid()),
        },
        ScalarValue::Time32Second(Some(value)) => i128::from(*value),
        ScalarValue::Time32Millisecond(Some(value)) => i128::from(*value),
        ScalarValue::Time64Microsecond(Some(value)) => i128::from(*value),
        ScalarValue::Time64Nanosecond(Some(value)) => i128::from(*value),
        _ => return Err(invalid()),
    })
}

fn scalar_from_coordinate(
    data_type: &DataType,
    value: i128,
    interval_basis: IntervalBasis,
) -> Result<ScalarValue> {
    let overflow = || DataFusionError::Execution(format!("median result overflows {data_type}"));
    Ok(match data_type {
        DataType::Interval(IntervalUnit::YearMonth) => {
            ScalarValue::IntervalYearMonth(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let day_ms = 86_400_000_i128;
            let days = value / day_ms;
            let millis = value % day_ms;
            ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(
                    i32::try_from(days).map_err(|_| overflow())?,
                    i32::try_from(millis).map_err(|_| overflow())?,
                ),
            ))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => match interval_basis {
            IntervalBasis::YearMonth => ScalarValue::IntervalMonthDayNano(Some(
                datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                    i32::try_from(value).map_err(|_| overflow())?,
                    0,
                    0,
                ),
            )),
            IntervalBasis::DayTime => {
                let day_ns = 86_400_000_000_000_i128;
                let days = value / day_ns;
                let nanos = value % day_ns;
                ScalarValue::IntervalMonthDayNano(Some(
                    datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                        0,
                        i32::try_from(days).map_err(|_| overflow())?,
                        i64::try_from(nanos).map_err(|_| overflow())?,
                    ),
                ))
            }
        },
        DataType::Time32(TimeUnit::Second) => {
            ScalarValue::Time32Second(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some(i32::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(Some(i64::try_from(value).map_err(|_| overflow())?))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            ScalarValue::Time64Nanosecond(Some(i64::try_from(value).map_err(|_| overflow())?))
        }
        _ => {
            return Err(DataFusionError::Internal(format!(
                "unsupported temporal median result type {data_type}"
            )));
        }
    })
}

impl Accumulator for TemporalMedianAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "median expects one input array, got {}",
                arrays.len()
            )));
        };
        for row in 0..values.len() {
            self.push(ScalarValue::try_from_array(values, row)?)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.median()
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<ScalarValue>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::List(ScalarValue::new_list(
            &self.values,
            &self.return_type,
            false,
        ))])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [state] = arrays else {
            return Err(DataFusionError::Internal(
                "median merge expects one values state".to_owned(),
            ));
        };
        let state = state
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("median state was not a list".to_owned()))?;
        for row in 0..state.len() {
            if state.is_null(row) {
                continue;
            }
            let values = state.value(row);
            for index in 0..values.len() {
                self.push(ScalarValue::try_from_array(&values, index)?)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interpolates_ansi_intervals_and_time_at_storage_precision() {
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Interval(IntervalUnit::YearMonth),
                5,
                IntervalBasis::YearMonth,
            )
            .unwrap(),
            ScalarValue::IntervalYearMonth(Some(5))
        );
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Interval(IntervalUnit::DayTime),
                43_200_000,
                IntervalBasis::DayTime,
            )
            .unwrap(),
            ScalarValue::IntervalDayTime(Some(
                datafusion::arrow::datatypes::IntervalDayTimeType::make_value(0, 43_200_000)
            ))
        );
        assert_eq!(
            scalar_from_coordinate(
                &DataType::Time64(TimeUnit::Microsecond),
                4_500_000,
                IntervalBasis::DayTime,
            )
            .unwrap(),
            ScalarValue::Time64Microsecond(Some(4_500_000))
        );
    }

    #[test]
    fn ignores_nulls_and_returns_null_for_empty_input() {
        let mut accumulator = TemporalMedianAccumulator {
            return_type: DataType::Time64(TimeUnit::Microsecond),
            values: Vec::new(),
        };
        accumulator
            .push(ScalarValue::Time64Microsecond(None))
            .unwrap();
        assert_eq!(
            accumulator.evaluate().unwrap(),
            ScalarValue::Time64Microsecond(None)
        );
    }

    #[test]
    fn midpoint_truncates_complete_negative_and_cross_zero_intervals() {
        let mut year_month = TemporalMedianAccumulator {
            return_type: DataType::Interval(IntervalUnit::YearMonth),
            values: vec![
                ScalarValue::IntervalYearMonth(Some(-3)),
                ScalarValue::IntervalYearMonth(Some(2)),
            ],
        };
        assert_eq!(
            year_month.evaluate().unwrap(),
            ScalarValue::IntervalYearMonth(Some(0))
        );

        let mut day_time = TemporalMedianAccumulator {
            return_type: DataType::Interval(IntervalUnit::DayTime),
            values: vec![
                ScalarValue::new_interval_dt(0, -3),
                ScalarValue::new_interval_dt(0, 2),
            ],
        };
        assert_eq!(
            day_time.evaluate().unwrap(),
            ScalarValue::new_interval_dt(0, 0)
        );

        // A negative midpoint between two values also needs truncation after
        // interpolation: (-3 + -2) / 2 truncates to -2, not -3 + 1 / 2 = -3.
        day_time.values = vec![
            ScalarValue::new_interval_dt(0, -3),
            ScalarValue::new_interval_dt(0, -2),
        ];
        assert_eq!(
            day_time.evaluate().unwrap(),
            ScalarValue::new_interval_dt(0, -2)
        );
    }
}
