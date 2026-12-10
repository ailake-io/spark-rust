//! Spark-compatible Boolean `ignoreNulls` arguments for first/last window values.
//!
//! DataFusion's `first_value` and `last_value` window evaluators read null
//! handling from the SQL `IGNORE NULLS` modifier. Spark also accepts a constant
//! Boolean argument, as used by the PySpark API. This rule translates that
//! argument into DataFusion's null-treatment field before window execution.

use std::any::TypeId;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeContainer};
use datafusion::common::{exec_err, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{NullTreatment, WindowFunctionDefinition};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::logical_plan::Window;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, PartitionEvaluator, Projection, Signature, Volatility, WindowUDF,
    WindowUDFImpl,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;

#[derive(Debug, Default)]
pub(crate) struct SparkFirstLastWindowNullsRule;

impl AnalyzerRule for SparkFirstLastWindowNullsRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let config = Arc::new(config.clone());
        Ok(plan
            .transform_up_with_subqueries(|plan| match plan {
                LogicalPlan::Window(window) => {
                    let rewritten = window.window_expr.clone().map_elements(|expression| {
                        expression.transform_up(|expression| {
                            if is_first_last_with_boolean_argument(&expression) {
                                let original_name =
                                    window_name_without_null_treatment(&expression)?;
                                let rewritten = rewrite_window_expression(expression, &config)?;
                                if rewritten.transformed {
                                    let alias = format!("__spark_bool_window__{original_name}");
                                    return Ok(Transformed::yes(rewritten.data.alias(alias)));
                                }
                                Ok(rewritten)
                            } else {
                                rewrite_window_expression(expression, &config)
                            }
                        })
                    })?;
                    if !rewritten.transformed {
                        return Ok(Transformed::no(LogicalPlan::Window(window)));
                    }
                    // Recompute names so parent projections can resolve the
                    // IGNORE/RESPECT NULLS suffix introduced by this rule.
                    let window = Window::try_new(rewritten.data, window.input)?;
                    Ok(Transformed::yes(LogicalPlan::Window(window)))
                }
                LogicalPlan::Projection(projection) => {
                    rewrite_projection_columns(projection, &config)
                }
                plan => plan.map_expressions(|expression| {
                    expression
                        .transform_up(|expression| rewrite_window_expression(expression, &config))
                }),
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_first_last_window_ignore_nulls"
    }
}

fn rewrite_projection_columns(
    projection: Projection,
    config: &Arc<datafusion::common::config::ConfigOptions>,
) -> Result<Transformed<LogicalPlan>> {
    let Projection {
        expr,
        input,
        schema,
        ..
    } = projection;
    let mut names = std::collections::HashMap::new();
    if let LogicalPlan::Window(window) = input.as_ref() {
        for expression in &window.window_expr {
            if let Expr::Alias(alias) = expression {
                if let Some(old_name) = alias.name.strip_prefix("__spark_bool_window__") {
                    names.insert(old_name.to_string(), alias.name.clone());
                }
            }
        }
    }

    let rewritten = expr.map_elements(|expression| {
        expression.transform_up(|expression| match expression {
            function @ Expr::WindowFunction(_) => rewrite_window_expression(function, config),
            Expr::Column(mut column) => match names.get(&column.name) {
                Some(name) => {
                    column.name.clone_from(name);
                    Ok(Transformed::yes(Expr::Column(column)))
                }
                None => Ok(Transformed::no(Expr::Column(column))),
            },
            expression => Ok(Transformed::no(expression)),
        })
    })?;
    if !rewritten.transformed {
        return Ok(Transformed::no(LogicalPlan::Projection(
            Projection::try_new_with_schema(rewritten.data, input, schema)?,
        )));
    }

    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new_with_schema(rewritten.data, input, schema)?,
    )))
}

fn is_first_last_with_boolean_argument(expression: &Expr) -> bool {
    matches!(
        expression,
        Expr::WindowFunction(function)
            if matches!(
                function.fun.name().to_ascii_lowercase().as_str(),
                "first_value" | "last_value"
            ) && function.params.args.len() == 2
    )
}

fn window_name_without_null_treatment(expression: &Expr) -> Result<String> {
    let expression = expression
        .clone()
        .transform_up(|expression| match expression {
            Expr::WindowFunction(function)
                if matches!(
                    function.fun.name().to_ascii_lowercase().as_str(),
                    "first_value" | "last_value"
                ) && matches!(function.params.args.len(), 1 | 2) =>
            {
                let mut function = *function;
                if function.params.args.len() == 1 {
                    let ignore_nulls =
                        function.params.null_treatment == Some(NullTreatment::IgnoreNulls);
                    function.params.args.push(Expr::Literal(
                        ScalarValue::Boolean(Some(ignore_nulls)),
                        None,
                    ));
                }
                function.params.null_treatment = None;
                Ok(Transformed::yes(Expr::WindowFunction(Box::new(function))))
            }
            expression => Ok(Transformed::no(expression)),
        })?;
    let name = expression.data.schema_name().to_string();
    Ok(name)
}

fn rewrite_window_expression(
    expression: Expr,
    config: &Arc<datafusion::common::config::ConfigOptions>,
) -> Result<Transformed<Expr>> {
    let Expr::WindowFunction(function) = expression else {
        return Ok(Transformed::no(expression));
    };
    if is_custom_first_last(&function.fun) {
        return Ok(Transformed::no(Expr::WindowFunction(function)));
    }
    let kind = match function.fun.name().to_ascii_lowercase().as_str() {
        "first_value" if matches!(function.params.args.len(), 1 | 2) => FirstLastKind::First,
        "last_value" if matches!(function.params.args.len(), 1 | 2) => FirstLastKind::Last,
        _ => return Ok(Transformed::no(Expr::WindowFunction(function))),
    };

    let mut function = *function;
    if function.params.args.len() == 2 {
        let simplify_context = SimplifyContext::builder()
            .with_schema(Arc::new(DFSchema::empty()))
            .with_config_options(Arc::clone(config))
            .build();
        let argument = ExprSimplifier::new(simplify_context)
            .simplify(function.params.args[1].clone())
            .map_err(|_| {
                DataFusionError::Plan(
                    "first_value/last_value ignoreNulls must be a constant BOOLEAN".into(),
                )
            })?;
        let ignore_nulls = match &argument {
            Expr::Literal(ScalarValue::Boolean(Some(value)), _) => *value,
            Expr::Literal(ScalarValue::Boolean(None), _) => {
                return Err(DataFusionError::Plan(
                    "first_value/last_value ignoreNulls must be a non-NULL constant BOOLEAN".into(),
                ));
            }
            argument => {
                return Err(DataFusionError::Plan(format!(
                    "first_value/last_value ignoreNulls must be a constant BOOLEAN, got {argument}"
                )));
            }
        };

        // The built-in evaluator memoizes results under a fixed-frame-start
        // assumption. A sliding RANGE frame can change its start on every row,
        // so use this range-aware evaluator for SQL and Connect SQL plans too.
        function.params.args.truncate(1);
        function.params.null_treatment = Some(if ignore_nulls {
            NullTreatment::IgnoreNulls
        } else {
            NullTreatment::RespectNulls
        });
    }
    function.fun = Arc::new(WindowUDF::new_from_impl(SparkFirstLast::new(kind))).into();
    Ok(Transformed::yes(Expr::WindowFunction(Box::new(function))))
}

fn is_custom_first_last(function: &WindowFunctionDefinition) -> bool {
    matches!(
        function,
        WindowFunctionDefinition::WindowUDF(udwf)
            if udwf.inner().as_ref().type_id() == TypeId::of::<SparkFirstLast>()
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FirstLastKind {
    First,
    Last,
}

impl FirstLastKind {
    fn function_name(self) -> &'static str {
        match self {
            Self::First => "first_value",
            Self::Last => "last_value",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SparkFirstLast {
    kind: FirstLastKind,
    signature: Signature,
}

impl SparkFirstLast {
    fn new(kind: FirstLastKind) -> Self {
        Self {
            kind,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl WindowUDFImpl for SparkFirstLast {
    fn name(&self) -> &str {
        self.kind.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let data_type = args
            .input_fields()
            .first()
            .map(|field| field.data_type().clone())
            .ok_or_else(|| {
                DataFusionError::Plan(format!("{} requires a value", self.kind.function_name()))
            })?;
        Ok(Box::new(SparkFirstLastEvaluator {
            kind: self.kind,
            ignore_nulls: args.ignore_nulls(),
            data_type,
        }))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let field = args.input_fields().first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} requires a value", self.kind.function_name()))
        })?;
        Ok(field
            .as_ref()
            .clone()
            .with_name(args.name())
            .with_nullable(true)
            .into())
    }
}

#[derive(Debug)]
struct SparkFirstLastEvaluator {
    kind: FirstLastKind,
    ignore_nulls: bool,
    data_type: DataType,
}

impl PartitionEvaluator for SparkFirstLastEvaluator {
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let Some(value_array) = values.first() else {
            return exec_err!(
                "{} evaluator received no value array",
                self.kind.function_name()
            );
        };
        if range.start > range.end || range.end > value_array.len() {
            return exec_err!(
                "{} evaluator received invalid frame range {:?} for {} rows",
                self.kind.function_name(),
                range,
                value_array.len()
            );
        }
        if range.is_empty() {
            return ScalarValue::try_from(&self.data_type);
        }

        let indices: Box<dyn Iterator<Item = usize>> = match self.kind {
            FirstLastKind::First => Box::new(range.clone()),
            FirstLastKind::Last => Box::new(range.clone().rev()),
        };
        for index in indices {
            if self.ignore_nulls && value_array.is_null(index) {
                continue;
            }
            return ScalarValue::try_from_array(value_array, index);
        }

        ScalarValue::try_from(&self.data_type)
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn uses_window_frame(&self) -> bool {
        true
    }
}
