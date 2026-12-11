//! Rewrite qualified ANSI interval literals to the Spark native constructor.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sqlparser::ast::{
    DateTimeField, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, UnaryOperator, Value, VisitMut,
    VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;
use std::sync::Arc;

pub(crate) const SPARK_INTERVAL_TYPE_METADATA: &str = "spark.interval.type";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkIntervalTypeMarker {
    name: String,
    interval_type: String,
    signature: Signature,
}

impl SparkIntervalTypeMarker {
    pub(crate) fn new(interval_type: &str) -> Self {
        Self {
            name: format!("spark_interval_type_{}", interval_type.replace(' ', "_")),
            interval_type: interval_type.to_owned(),
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkIntervalTypeMarker {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [data_type] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one interval argument",
                self.name
            )));
        };
        if !matches!(data_type, DataType::Interval(_)) {
            return Err(DataFusionError::Plan(format!(
                "{} expects an interval, got {data_type}",
                self.name
            )));
        }
        Ok(data_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [field] = args.arg_fields.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one interval argument",
                self.name
            )));
        };
        self.return_type(std::slice::from_ref(field.data_type()))?;
        Ok(Arc::new(
            Field::new(&self.name, field.data_type().clone(), field.is_nullable()).with_metadata(
                [(
                    SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    self.interval_type.clone(),
                )]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument",
                self.name
            )));
        };
        Ok(value.clone())
    }
}

pub(crate) fn rewrite_qualified_intervals(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = IntervalRewriter::default();
    let _ = statements.visit(&mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct IntervalRewriter {
    changed: bool,
}

impl VisitorMut for IntervalRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(function) = expression {
            if let Some(name) = rewrite_interval_arithmetic(function) {
                function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]);
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        let Expr::Interval(interval) = expression else {
            return ControlFlow::Continue(());
        };
        let Some(leading) = interval.leading_field.as_ref() else {
            return ControlFlow::Continue(());
        };
        if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
            return ControlFlow::Continue(());
        }
        let Some(text) = interval_text(interval.value.as_ref()) else {
            return ControlFlow::Continue(());
        };
        let Some(arguments) = interval_arguments(&text, leading, interval.last_field.as_ref())
        else {
            return ControlFlow::Continue(());
        };
        let year_month = matches!(
            leading,
            DateTimeField::Year
                | DateTimeField::Years
                | DateTimeField::Month
                | DateTimeField::Months
        );
        let function_name = if year_month {
            "make_ym_interval"
        } else {
            "make_interval"
        };
        let interval_value = make_interval(function_name, arguments);
        let type_marker = interval_type_name(leading, interval.last_field.as_ref());
        *expression = marker_call(&type_marker, interval_value);
        self.changed = true;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(arguments) = &function.args else {
            return ControlFlow::Continue(());
        };
        let values = arguments
            .args
            .iter()
            .filter_map(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => Some(expression),
                _ => None,
            })
            .collect::<Vec<_>>();
        let function_name = function.name.to_string().to_ascii_lowercase();
        let rewritten_name = match (function_name.as_str(), values.as_slice()) {
            ("abs", [value]) if is_interval_type_marker(value) => Some("spark_interval_abs"),
            _ => None,
        };
        if let Some(name) = rewritten_name {
            function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]);
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_interval_arithmetic(function: &mut Function) -> Option<&'static str> {
    let name = function.name.to_string().to_ascii_lowercase();
    let FunctionArguments::List(arguments) = &mut function.args else {
        return None;
    };
    if name != "abs" || arguments.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = &mut arguments.args[0] else {
        return None;
    };
    let (interval_type, interval_value) = rewrite_interval_value(expression)?;
    *expression = marker_call(&interval_type, interval_value);
    Some("spark_interval_abs")
}

fn rewrite_interval_value(expression: &Expr) -> Option<(String, Expr)> {
    let Expr::Interval(interval) = expression else {
        return None;
    };
    let leading = interval.leading_field.as_ref()?;
    if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
        return None;
    }
    let text = interval_text(interval.value.as_ref())?;
    let arguments = interval_arguments(&text, leading, interval.last_field.as_ref())?;
    let year_month = matches!(
        leading,
        DateTimeField::Year | DateTimeField::Years | DateTimeField::Month | DateTimeField::Months
    );
    let function_name = if year_month {
        "make_ym_interval"
    } else {
        "make_interval"
    };
    let interval_value = make_interval(function_name, arguments);
    let type_name = interval_type_name(leading, interval.last_field.as_ref());
    Some((type_name, interval_value))
}

fn is_interval_type_marker(expression: &Expr) -> bool {
    let Expr::Function(function) = expression else {
        return false;
    };
    function
        .name
        .to_string()
        .to_ascii_lowercase()
        .starts_with("spark_interval_type_")
}

fn interval_type_name(leading: &DateTimeField, trailing: Option<&DateTimeField>) -> String {
    let start = date_time_field_name(leading);
    trailing.map_or(start.clone(), |trailing| {
        format!("{start} to {}", date_time_field_name(trailing))
    })
}

fn date_time_field_name(field: &DateTimeField) -> String {
    match field {
        DateTimeField::Year | DateTimeField::Years => "year",
        DateTimeField::Month | DateTimeField::Months => "month",
        DateTimeField::Day | DateTimeField::Days => "day",
        DateTimeField::Hour | DateTimeField::Hours => "hour",
        DateTimeField::Minute | DateTimeField::Minutes => "minute",
        DateTimeField::Second | DateTimeField::Seconds => "second",
        _ => "day to second",
    }
    .to_owned()
}

fn marker_call(interval_type: &str, value: Expr) -> Expr {
    function_call(
        &format!("spark_interval_type_{}", interval_type.replace(' ', "_")),
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(value))],
            clauses: vec![],
        }),
    )
}

fn function_call(name: &str, args: FunctionArguments) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn interval_text(value: &Expr) -> Option<String> {
    match value {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
            Value::Number(text, _) => Some(text.clone()),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => interval_text(expr).map(|value| format!("-{value}")),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => interval_text(expr),
        _ => None,
    }
}

fn interval_arguments(
    text: &str,
    leading: &DateTimeField,
    trailing: Option<&DateTimeField>,
) -> Option<Vec<String>> {
    let (negative, magnitude) = if let Some(value) = text.trim().strip_prefix('-') {
        (true, value)
    } else if let Some(value) = text.trim().strip_prefix('+') {
        (false, value)
    } else {
        (false, text.trim())
    };
    let sign = |value: String| if negative { format!("-{value}") } else { value };

    match (leading, trailing) {
        (
            DateTimeField::Year | DateTimeField::Years,
            Some(DateTimeField::Month | DateTimeField::Months),
        ) => {
            let (years, months) = magnitude.split_once('-')?;
            let years = years.parse::<u64>().ok()?;
            let months = months.parse::<u64>().ok()?;
            if months >= 12 {
                return None;
            }
            Some(vec![sign(years.to_string()), sign(months.to_string())])
        }
        (DateTimeField::Year | DateTimeField::Years, None) => {
            Some(vec![sign(magnitude.parse::<u64>().ok()?.to_string())])
        }
        (DateTimeField::Month | DateTimeField::Months, None) => Some(vec![
            sign("0".into()),
            sign(magnitude.parse::<u64>().ok()?.to_string()),
        ]),
        (DateTimeField::Day | DateTimeField::Days, trailing) => {
            let mut pieces = magnitude.split_whitespace();
            let days = pieces.next()?.parse::<u64>().ok()?;
            let time = pieces.next();
            if pieces.next().is_some() {
                return None;
            }
            let mut args = vec!["0".into(), "0".into(), "0".into(), sign(days.to_string())];
            match (time, trailing) {
                (None, None | Some(DateTimeField::Day | DateTimeField::Days)) => {}
                (Some(time), Some(DateTimeField::Hour | DateTimeField::Hours)) => {
                    let hours = time.parse::<u64>().ok()?;
                    args.push(sign(hours.to_string()));
                }
                (Some(time), Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    let (hours, minutes) = time.split_once(':')?;
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                (Some(time), Some(DateTimeField::Second | DateTimeField::Seconds)) => {
                    let parts = time.split(':').collect::<Vec<_>>();
                    if parts.len() != 3 {
                        return None;
                    }
                    args.push(sign(parts[0].parse::<u64>().ok()?.to_string()));
                    args.push(sign(parts[1].parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(parts[2])?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Hour | DateTimeField::Hours, trailing) => {
            let mut args = vec!["0".into(), "0".into(), "0".into(), "0".into()];
            match (
                magnitude.split(':').collect::<Vec<_>>().as_slice(),
                trailing,
            ) {
                ([hours], None | Some(DateTimeField::Hour | DateTimeField::Hours)) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                }
                ([hours, minutes], Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                (
                    [hours, minutes, seconds],
                    Some(DateTimeField::Second | DateTimeField::Seconds),
                ) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(seconds)?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Minute | DateTimeField::Minutes, trailing) => {
            let mut args = vec!["0".into(), "0".into(), "0".into(), "0".into(), "0".into()];
            match (
                magnitude.split(':').collect::<Vec<_>>().as_slice(),
                trailing,
            ) {
                ([minutes], None | Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                ([minutes, seconds], Some(DateTimeField::Second | DateTimeField::Seconds)) => {
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(seconds)?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Second | DateTimeField::Seconds, None) => Some(vec![
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            sign(valid_seconds(magnitude)?),
        ]),
        _ => None,
    }
}

fn valid_seconds(value: &str) -> Option<String> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    whole.parse::<u64>().ok()?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) || fraction.len() > 9 {
        return None;
    }
    Some(value.to_owned())
}

fn make_interval(function_name: &str, arguments: Vec<String>) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(function_name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: arguments
                .into_iter()
                .map(|value| {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                        Value::Number(value, false).with_empty_span(),
                    )))
                })
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}
