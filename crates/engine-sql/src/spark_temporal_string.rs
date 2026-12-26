//! Spark-compatible formatting for temporal and interval CASTs to STRING.

use std::sync::Arc;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug)]
pub(crate) struct SparkTemporalStringRule {
    timezone: String,
}

impl SparkTemporalStringRule {
    pub(crate) fn new(timezone: impl Into<String>) -> Self {
        Self {
            timezone: timezone.into(),
        }
    }
}

impl AnalyzerRule for SparkTemporalStringRule {
    fn name(&self) -> &str {
        "spark_temporal_to_string"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // The session time zone can change after the rule is built
        // (`spark.sql.session.timeZone`), so the current config wins.
        let timezone = config
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| self.timezone.clone());
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    if let Expr::ScalarFunction(function) = &expr {
                        if function.func.name().eq_ignore_ascii_case("to_timestamp_ntz")
                            && function.args.len() == 1
                            && matches!(
                                function.args[0].get_type(&schema),
                                Ok(DataType::Timestamp(_, Some(_)))
                            )
                        {
                            let local = local_time(function.args[0].clone());
                            return Ok(Transformed::yes(local.cast_to(
                                &DataType::Timestamp(TimeUnit::Microsecond, None),
                                &schema,
                            )?));
                        }
                    }
                    // TIMESTAMP -> TIMESTAMP_NTZ keeps the session's wall clock
                    // (Arrow's cast keeps the UTC one).
                    if let Expr::Cast(Cast { expr: inner, field })
                    | Expr::TryCast(TryCast { expr: inner, field }) = &expr
                    {
                        if matches!(field.data_type(), DataType::Timestamp(_, None))
                            && matches!(inner.get_type(&schema), Ok(DataType::Timestamp(_, Some(_))))
                        {
                            let local = local_time(inner.as_ref().clone());
                            return Ok(Transformed::yes(local.cast_to(field.data_type(), &schema)?));
                        }
                        // Same for timestamps nested in arrays, maps and structs.
                        if nests_plain_timestamp(field.data_type())
                            && inner.get_type(&schema).is_ok_and(|t| nests_timezone(&t))
                        {
                            let local = local_nested(inner.as_ref().clone());
                            return Ok(Transformed::yes(local.cast_to(field.data_type(), &schema)?));
                        }
                    }
                    // String concatenation casts its operands to text as
                    // Spark's CAST(... AS STRING) does.
                    let text = |arg: Expr| -> Expr {
                        match arg.get_type(&schema) {
                            Ok(t)
                                if is_temporal_type(&t)
                                    && !matches!(
                                        t,
                                        DataType::Date32
                                            | DataType::List(_)
                                            | DataType::LargeList(_)
                                            | DataType::FixedSizeList(..)
                                    ) =>
                            {
                                Expr::ScalarFunction(ScalarFunction::new_udf(
                                    Arc::new(ScalarUDF::new_from_impl(SparkTemporalToString::new(
                                        timezone.clone(),
                                        interval_format(&arg, &schema),
                                    ))),
                                    vec![arg],
                                ))
                            }
                            _ => arg,
                        }
                    };
                    let expr = match expr {
                        Expr::ScalarFunction(mut function)
                            if matches!(
                                function.func.name().to_ascii_lowercase().as_str(),
                                "concat" | "concat_ws"
                            ) =>
                        {
                            function.args = function.args.into_iter().map(text).collect();
                            return Ok(Transformed::yes(Expr::ScalarFunction(function)));
                        }
                        // Functions whose STRING input Spark casts a timestamp to.
                        Expr::ScalarFunction(mut function)
                            if (0..function.args.len())
                                .any(|i| crate::spark_implicit_casts::temporal_as_text(function.func.name(), i)) =>
                        {
                            let name = function.func.name().to_owned();
                            let mut changed = false;
                            function.args = function
                                .args
                                .into_iter()
                                .enumerate()
                                .map(|(i, arg)| {
                                    if crate::spark_implicit_casts::temporal_as_text(&name, i)
                                        && matches!(arg.get_type(&schema), Ok(DataType::Timestamp(..)))
                                    {
                                        changed = true;
                                        text(arg)
                                    } else {
                                        arg
                                    }
                                })
                                .collect();
                            return Ok(if changed {
                                Transformed::yes(Expr::ScalarFunction(function))
                            } else {
                                Transformed::no(Expr::ScalarFunction(function))
                            });
                        }
                        Expr::BinaryExpr(mut binary)
                            if binary.op == datafusion::logical_expr::Operator::StringConcat =>
                        {
                            binary.left = Box::new(text(*binary.left));
                            binary.right = Box::new(text(*binary.right));
                            return Ok(Transformed::yes(Expr::BinaryExpr(binary)));
                        }
                        other => other,
                    };
                    if let Expr::ScalarFunction(function) = &expr {
                        if matches!(
                            function.func.name().to_ascii_lowercase().as_str(),
                            "from_utc_timestamp" | "to_utc_timestamp"
                        ) && matches!(expr.get_type(&schema), Ok(DataType::Timestamp(_, None)))
                        {
                            let ltz_type = DataType::Timestamp(
                                TimeUnit::Microsecond,
                                Some(Arc::<str>::from(timezone.clone())),
                            );
                            return Ok(Transformed::yes(expr.cast_to(&ltz_type, &schema)?));
                        }
                    }
                    // Spark reads TIME as a timestamp on the current date
                    // (CAST and date_trunc's implicit cast).
                    let is_time = |inner: &Expr| {
                        matches!(inner.get_type(&schema), Ok(DataType::Time64(_) | DataType::Time32(_)))
                    };
                    let time_to_timestamp = |inner: Expr| {
                        Expr::ScalarFunction(ScalarFunction::new_udf(
                            Arc::new(ScalarUDF::new_from_impl(SparkTimeToTimestamp {
                                signature: Signature::any(1, Volatility::Stable),
                                timezone: timezone.clone(),
                            })),
                            vec![inner],
                        ))
                    };
                    if let Expr::Cast(Cast { expr: inner, field })
                    | Expr::TryCast(TryCast { expr: inner, field }) = &expr
                    {
                        if matches!(field.data_type(), DataType::Timestamp(_, _)) && is_time(inner) {
                            let target = field.data_type().clone();
                            let converted = time_to_timestamp(inner.as_ref().clone());
                            return Ok(Transformed::yes(converted.cast_to(&target, &schema)?));
                        }
                    }
                    if let Expr::ScalarFunction(function) = &expr {
                        if function.func.name().eq_ignore_ascii_case("date_trunc")
                            && function.args.len() == 2
                            && is_time(&function.args[1])
                        {
                            let mut args = function.args.clone();
                            args[1] = time_to_timestamp(args[1].clone());
                            return Ok(Transformed::yes(Expr::ScalarFunction(
                                ScalarFunction::new_udf(Arc::clone(&function.func), args),
                            )));
                        }
                    }
                    if let Expr::Cast(Cast { expr: inner, field })
                    | Expr::TryCast(TryCast { expr: inner, field }) = &expr
                    {
                        let exact = field.data_type().is_integer()
                            || matches!(field.data_type(), DataType::Decimal128(_, _));
                        let qualifier = inner.to_field(&schema).ok().and_then(|(_, inner_field)| {
                            crate::spark_interval_cast::interval_qualifier(&inner_field)
                        });
                        if let Some(qualifier) = &qualifier {
                            let allowed = exact
                                || is_string_type(field.data_type())
                                || matches!(field.data_type(), DataType::Interval(_));
                            if !allowed {
                                let shown = interval_expression_text(inner, qualifier);
                                let target = crate::spark_ddl_type_name(field.data_type())
                                    .unwrap_or_else(|_| field.data_type().to_string())
                                    .to_ascii_uppercase();
                                return Err(DataFusionError::Plan(format!(
                                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"CAST({shown} AS {target})\" due to data type mismatch: cannot cast \"INTERVAL {}\" to \"{target}\". SQLSTATE: 42K09",
                                    qualifier.to_ascii_uppercase()
                                )));
                            }
                        }
                        if let (true, Some(qualifier)) = (exact, qualifier) {
                            let mut arguments =
                                vec![inner.as_ref().clone(), datafusion::prelude::lit(qualifier)];
                            // CAST (not TRY_CAST) to an integer fails on overflow.
                            if matches!(expr, Expr::Cast(_)) && field.data_type().is_integer() {
                                if let Ok(name) = crate::spark_ddl_type_name(field.data_type()) {
                                    arguments.push(datafusion::prelude::lit(name.to_ascii_uppercase()));
                                }
                            }
                            let number = Expr::ScalarFunction(ScalarFunction::new_udf(
                                Arc::new(ScalarUDF::new_from_impl(
                                    crate::spark_interval_cast::SparkIntervalToNumber::new(),
                                )),
                                arguments,
                            ));
                            let target = field.data_type().clone();
                            let converted = if matches!(expr, Expr::TryCast(_)) {
                                Expr::TryCast(TryCast::new(Box::new(number), target))
                            } else {
                                number.cast_to(&target, &schema)?
                            };
                            return Ok(Transformed::yes(converted));
                        }
                    }
                    let (inner, output_type) = match &expr {
                        Expr::Cast(Cast { expr, field })
                        | Expr::TryCast(TryCast { expr, field })
                            if is_string_type(field.data_type()) =>
                        {
                            (expr.as_ref(), field.data_type())
                        }
                        _ => return Ok(Transformed::no(expr)),
                    };
                    let Ok(input_type) = inner.get_type(&schema) else {
                        return Ok(Transformed::no(expr));
                    };
                    if !is_temporal_type(&input_type) {
                        return Ok(Transformed::no(expr));
                    }

                    let formatted = Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::new(ScalarUDF::new_from_impl(SparkTemporalToString::new(
                            timezone.clone(),
                            interval_format(inner, &schema),
                        ))),
                        vec![inner.clone()],
                    ));
                    let formatted = if output_type == &DataType::Utf8 {
                        formatted
                    } else {
                        formatted.cast_to(output_type, &schema)?
                    };
                    Ok(Transformed::yes(formatted))
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_temporal_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Interval(_)
            | DataType::Duration(_)
    ) || match data_type {
        DataType::List(field) | DataType::LargeList(field) => is_temporal_type(field.data_type()),
        DataType::FixedSizeList(field, _) => is_temporal_type(field.data_type()),
        _ => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum IntervalFormat {
    Generic,
    Year,
    Month,
    YearMonth,
    Second,
    DayTime,
    Composite,
    /// Day-time qualifier `start..=end` (0 day, 1 hour, 2 minute, 3 second).
    DayTimeQualified(u8, u8),
}

fn interval_format(expression: &Expr, schema: &DFSchema) -> IntervalFormat {
    if let Ok((_, field)) = expression.to_field(schema) {
        if let Some(label) = field
            .metadata()
            .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
        {
            if let Some(format) = interval_type_format(label) {
                return format;
            }
        }
    }
    let Expr::ScalarFunction(function) = expression else {
        return IntervalFormat::Generic;
    };
    let name = function.func.name().to_ascii_lowercase();
    match name.as_str() {
        "make_ym_interval" | "try_make_ym_interval" => IntervalFormat::YearMonth,
        "make_dt_interval" | "try_make_dt_interval" => IntervalFormat::DayTime,
        "make_interval" | "try_make_interval" => IntervalFormat::Composite,
        "spark_interval_type_year" => IntervalFormat::Year,
        "spark_interval_type_month" => IntervalFormat::Month,
        "spark_interval_type_year_to_month" => IntervalFormat::YearMonth,
        "spark_interval_abs" => function
            .args
            .first()
            .and_then(interval_marker_format)
            .unwrap_or(IntervalFormat::Generic),
        "try_add" | "try_subtract" => {
            let Some(formats) = function
                .args
                .iter()
                .map(interval_marker_format)
                .collect::<Option<Vec<_>>>()
            else {
                return IntervalFormat::Generic;
            };
            if formats.iter().all(|format| *format == IntervalFormat::Year) {
                IntervalFormat::Year
            } else if formats
                .iter()
                .all(|format| *format == IntervalFormat::Month)
            {
                IntervalFormat::Month
            } else if formats.iter().all(|format| {
                matches!(
                    format,
                    IntervalFormat::Year | IntervalFormat::Month | IntervalFormat::YearMonth
                )
            }) {
                IntervalFormat::YearMonth
            } else {
                IntervalFormat::Generic
            }
        }
        _ => IntervalFormat::Generic,
    }
}

fn interval_marker_format(expression: &Expr) -> Option<IntervalFormat> {
    let Expr::ScalarFunction(function) = expression else {
        return None;
    };
    let name = function.func.name().to_ascii_lowercase();
    let interval_type = name.strip_prefix("spark_interval_type_")?.replace('_', " ");
    interval_type_format(&interval_type)
}

fn interval_type_format(interval_type: &str) -> Option<IntervalFormat> {
    match interval_type.to_ascii_lowercase().as_str() {
        "year" => Some(IntervalFormat::Year),
        "month" => Some(IntervalFormat::Month),
        "year to month" => Some(IntervalFormat::YearMonth),
        "second" => Some(IntervalFormat::Second),
        "day to second" => Some(IntervalFormat::DayTime),
        other => {
            let unit = |name: &str| {
                ["day", "hour", "minute", "second"]
                    .iter()
                    .position(|u| *u == name)
            };
            let (start, end) = other.split_once(" to ").unwrap_or((other, other));
            let (start, end) = (unit(start.trim())?, unit(end.trim())?);
            (start <= end).then_some(IntervalFormat::DayTimeQualified(start as u8, end as u8))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTemporalToString {
    signature: Signature,
    timezone: String,
    interval_format: IntervalFormat,
}

impl SparkTemporalToString {
    fn new(timezone: String, interval_format: IntervalFormat) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            timezone,
            interval_format,
        }
    }
}

impl ScalarUDFImpl for SparkTemporalToString {
    fn name(&self) -> &str {
        "spark_temporal_to_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    // Spark's CAST(<datetime> AS STRING) is NULL only for NULL.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(&types)?,
            args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(
            config
                .execution
                .time_zone
                .clone()
                .map(|timezone| timezone.to_string())
                .unwrap_or_else(|| "UTC".to_owned()),
            self.interval_format,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "spark_temporal_to_string expects one argument".into(),
            ));
        };
        if !is_temporal_type(&value.data_type()) {
            return Err(DataFusionError::Execution(format!(
                "spark_temporal_to_string cannot format {}",
                value.data_type()
            )));
        }

        let scalar = matches!(value, ColumnarValue::Scalar(_));
        let array = value.to_array(args.number_rows)?;
        let formatted = (0..array.len())
            .map(|row| {
                let value = ScalarValue::try_from_array(&array, row)?;
                format_temporal_with_interval_format(&value, &self.timezone, self.interval_format)
            })
            .collect::<Result<Vec<_>>>()?;
        let result = Arc::new(StringArray::from(formatted)) as datafusion::arrow::array::ArrayRef;
        if scalar {
            ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

#[cfg(test)]
fn format_temporal(value: &ScalarValue, timezone: &str) -> Result<Option<String>> {
    format_temporal_with_interval_format(value, timezone, IntervalFormat::Generic)
}

fn format_temporal_with_interval_format(
    value: &ScalarValue,
    timezone: &str,
    interval_format: IntervalFormat,
) -> Result<Option<String>> {
    let text = match value {
        ScalarValue::Null
        | ScalarValue::Date32(None)
        | ScalarValue::Date64(None)
        | ScalarValue::Time32Second(None)
        | ScalarValue::Time32Millisecond(None)
        | ScalarValue::Time64Microsecond(None)
        | ScalarValue::Time64Nanosecond(None)
        | ScalarValue::TimestampSecond(None, _)
        | ScalarValue::TimestampMillisecond(None, _)
        | ScalarValue::TimestampMicrosecond(None, _)
        | ScalarValue::TimestampNanosecond(None, _)
        | ScalarValue::IntervalYearMonth(None)
        | ScalarValue::IntervalDayTime(None)
        | ScalarValue::IntervalMonthDayNano(None)
        | ScalarValue::DurationSecond(None)
        | ScalarValue::DurationMillisecond(None)
        | ScalarValue::DurationMicrosecond(None)
        | ScalarValue::DurationNanosecond(None) => return Ok(None),
        ScalarValue::List(array) => {
            format_list_interval_values(array.as_ref(), timezone, interval_format)?
        }
        ScalarValue::LargeList(array) => {
            format_list_interval_values(array.as_ref(), timezone, interval_format)?
        }
        ScalarValue::FixedSizeList(array) => {
            format_list_interval_values(array.as_ref(), timezone, interval_format)?
        }
        ScalarValue::Date32(Some(days)) => format_date(i64::from(*days))?,
        ScalarValue::Date64(Some(millis)) => format_date(millis.div_euclid(86_400_000))?,
        ScalarValue::Time32Second(Some(value)) => format_time(i128::from(*value) * 1_000_000_000)?,
        ScalarValue::Time32Millisecond(Some(value)) => format_time(i128::from(*value) * 1_000_000)?,
        ScalarValue::Time64Microsecond(Some(value)) => format_time(i128::from(*value) * 1_000)?,
        ScalarValue::Time64Nanosecond(Some(value)) => format_time(i128::from(*value))?,
        ScalarValue::TimestampSecond(Some(value), timezone_info) => format_timestamp(
            i128::from(*value) * 1_000_000_000,
            timezone_info.is_some(),
            timezone,
        )?,
        ScalarValue::TimestampMillisecond(Some(value), timezone_info) => format_timestamp(
            i128::from(*value) * 1_000_000,
            timezone_info.is_some(),
            timezone,
        )?,
        ScalarValue::TimestampMicrosecond(Some(value), timezone_info) => format_timestamp(
            i128::from(*value) * 1_000,
            timezone_info.is_some(),
            timezone,
        )?,
        ScalarValue::TimestampNanosecond(Some(value), timezone_info) => {
            format_timestamp(i128::from(*value), timezone_info.is_some(), timezone)?
        }
        ScalarValue::IntervalYearMonth(Some(months)) => {
            format_qualified_year_month_interval(*months, interval_format)
        }
        ScalarValue::IntervalDayTime(Some(value)) => {
            let nanos = i128::from(value.days) * NANOS_PER_DAY
                + i128::from(value.milliseconds) * NANOS_PER_MILLISECOND;
            if interval_format == IntervalFormat::Second {
                format_second_interval(nanos)
            } else if let IntervalFormat::DayTimeQualified(start, end) = interval_format {
                format_qualified_day_time_interval(nanos, start, end)
            } else {
                format_day_time_interval(nanos)
            }
        }
        ScalarValue::DurationSecond(Some(value)) => {
            format_day_time_interval(i128::from(*value) * NANOS_PER_SECOND)
        }
        ScalarValue::DurationMillisecond(Some(value)) => {
            format_day_time_interval(i128::from(*value) * NANOS_PER_MILLISECOND)
        }
        ScalarValue::DurationMicrosecond(Some(value)) => {
            let nanos = i128::from(*value) * 1_000;
            match interval_format {
                IntervalFormat::Second => format_second_interval(nanos),
                IntervalFormat::DayTimeQualified(start, end) => {
                    format_qualified_day_time_interval(nanos, start, end)
                }
                _ => format_day_time_interval(nanos),
            }
        }
        ScalarValue::DurationNanosecond(Some(value)) => {
            format_day_time_interval(i128::from(*value))
        }
        ScalarValue::IntervalMonthDayNano(Some(value)) => match interval_format {
            IntervalFormat::Year | IntervalFormat::Month | IntervalFormat::YearMonth => {
                format_qualified_year_month_interval(value.months, interval_format)
            }
            IntervalFormat::DayTime => format_day_time_interval(
                i128::from(value.days) * NANOS_PER_DAY + i128::from(value.nanoseconds),
            ),
            IntervalFormat::Second => format_second_interval(
                i128::from(value.days) * NANOS_PER_DAY + i128::from(value.nanoseconds),
            ),
            IntervalFormat::DayTimeQualified(start, end) => format_qualified_day_time_interval(
                i128::from(value.days) * NANOS_PER_DAY + i128::from(value.nanoseconds),
                start,
                end,
            ),
            IntervalFormat::Composite => {
                format_composite_interval(value.months, value.days, i128::from(value.nanoseconds))
            }
            IntervalFormat::Generic
                if value.months != 0 && value.days == 0 && value.nanoseconds == 0 =>
            {
                format_year_month_interval(value.months)
            }
            IntervalFormat::Generic if value.months == 0 => format_day_time_interval(
                i128::from(value.days) * NANOS_PER_DAY + i128::from(value.nanoseconds),
            ),
            IntervalFormat::Generic => {
                format_composite_interval(value.months, value.days, i128::from(value.nanoseconds))
            }
        },
        other => {
            return Err(DataFusionError::Execution(format!(
                "spark_temporal_to_string cannot format {}",
                other.data_type()
            )));
        }
    };
    Ok(Some(text))
}

fn format_list_interval_values(
    array: &dyn Array,
    timezone: &str,
    interval_format: IntervalFormat,
) -> Result<String> {
    let values = match array.data_type() {
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid LIST scalar".into()))?
            .value(0),
        DataType::LargeList(_) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::LargeListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid LARGE_LIST scalar".into()))?
            .value(0),
        DataType::FixedSizeList(_, _) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::FixedSizeListArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid FIXED_SIZE_LIST scalar".into()))?
            .value(0),
        other => {
            return Err(DataFusionError::Internal(format!(
                "expected a list scalar, received {other}"
            )));
        }
    };
    (0..values.len())
        .map(|index| {
            let value = ScalarValue::try_from_array(&values, index)?;
            Ok(
                format_temporal_with_interval_format(&value, timezone, interval_format)?
                    .unwrap_or_else(|| "NULL".to_owned()),
            )
        })
        .collect::<Result<Vec<_>>>()
        .map(|values| format!("[{}]", values.join(", ")))
}

const NANOS_PER_MILLISECOND: i128 = 1_000_000;
const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_MINUTE: i128 = 60 * NANOS_PER_SECOND;
const NANOS_PER_HOUR: i128 = 60 * NANOS_PER_MINUTE;
const NANOS_PER_DAY: i128 = 24 * NANOS_PER_HOUR;

fn format_year_month_interval(months: i32) -> String {
    let months = i64::from(months);
    let sign = if months < 0 { "-" } else { "" };
    let magnitude = months.unsigned_abs();
    format!(
        "INTERVAL '{sign}{}-{}' YEAR TO MONTH",
        magnitude / 12,
        magnitude % 12
    )
}

fn format_qualified_year_month_interval(months: i32, format: IntervalFormat) -> String {
    let months = i64::from(months);
    match format {
        IntervalFormat::Year if months % 12 == 0 => {
            let years = months / 12;
            format!("INTERVAL '{years}' YEAR")
        }
        IntervalFormat::Month => format!("INTERVAL '{months}' MONTH"),
        _ => format_year_month_interval(months as i32),
    }
}

fn format_day_time_interval(nanos: i128) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let magnitude = nanos.unsigned_abs() as i128;
    let days = magnitude / NANOS_PER_DAY;
    let within_day = magnitude % NANOS_PER_DAY;
    let hours = within_day / NANOS_PER_HOUR;
    let within_hour = within_day % NANOS_PER_HOUR;
    let minutes = within_hour / NANOS_PER_MINUTE;
    let within_minute = within_hour % NANOS_PER_MINUTE;
    let seconds = within_minute / NANOS_PER_SECOND;
    let nanos = (within_minute % NANOS_PER_SECOND) as u32;
    let fraction = fraction_text(nanos);
    format!("INTERVAL '{sign}{days} {hours:02}:{minutes:02}:{seconds:02}{fraction}' DAY TO SECOND")
}

/// Spark's text for `INTERVAL <start> [TO <end>]` day-time types: the
/// leading field holds the whole amount in its unit, later fields are
/// zero-padded and anything below `end` is dropped.
fn format_qualified_day_time_interval(nanos: i128, start: u8, end: u8) -> String {
    const NAMES: [&str; 4] = ["DAY", "HOUR", "MINUTE", "SECOND"];
    const SIZES: [i128; 4] = [
        NANOS_PER_DAY,
        NANOS_PER_HOUR,
        NANOS_PER_MINUTE,
        NANOS_PER_SECOND,
    ];
    let sign = if nanos < 0 { "-" } else { "" };
    let mut rest = nanos.unsigned_abs() as i128;
    let mut body = String::new();
    for unit in start..=end {
        let size = SIZES[usize::from(unit)];
        let value = rest / size;
        rest %= size;
        if unit > start {
            body.push(if unit == 1 { ' ' } else { ':' });
        }
        if unit == 0 {
            body.push_str(&value.to_string());
        } else {
            body.push_str(&format!("{value:02}"));
        }
        if unit == 3 {
            body.push_str(&fraction_text(rest as u32));
        }
    }
    let name = if start == end {
        NAMES[usize::from(start)].to_owned()
    } else {
        format!(
            "{} TO {}",
            NAMES[usize::from(start)],
            NAMES[usize::from(end)]
        )
    };
    format!("INTERVAL '{sign}{body}' {name}")
}

fn format_second_interval(nanos: i128) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let magnitude = nanos.unsigned_abs();
    let seconds = magnitude / NANOS_PER_SECOND as u128;
    let fraction = fraction_text((magnitude % NANOS_PER_SECOND as u128) as u32);
    format!("INTERVAL '{sign}{seconds:02}{fraction}' SECOND")
}

fn format_composite_interval(months: i32, days: i32, nanos: i128) -> String {
    let months = i64::from(months);
    let years = months / 12;
    let remaining_months = months % 12;
    let hours = nanos / NANOS_PER_HOUR;
    let after_hours = nanos % NANOS_PER_HOUR;
    let minutes = after_hours / NANOS_PER_MINUTE;
    let seconds = after_hours % NANOS_PER_MINUTE;
    let mut parts = Vec::with_capacity(6);
    if years != 0 {
        parts.push(format!("{years} years"));
    }
    if remaining_months != 0 {
        parts.push(format!("{remaining_months} months"));
    }
    if days != 0 {
        parts.push(format!("{days} days"));
    }
    if hours != 0 {
        parts.push(format!("{hours} hours"));
    }
    if minutes != 0 {
        parts.push(format!("{minutes} minutes"));
    }
    if seconds != 0 {
        parts.push(format!("{} seconds", decimal_seconds(seconds)));
    }
    if parts.is_empty() {
        parts.push("0 seconds".to_owned());
    }
    parts.join(" ")
}

fn decimal_seconds(nanos: i128) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let magnitude = nanos.unsigned_abs() as i128;
    let seconds = magnitude / NANOS_PER_SECOND;
    let nanos = (magnitude % NANOS_PER_SECOND) as u32;
    format!("{sign}{seconds}{}", fraction_text(nanos))
}

fn fraction_text(nanos: u32) -> String {
    if nanos == 0 {
        String::new()
    } else {
        format!(".{}", format!("{nanos:09}").trim_end_matches('0'))
    }
}

fn format_date(days_since_epoch: i64) -> Result<String> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or_else(|| DataFusionError::Internal("invalid date epoch".into()))?;
    let date = epoch
        .checked_add_signed(
            chrono::TimeDelta::try_days(days_since_epoch).ok_or_else(|| {
                DataFusionError::Execution("DATE value is outside the supported range".into())
            })?,
        )
        .ok_or_else(|| {
            DataFusionError::Execution("DATE value is outside the supported range".into())
        })?;
    Ok(date.format("%Y-%m-%d").to_string())
}

fn format_time(nanos_since_midnight: i128) -> Result<String> {
    if !(0..86_400_000_000_000).contains(&nanos_since_midnight) {
        return Err(DataFusionError::Execution(
            "TIME value is outside the range of one day".into(),
        ));
    }
    let seconds = (nanos_since_midnight / 1_000_000_000) as u32;
    let nanos = (nanos_since_midnight % 1_000_000_000) as u32;
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    append_fraction(&mut text, nanos);
    Ok(text)
}

pub(crate) fn format_timestamp(
    nanos_since_epoch: i128,
    has_timezone: bool,
    timezone: &str,
) -> Result<String> {
    let seconds = nanos_since_epoch.div_euclid(1_000_000_000);
    let nanos = nanos_since_epoch.rem_euclid(1_000_000_000) as u32;
    let seconds = i64::try_from(seconds).map_err(|_| {
        DataFusionError::Execution("TIMESTAMP value is outside the supported range".into())
    })?;
    let utc = DateTime::<Utc>::from_timestamp(seconds, nanos).ok_or_else(|| {
        DataFusionError::Execution("TIMESTAMP value is outside the supported range".into())
    })?;
    let local = if has_timezone {
        timezone_datetime(&utc, timezone)?
    } else {
        utc.naive_utc()
    };
    let mut text = local.format("%Y-%m-%d %H:%M:%S").to_string();
    append_fraction(&mut text, local.and_utc().timestamp_subsec_nanos());
    Ok(text)
}

/// Spark's SQL text of an interval operand: its value when constant
/// (`INTERVAL '02' HOUR`), else the column name or expression.
fn interval_expression_text(expr: &Expr, qualifier: &str) -> String {
    if expr.column_refs().is_empty() {
        let context = datafusion::optimizer::simplify_expressions::SimplifyContext::builder()
            .with_schema(Arc::new(DFSchema::empty()))
            .with_config_options(Arc::new(datafusion::config::ConfigOptions::default()))
            .build();
        let folded = datafusion::optimizer::simplify_expressions::ExprSimplifier::new(context)
            .simplify(expr.clone());
        if let Ok(Expr::Literal(value, _)) = folded {
            if let Some(text) = interval_text(&value, qualifier) {
                return text;
            }
        }
    }
    match expr {
        Expr::Column(column) => column.name.clone(),
        other => other.to_string(),
    }
}

/// Spark's text of an interval value of the given qualifier.
pub(crate) fn interval_text(value: &ScalarValue, qualifier: &str) -> Option<String> {
    let format = interval_type_format(qualifier).unwrap_or(IntervalFormat::Generic);
    format_temporal_with_interval_format(value, "UTC", format)
        .ok()
        .flatten()
}

/// TIME → TIMESTAMP: the time of day on the session's current date.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTimeToTimestamp {
    signature: Signature,
    timezone: String,
}

impl ScalarUDFImpl for SparkTimeToTimestamp {
    fn name(&self) -> &str {
        "spark_time_to_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from(self.timezone.as_str())),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use chrono::TimeZone;
        let today = timezone_datetime(&Utc::now(), &self.timezone)?.date();
        let midnight = today.and_hms_opt(0, 0, 0).expect("midnight is valid");
        let to_utc = |local: NaiveDateTime| -> Option<i64> {
            if let Ok(timezone) = self.timezone.parse::<chrono_tz::Tz>() {
                return timezone
                    .from_local_datetime(&local)
                    .earliest()
                    .map(|value| value.timestamp_micros());
            }
            parse_fixed_offset(&self.timezone)?
                .from_local_datetime(&local)
                .earliest()
                .map(|value| value.timestamp_micros())
        };
        let micros_of_day = |value: &ScalarValue| -> Option<i64> {
            match value {
                ScalarValue::Time64Microsecond(value) => *value,
                ScalarValue::Time64Nanosecond(value) => value.map(|nanos| nanos / 1_000),
                ScalarValue::Time32Second(value) => value.map(|secs| i64::from(secs) * 1_000_000),
                ScalarValue::Time32Millisecond(value) => {
                    value.map(|millis| i64::from(millis) * 1_000)
                }
                _ => None,
            }
        };
        let convert = |value: &ScalarValue| {
            micros_of_day(value)
                .filter(|micros| (0..86_400_000_000).contains(micros))
                .and_then(|micros| {
                    to_utc(midnight.checked_add_signed(chrono::Duration::microseconds(micros))?)
                })
        };
        let timezone = Some(Arc::from(self.timezone.as_str()));
        match &args.args[0] {
            ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(
                ScalarValue::TimestampMicrosecond(convert(value), timezone),
            )),
            ColumnarValue::Array(array) => {
                let values = (0..array.len())
                    .map(|row| ScalarValue::try_from_array(array, row).map(|v| convert(&v)))
                    .collect::<Result<Vec<_>>>()?;
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::TimestampMicrosecondArray::from(values)
                        .with_timezone_opt(timezone),
                )))
            }
        }
    }
}

fn timezone_datetime(utc: &DateTime<Utc>, timezone: &str) -> Result<NaiveDateTime> {
    if let Ok(timezone) = timezone.parse::<chrono_tz::Tz>() {
        return Ok(utc.with_timezone(&timezone).naive_local());
    }
    if let Some(offset) = parse_fixed_offset(timezone) {
        return Ok(utc.with_timezone(&offset).naive_local());
    }
    Err(DataFusionError::Execution(format!(
        "invalid session timezone {timezone}"
    )))
}

fn parse_fixed_offset(timezone: &str) -> Option<FixedOffset> {
    let bytes = timezone.as_bytes();
    if bytes.len() != 6 || !matches!(bytes[0], b'+' | b'-') || bytes[3] != b':' {
        return None;
    }
    let hours = timezone[1..3].parse::<i32>().ok()?;
    let minutes = timezone[4..6].parse::<i32>().ok()?;
    if hours > 23 || minutes > 59 {
        return None;
    }
    let seconds = (hours * 60 + minutes) * 60 * if bytes[0] == b'-' { -1 } else { 1 };
    FixedOffset::east_opt(seconds)
}

fn append_fraction(text: &mut String, nanos: u32) {
    if nanos == 0 {
        return;
    }
    let fraction = format!("{nanos:09}");
    text.push('.');
    text.push_str(fraction.trim_end_matches('0'));
}

#[cfg(test)]
mod tests {
    use super::format_temporal;
    use datafusion::common::ScalarValue;

    #[test]
    fn formats_qualified_day_time_intervals() {
        let hour = 3_600_000_000_000_i128;
        assert_eq!(
            super::format_qualified_day_time_interval(-47 * hour - 1, 1, 1),
            "INTERVAL '-47' HOUR"
        );
        assert_eq!(
            super::format_qualified_day_time_interval(26 * hour, 0, 1),
            "INTERVAL '1 02' DAY TO HOUR"
        );
        assert_eq!(
            super::format_qualified_day_time_interval(62_500_000_000, 2, 3),
            "INTERVAL '01:02.5' MINUTE TO SECOND"
        );
    }

    #[test]
    fn formats_temporal_values_with_spark_text() {
        assert_eq!(
            format_temporal(&ScalarValue::Time64Microsecond(Some(52_200_500_000)), "UTC")
                .unwrap()
                .as_deref(),
            Some("14:30:00.5")
        );
        assert_eq!(
            format_temporal(
                &ScalarValue::TimestampNanosecond(
                    Some(1_709_672_829_500_000_000),
                    Some("UTC".into())
                ),
                "UTC",
            )
            .unwrap()
            .as_deref(),
            Some("2024-03-05 21:07:09.5")
        );
        assert_eq!(
            format_temporal(
                &ScalarValue::TimestampNanosecond(Some(1_709_672_829_123_456_789), None),
                "UTC",
            )
            .unwrap()
            .as_deref(),
            Some("2024-03-05 21:07:09.123456789")
        );
    }

    #[test]
    fn formats_timestamp_instants_in_session_timezone() {
        assert_eq!(
            format_temporal(
                &ScalarValue::TimestampSecond(Some(1_709_672_829), Some("UTC".into())),
                "America/Los_Angeles",
            )
            .unwrap()
            .as_deref(),
            Some("2024-03-05 13:07:09")
        );
    }
}

/// `to_local_time` keeping its argument's nullability (Spark's
/// TIMESTAMP -> TIMESTAMP_NTZ cast is NULL only for NULL).
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkLocalTime {
    inner: datafusion::functions::datetime::to_local_time::ToLocalTimeFunc,
}

impl ScalarUDFImpl for SparkLocalTime {
    fn name(&self) -> &str {
        "spark_local_time"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(types)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(&types)?,
            args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}

pub(crate) fn local_time(arg: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(SparkLocalTime {
            inner: datafusion::functions::datetime::to_local_time::ToLocalTimeFunc::new(),
        })),
        vec![arg],
    ))
}

/// Session-local wall clock for timestamps nested in arrays, maps and
/// structs (Arrow's cast keeps the UTC one), as `to_local_time` does for a
/// top-level value. Nested timestamps come out as `Timestamp(µs)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkLocalNested {
    signature: Signature,
}

fn without_timezones(data_type: &DataType) -> DataType {
    use datafusion::arrow::datatypes::Field;
    let field = |f: &Field| Arc::new(f.clone().with_data_type(without_timezones(f.data_type())));
    match data_type {
        DataType::Timestamp(_, Some(_)) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|f| field(f)).collect()),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        other => other.clone(),
    }
}

fn localize(
    array: &datafusion::arrow::array::ArrayRef,
) -> Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{
        LargeListArray, ListArray, MapArray, StructArray, TimestampMicrosecondArray,
        as_large_list_array, as_list_array, as_map_array, as_struct_array,
    };
    use datafusion::arrow::datatypes::TimestampMicrosecondType;
    let target = without_timezones(array.data_type());
    let field = |t: &DataType| match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => f.clone(),
        _ => unreachable!(),
    };
    Ok(match array.data_type() {
        DataType::Timestamp(_, Some(tz)) => {
            let tz: datafusion::arrow::array::timezone::Tz = tz.parse()?;
            let micros = datafusion::arrow::compute::cast(
                array,
                &DataType::Timestamp(TimeUnit::Microsecond, Some(tz.to_string().into())),
            )?;
            let micros = micros
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("cast to µs");
            let local: TimestampMicrosecondArray = micros
                .iter()
                .map(|value| {
                    value.and_then(|v| {
                        datafusion::arrow::array::temporal_conversions::as_datetime_with_timezone::<
                            TimestampMicrosecondType,
                        >(v, tz)
                        .map(|d| d.naive_local().and_utc().timestamp_micros())
                    })
                })
                .collect();
            Arc::new(local)
        }
        DataType::List(_) => {
            let list = as_list_array(array);
            Arc::new(ListArray::try_new(
                field(&target),
                list.offsets().clone(),
                localize(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        DataType::LargeList(_) => {
            let list = as_large_list_array(array);
            Arc::new(LargeListArray::try_new(
                field(&target),
                list.offsets().clone(),
                localize(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        DataType::Struct(_) => {
            let structs = as_struct_array(array);
            let DataType::Struct(fields) = target else {
                unreachable!()
            };
            Arc::new(StructArray::try_new(
                fields,
                structs
                    .columns()
                    .iter()
                    .map(localize)
                    .collect::<Result<_>>()?,
                structs.nulls().cloned(),
            )?)
        }
        DataType::Map(_, sorted) => {
            let map = as_map_array(array);
            let entries: datafusion::arrow::array::ArrayRef = Arc::new(map.entries().clone());
            let entries = localize(&entries)?;
            Arc::new(MapArray::try_new(
                field(&target),
                map.offsets().clone(),
                as_struct_array(&entries).clone(),
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        _ => array.clone(),
    })
}

impl ScalarUDFImpl for SparkLocalNested {
    fn name(&self) -> &str {
        "spark_local_nested"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types
            .first()
            .map(without_timezones)
            .unwrap_or(DataType::Null))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(&types)?,
            args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        match &args.args[0] {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(localize(array)?)),
            ColumnarValue::Scalar(scalar) => {
                let array = localize(&scalar.to_array()?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &array, 0,
                )?))
            }
        }
    }
}

/// Whether `data_type` nests a timestamp with a time zone.
fn nests_timezone(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            matches!(f.data_type(), DataType::Timestamp(_, Some(_)))
                || nests_timezone(f.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|f| {
            matches!(f.data_type(), DataType::Timestamp(_, Some(_)))
                || nests_timezone(f.data_type())
        }),
        _ => false,
    }
}

/// Whether `data_type` nests a timestamp without a time zone.
fn nests_plain_timestamp(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            matches!(f.data_type(), DataType::Timestamp(_, None))
                || nests_plain_timestamp(f.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|f| {
            matches!(f.data_type(), DataType::Timestamp(_, None))
                || nests_plain_timestamp(f.data_type())
        }),
        _ => false,
    }
}

fn local_nested(arg: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(SparkLocalNested {
            signature: Signature::any(1, datafusion::logical_expr::Volatility::Immutable),
        })),
        vec![arg],
    ))
}
