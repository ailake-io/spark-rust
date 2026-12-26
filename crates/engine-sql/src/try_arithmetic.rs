//! Local implementations of Spark SQL `try_*` arithmetic.
//!
//! The functions use checked scalar arithmetic and turn arithmetic failures
//! (including divide-by-zero) into SQL NULL, matching Catalyst's TRY eval
//! mode. Integer and floating arithmetic preserve Spark's native types;
//! decimal arithmetic uses Spark's result precision/scale and NULL-on-overflow
//! behavior. `try_divide` converts numeric inputs to DOUBLE and supports
//! year-month, day-time, and calendar intervals; day-time values are limited
//! by Arrow's millisecond storage precision. DATE arithmetic covers integral
//! days and year-month/day-time/calendar intervals. TIMESTAMP arithmetic uses local
//! wall-clock calendar operations and the configured session timezone; TIME
//! arithmetic returns NULL outside the valid day range.

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use datafusion::arrow::array::{Array, ArrayRef, new_empty_array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, IntervalDayTimeType, IntervalUnit, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::str::FromStr;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ArithmeticKind {
    Add,
    Subtract,
    Multiply,
    Divide,
    Mod,
}

impl ArithmeticKind {
    fn name(self) -> &'static str {
        match self {
            Self::Add => "try_add",
            Self::Subtract => "try_subtract",
            Self::Multiply => "try_multiply",
            Self::Divide => "try_divide",
            Self::Mod => "try_mod",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TryArithmeticFunction {
    kind: ArithmeticKind,
    signature: Signature,
}

impl TryArithmeticFunction {
    pub(crate) fn new(name: &str) -> Result<Self> {
        let kind = match name {
            "try_add" => ArithmeticKind::Add,
            "try_subtract" => ArithmeticKind::Subtract,
            "try_multiply" => ArithmeticKind::Multiply,
            "try_divide" => ArithmeticKind::Divide,
            "try_mod" => ArithmeticKind::Mod,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "unknown TRY arithmetic function {name}"
                )));
            }
        };
        Ok(Self {
            kind,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    fn result_type(&self, types: &[DataType]) -> Result<DataType> {
        if let Some(types) = text_operands(types) {
            return self.result_type(&types);
        }
        let [left, right] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly 2 arguments, got {}",
                self.kind.name(),
                types.len()
            )));
        };
        // `try_add(NULL, NULL)`: Spark's NULL operands are DOUBLE.
        if *left == DataType::Null && *right == DataType::Null {
            return Ok(DataType::Float64);
        }

        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && left == right
            && is_supported_interval(left)
        {
            return Ok(left.clone());
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_date_day_arithmetic(self.kind, left, right)
        {
            return Ok(DataType::Date32);
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_date_interval_arithmetic(self.kind, left, right)
        {
            return Ok(DataType::Date32);
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_timestamp_interval_arithmetic(self.kind, left, right)
        {
            return Ok(if matches!(left, DataType::Timestamp(_, _)) {
                left.clone()
            } else {
                right.clone()
            });
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_time_interval_arithmetic(self.kind, left, right)
        {
            return Ok(
                if matches!(left, DataType::Time32(_) | DataType::Time64(_)) {
                    left.clone()
                } else {
                    right.clone()
                },
            );
        }
        if self.kind == ArithmeticKind::Multiply {
            if is_supported_interval(left)
                && (is_supported_numeric(right) || is_supported_decimal(right))
            {
                return Ok(left.clone());
            }
            if is_supported_interval(right)
                && (is_supported_numeric(left) || is_supported_decimal(left))
            {
                return Ok(right.clone());
            }
        }

        let has_decimal = is_decimal(left) || is_decimal(right);
        let supported = if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && (is_supported_date_day_arithmetic(self.kind, left, right)
                || is_supported_date_interval_arithmetic(self.kind, left, right)
                || is_supported_timestamp_interval_arithmetic(self.kind, left, right)
                || is_supported_time_interval_arithmetic(self.kind, left, right))
        {
            true
        } else if self.kind == ArithmeticKind::Divide {
            (is_supported_numeric(left)
                || is_supported_decimal(left)
                || is_supported_interval(left))
                && (is_supported_numeric(right) || is_supported_decimal(right))
        } else if self.kind == ArithmeticKind::Multiply
            && (is_supported_interval(left) || is_supported_interval(right))
        {
            (is_supported_interval(left)
                && (is_supported_numeric(right) || is_supported_decimal(right)))
                || (is_supported_interval(right)
                    && (is_supported_numeric(left) || is_supported_decimal(left)))
        } else if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && !has_decimal
            && (*left == DataType::Null || *right == DataType::Null)
        {
            let other = if *left == DataType::Null { right } else { left };
            is_supported_interval(other) || is_supported_numeric(other)
        } else if has_decimal {
            (is_supported_numeric(left) || is_decimal(left))
                && (is_supported_numeric(right) || is_decimal(right))
        } else {
            is_supported_numeric(left) && is_supported_numeric(right)
        };
        if !supported {
            return Err(DataFusionError::Plan(format!(
                "{} does not support argument types {left} and {right} in the current native implementation",
                self.kind.name()
            )));
        }
        if has_decimal {
            if matches!(left, DataType::Float32 | DataType::Float64)
                || matches!(right, DataType::Float32 | DataType::Float64)
            {
                return Ok(DataType::Float64);
            }
            if let (Some((p1, s1)), Some((p2, s2))) =
                (decimal_operand(left), decimal_operand(right))
            {
                return Ok(spark_decimal_result_type(self.kind, p1, s1, p2, s2));
            }
        }
        if self.kind == ArithmeticKind::Divide {
            if is_supported_interval(left) {
                return Ok(left.clone());
            }
            if left == &DataType::Null && right == &DataType::Null {
                return Ok(DataType::Null);
            }
            return Ok(DataType::Float64);
        }
        if left == &DataType::Null {
            return Ok(right.clone());
        }
        if right == &DataType::Null {
            return Ok(left.clone());
        }
        datafusion::logical_expr::type_coercion::binary::type_union_resolution(types).ok_or_else(
            || {
                DataFusionError::Plan(format!(
                    "{} operands have no common numeric type: {left} and {right}",
                    self.kind.name()
                ))
            },
        )
    }
}

impl ScalarUDFImpl for TryArithmeticFunction {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        self.result_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let output_type = self.result_type(&types)?;
        let interval_labels = args
            .arg_fields
            .iter()
            .filter_map(|field| {
                field
                    .metadata()
                    .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
            })
            .collect::<Vec<_>>();
        let interval_label = if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && matches!(&output_type, DataType::Interval(_))
            && !interval_labels.is_empty()
            && interval_labels
                .iter()
                .all(|label| *label == interval_labels[0])
        {
            Some((*interval_labels[0]).clone())
        } else {
            match &output_type {
                DataType::Interval(IntervalUnit::YearMonth) => Some("year to month".to_owned()),
                DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano) => {
                    Some("day to second".to_owned())
                }
                _ => None,
            }
        };
        let field = Field::new(self.name(), output_type, true);
        Ok(Arc::new(if let Some(interval_label) = interval_label {
            field.with_metadata(
                [(
                    crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    interval_label,
                )]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            )
        } else {
            field
        }))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        // A STRING operand is its number; one that is not becomes NULL.
        if let Some(numbers) = text_operands(&types) {
            let options = datafusion::arrow::compute::CastOptions { safe: true, ..Default::default() };
            for (index, number) in numbers.iter().enumerate() {
                if &types[index] != number {
                    args.args[index] = args.args[index].cast_to(number, Some(&options))?;
                    args.arg_fields[index] = Arc::new(Field::new(format!("c{index}"), number.clone(), true));
                }
            }
            return self.invoke_with_args(args);
        }
        let output_type = self.result_type(&types)?;
        let scalar_result = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&output_type)));
        }

        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_date_day_arithmetic(self.kind, &types[0], &types[1])
        {
            return invoke_date_day_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                scalar_result,
            );
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_timestamp_interval_arithmetic(self.kind, &types[0], &types[1])
        {
            let session_timezone = args
                .config_options
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned());
            return invoke_timestamp_interval_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                &output_type,
                session_timezone.as_deref(),
                scalar_result,
            );
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_time_interval_arithmetic(self.kind, &types[0], &types[1])
        {
            return invoke_time_interval_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                &output_type,
                scalar_result,
            );
        }
        if matches!(self.kind, ArithmeticKind::Add | ArithmeticKind::Subtract)
            && is_supported_date_interval_arithmetic(self.kind, &types[0], &types[1])
        {
            return invoke_date_interval_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                scalar_result,
            );
        }

        if self.kind == ArithmeticKind::Divide && is_supported_interval(&types[0]) {
            return invoke_interval_divide(
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                output_type,
                scalar_result,
            );
        }

        if self.kind == ArithmeticKind::Multiply
            && (is_supported_interval(&types[0]) || is_supported_interval(&types[1]))
        {
            return invoke_interval_multiply(
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                output_type,
                scalar_result,
            );
        }

        if let DataType::Decimal128(precision, scale) = &output_type {
            return invoke_decimal_arithmetic(
                self.kind,
                args.args[0].to_array(rows)?,
                args.args[1].to_array(rows)?,
                &types[0],
                &types[1],
                *precision,
                *scale,
                output_type,
                scalar_result,
            );
        }

        let compute_type = if self.kind == ArithmeticKind::Divide {
            DataType::Float64
        } else if types[0] == DataType::Null {
            types[1].clone()
        } else {
            self.result_type(&types)?
        };
        let left = cast(&args.args[0].to_array(rows)?, &compute_type)?;
        let right = cast(&args.args[1].to_array(rows)?, &compute_type)?;
        let mut output = Vec::with_capacity(rows);

        for row in 0..rows {
            if left.is_null(row) || right.is_null(row) {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            let left_value = ScalarValue::try_from_array(&left, row)?;
            let right_value = ScalarValue::try_from_array(&right, row)?;
            if matches!(self.kind, ArithmeticKind::Divide | ArithmeticKind::Mod)
                && is_zero(&right_value)
            {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }

            // Java's integral remainder is defined for MIN_VALUE % -1 and
            // evaluates to zero. Rust's checked remainder reports overflow
            // for the same pair, but Spark's Remainder expression does not
            // apply the special overflow check used by integral division.
            if self.kind == ArithmeticKind::Mod
                && is_min_remainder_by_negative_one(&left_value, &right_value)
            {
                output.push(ScalarValue::new_zero(&output_type)?);
                continue;
            }

            let result = match self.kind {
                ArithmeticKind::Add => left_value.add_checked(&right_value),
                ArithmeticKind::Subtract => left_value.sub_checked(&right_value),
                ArithmeticKind::Multiply => left_value.mul_checked(&right_value),
                ArithmeticKind::Divide => left_value.div(&right_value),
                ArithmeticKind::Mod => left_value.rem(&right_value),
            }
            .ok();
            let Some(result) = result else {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            };
            let result_array = result.to_array_of_size(1)?;
            let result_array = cast(&result_array, &output_type)?;
            output.push(ScalarValue::try_from_array(&result_array, 0)?);
        }

        let array = ScalarValue::iter_to_array(output.into_iter())?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array as ArrayRef))
        }
    }
}

fn is_supported_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
    )
}

fn is_supported_date_day_arithmetic(
    kind: ArithmeticKind,
    left: &DataType,
    right: &DataType,
) -> bool {
    let is_day_count = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32
        )
    };
    match kind {
        ArithmeticKind::Add => {
            (left == &DataType::Date32 && is_day_count(right))
                || (right == &DataType::Date32 && is_day_count(left))
        }
        ArithmeticKind::Subtract => left == &DataType::Date32 && is_day_count(right),
        _ => false,
    }
}

fn is_supported_date_interval_arithmetic(
    kind: ArithmeticKind,
    left: &DataType,
    right: &DataType,
) -> bool {
    let is_date_interval = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Interval(
                IntervalUnit::YearMonth | IntervalUnit::DayTime | IntervalUnit::MonthDayNano
            )
        )
    };
    match kind {
        ArithmeticKind::Add => {
            (left == &DataType::Date32 && is_date_interval(right))
                || (right == &DataType::Date32 && is_date_interval(left))
        }
        ArithmeticKind::Subtract => left == &DataType::Date32 && is_date_interval(right),
        _ => false,
    }
}

fn is_supported_timestamp_interval_arithmetic(
    kind: ArithmeticKind,
    left: &DataType,
    right: &DataType,
) -> bool {
    let (timestamp, interval) = match (kind, left, right) {
        (ArithmeticKind::Add, DataType::Timestamp(_, _), interval) => (left, interval),
        (ArithmeticKind::Add, interval, DataType::Timestamp(_, _)) => (right, interval),
        (ArithmeticKind::Subtract, DataType::Timestamp(_, _), interval) => (left, interval),
        _ => return false,
    };
    matches!(timestamp, DataType::Timestamp(_, _)) && is_supported_interval(interval)
}

fn is_supported_time_interval_arithmetic(
    kind: ArithmeticKind,
    left: &DataType,
    right: &DataType,
) -> bool {
    let is_time = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
                | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        )
    };
    let is_time_interval = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    };
    match kind {
        ArithmeticKind::Add => {
            (is_time(left) && is_time_interval(right)) || (is_time_interval(left) && is_time(right))
        }
        ArithmeticKind::Subtract => is_time(left) && is_time_interval(right),
        _ => false,
    }
}

fn invoke_date_day_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    use datafusion::arrow::array::{Date32Array, Int32Array};

    let date_on_left = left_type == &DataType::Date32;
    let date_array = if date_on_left { &left } else { &right };
    let day_array = if date_on_left { &right } else { &left };
    let days = cast(day_array, &DataType::Int32)?;
    let dates = date_array
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| DataFusionError::Internal("date try arithmetic expected DATE32".into()))?;
    let days = days.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
        DataFusionError::Internal("date try arithmetic expected integral day count".into())
    })?;
    let mut output = Vec::with_capacity(dates.len());
    for row in 0..dates.len() {
        if dates.is_null(row) || days.is_null(row) {
            output.push(None);
            continue;
        }
        let date = dates.value(row);
        let days = days.value(row);
        let result = if kind == ArithmeticKind::Subtract {
            date.checked_sub(days)
        } else {
            date.checked_add(days)
        };
        output.push(result);
    }
    let array = Arc::new(Date32Array::from(output)) as ArrayRef;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn invoke_date_interval_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    use datafusion::arrow::array::{
        Date32Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray,
    };

    let date_on_left = left_type == &DataType::Date32;
    let date_array = if date_on_left { &left } else { &right };
    let interval_array = if date_on_left { &right } else { &left };
    let dates = date_array
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| DataFusionError::Internal("date try arithmetic expected DATE32".into()))?;
    let mut output = Vec::with_capacity(dates.len());
    for row in 0..dates.len() {
        if dates.is_null(row) || interval_array.is_null(row) {
            output.push(None);
            continue;
        }
        let (months, days, nanos) = match interval_array.data_type() {
            DataType::Interval(IntervalUnit::YearMonth) => {
                let intervals = interval_array
                    .as_any()
                    .downcast_ref::<IntervalYearMonthArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "date try arithmetic expected YEAR-MONTH interval".into(),
                        )
                    })?;
                (intervals.value(row), 0_i32, 0_i64)
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                let intervals = interval_array
                    .as_any()
                    .downcast_ref::<IntervalDayTimeArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "date try arithmetic expected DAY-TIME interval".into(),
                        )
                    })?;
                let (days, millis) = datafusion::arrow::datatypes::IntervalDayTimeType::to_parts(
                    intervals.value(row),
                );
                if millis != 0 {
                    // Spark's ANSI date + day-time interval rejects sub-day
                    // values. TRY catches that runtime error and returns NULL.
                    output.push(None);
                    continue;
                }
                (0, days, 0_i64)
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let intervals = interval_array
                    .as_any()
                    .downcast_ref::<IntervalMonthDayNanoArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "date try arithmetic expected calendar interval".into(),
                        )
                    })?;
                datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(
                    intervals.value(row),
                )
            }
            _ => {
                return Err(DataFusionError::Internal(
                    "date try arithmetic received an unsupported interval type".into(),
                ));
            }
        };
        if nanos != 0 {
            // Spark's DateAddInterval requires the calendar interval's
            // microsecond component to be zero, even for a whole-day span.
            output.push(None);
            continue;
        }
        let (months, days, nanos) = if kind == ArithmeticKind::Subtract {
            let (Some(months), Some(days), Some(nanos)) = (
                months.checked_neg(),
                days.checked_neg(),
                nanos.checked_neg(),
            ) else {
                output.push(None);
                continue;
            };
            (months, days, nanos)
        } else {
            (months, days, nanos)
        };
        let Some(month_shifted) = crate::add_months::add_months_days(dates.value(row), months).ok()
        else {
            output.push(None);
            continue;
        };
        let Some(day_shifted) = month_shifted.checked_add(days) else {
            output.push(None);
            continue;
        };
        let nanos_days = nanos.div_euclid(86_400_000_000_000_i64);
        let Some(nanos_days) = i32::try_from(nanos_days).ok() else {
            output.push(None);
            continue;
        };
        output.push(day_shifted.checked_add(nanos_days));
    }

    let array = Arc::new(Date32Array::from(output)) as ArrayRef;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn invoke_timestamp_interval_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    output_type: &DataType,
    session_timezone: Option<&str>,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    use chrono::{Duration, Months};

    let timestamp_on_left = matches!(left_type, DataType::Timestamp(_, _));
    let timestamp_array = if timestamp_on_left { &left } else { &right };
    let interval_array = if timestamp_on_left { &right } else { &left };
    let timestamp_type = if timestamp_on_left {
        left_type
    } else {
        right_type
    };
    let DataType::Timestamp(unit, timestamp_timezone) = timestamp_type else {
        return Err(DataFusionError::Internal(
            "timestamp try arithmetic expected TIMESTAMP".into(),
        ));
    };
    let timezone = if timestamp_timezone.is_some() {
        let timezone_name = session_timezone
            .or(timestamp_timezone.as_deref())
            .unwrap_or("UTC");
        Some(crate::date_trunc::parse_timezone(timezone_name)?)
    } else {
        None
    };

    let mut output = Vec::with_capacity(timestamp_array.len());
    for row in 0..timestamp_array.len() {
        if timestamp_array.is_null(row) || interval_array.is_null(row) {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        }
        let timestamp_value = ScalarValue::try_from_array(timestamp_array, row)?;
        let Some(timestamp_raw) = timestamp_raw_value(&timestamp_value) else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        let interval_value = ScalarValue::try_from_array(interval_array, row)?;
        let Some((mut months, mut days, mut nanos)) = interval_parts(&interval_value) else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        if kind == ArithmeticKind::Subtract {
            let (Some(neg_months), Some(neg_days), Some(neg_nanos)) = (
                months.checked_neg(),
                days.checked_neg(),
                nanos.checked_neg(),
            ) else {
                output.push(ScalarValue::try_new_null(output_type)?);
                continue;
            };
            months = neg_months;
            days = neg_days;
            nanos = neg_nanos;
        }

        let Some(local) = timestamp_to_local(timestamp_raw, unit, timezone.as_ref()) else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        let shifted_month = if months >= 0 {
            local.checked_add_months(Months::new(months as u32))
        } else {
            local.checked_sub_months(Months::new(months.unsigned_abs()))
        };
        let Some(shifted_month) = shifted_month else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        let Some(shifted_days) = shifted_month.checked_add_signed(Duration::days(i64::from(days)))
        else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        let Some(result_local) = shifted_days.checked_add_signed(Duration::nanoseconds(nanos))
        else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        let Some(result_raw) = local_to_timestamp_raw(result_local, unit, timezone.as_ref()) else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        output.push(timestamp_scalar(output_type, result_raw)?);
    }

    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn timestamp_raw_value(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::TimestampSecond(Some(value), _)
        | ScalarValue::TimestampMillisecond(Some(value), _)
        | ScalarValue::TimestampMicrosecond(Some(value), _)
        | ScalarValue::TimestampNanosecond(Some(value), _) => Some(*value),
        _ => None,
    }
}

fn interval_parts(value: &ScalarValue) -> Option<(i32, i32, i64)> {
    match value {
        ScalarValue::IntervalYearMonth(Some(months)) => Some((*months, 0, 0)),
        ScalarValue::IntervalDayTime(Some(interval)) => {
            let (days, millis) = IntervalDayTimeType::to_parts(*interval);
            Some((0, days, i64::from(millis) * 1_000_000))
        }
        ScalarValue::IntervalMonthDayNano(Some(interval)) => {
            Some(datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(*interval))
        }
        _ => None,
    }
}

fn timestamp_to_local(
    raw: i64,
    unit: &TimeUnit,
    timezone: Option<&crate::date_trunc::ParsedTimezone>,
) -> Option<chrono::NaiveDateTime> {
    let nanos_per_unit = match unit {
        TimeUnit::Second => 1_000_000_000_i128,
        TimeUnit::Millisecond => 1_000_000_i128,
        TimeUnit::Microsecond => 1_000_i128,
        TimeUnit::Nanosecond => 1_i128,
    };
    let total_nanos = i128::from(raw).checked_mul(nanos_per_unit)?;
    let seconds = i64::try_from(total_nanos.div_euclid(1_000_000_000)).ok()?;
    let nanos = u32::try_from(total_nanos.rem_euclid(1_000_000_000)).ok()?;
    let utc = chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, nanos)?;
    match timezone {
        None => Some(utc.naive_utc()),
        Some(crate::date_trunc::ParsedTimezone::Fixed(offset)) => {
            Some(utc.with_timezone(offset).naive_local())
        }
        Some(crate::date_trunc::ParsedTimezone::Iana(zone)) => {
            Some(utc.with_timezone(zone).naive_local())
        }
    }
}

fn local_to_timestamp_raw(
    local: chrono::NaiveDateTime,
    unit: &TimeUnit,
    timezone: Option<&crate::date_trunc::ParsedTimezone>,
) -> Option<i64> {
    let utc = match timezone {
        None => local.and_utc(),
        Some(timezone) => crate::date_trunc::local_to_instant(local, timezone).ok()?,
    };
    let units_per_second = match unit {
        TimeUnit::Second => 1_i128,
        TimeUnit::Millisecond => 1_000_i128,
        TimeUnit::Microsecond => 1_000_000_i128,
        TimeUnit::Nanosecond => 1_000_000_000_i128,
    };
    let nanos_per_unit = 1_000_000_000_i128 / units_per_second;
    let raw = i128::from(utc.timestamp())
        .checked_mul(units_per_second)?
        .checked_add(i128::from(utc.timestamp_subsec_nanos()) / nanos_per_unit)?;
    i64::try_from(raw).ok()
}

fn timestamp_scalar(data_type: &DataType, value: i64) -> Result<ScalarValue> {
    match data_type {
        DataType::Timestamp(TimeUnit::Second, timezone) => {
            Ok(ScalarValue::TimestampSecond(Some(value), timezone.clone()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, timezone) => Ok(
            ScalarValue::TimestampMillisecond(Some(value), timezone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, timezone) => Ok(
            ScalarValue::TimestampMicrosecond(Some(value), timezone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => Ok(
            ScalarValue::TimestampNanosecond(Some(value), timezone.clone()),
        ),
        _ => Err(DataFusionError::Internal(
            "timestamp try arithmetic returned a non-TIMESTAMP type".into(),
        )),
    }
}

fn invoke_time_interval_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    output_type: &DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    let time_on_left = matches!(left_type, DataType::Time32(_) | DataType::Time64(_));
    let time_array = if time_on_left { &left } else { &right };
    let interval_array = if time_on_left { &right } else { &left };
    let time_type = if time_on_left { left_type } else { right_type };
    let unit = match time_type {
        DataType::Time32(unit) | DataType::Time64(unit) => unit,
        _ => {
            return Err(DataFusionError::Internal(
                "time try arithmetic expected TIME".into(),
            ));
        }
    };
    let nanos_per_unit = match unit {
        TimeUnit::Second => 1_000_000_000_i128,
        TimeUnit::Millisecond => 1_000_000_i128,
        TimeUnit::Microsecond => 1_000_i128,
        TimeUnit::Nanosecond => 1_i128,
    };
    let nanos_per_day = 86_400_000_000_000_i128;
    let mut output = Vec::with_capacity(time_array.len());
    for row in 0..time_array.len() {
        if time_array.is_null(row) || interval_array.is_null(row) {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        }
        let time = ScalarValue::try_from_array(time_array, row)?;
        let time_raw = match time {
            ScalarValue::Time32Second(Some(value))
            | ScalarValue::Time32Millisecond(Some(value)) => i64::from(value),
            ScalarValue::Time64Microsecond(Some(value))
            | ScalarValue::Time64Nanosecond(Some(value)) => value,
            _ => {
                output.push(ScalarValue::try_new_null(output_type)?);
                continue;
            }
        };
        let interval = ScalarValue::try_from_array(interval_array, row)?;
        let Some((months, days, nanos)) = interval_parts(&interval) else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        if months != 0 {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        }
        let interval_nanos = i128::from(days) * nanos_per_day + i128::from(nanos);
        let result_nanos = i128::from(time_raw) * nanos_per_unit
            + if kind == ArithmeticKind::Subtract {
                -interval_nanos
            } else {
                interval_nanos
            };
        if !(0..nanos_per_day).contains(&result_nanos) {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        }
        let result = i64::try_from(result_nanos / nanos_per_unit).ok();
        let Some(result) = result else {
            output.push(ScalarValue::try_new_null(output_type)?);
            continue;
        };
        output.push(time_scalar(output_type, result)?);
    }

    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn time_scalar(data_type: &DataType, value: i64) -> Result<ScalarValue> {
    match data_type {
        DataType::Time32(TimeUnit::Second) => i32::try_from(value)
            .map(|value| ScalarValue::Time32Second(Some(value)))
            .map_err(|_| DataFusionError::Internal("TIME result is out of range".into())),
        DataType::Time32(TimeUnit::Millisecond) => i32::try_from(value)
            .map(|value| ScalarValue::Time32Millisecond(Some(value)))
            .map_err(|_| DataFusionError::Internal("TIME result is out of range".into())),
        DataType::Time64(TimeUnit::Microsecond) => Ok(ScalarValue::Time64Microsecond(Some(value))),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(ScalarValue::Time64Nanosecond(Some(value))),
        _ => Err(DataFusionError::Internal(
            "time try arithmetic returned a non-TIME type".into(),
        )),
    }
}

fn is_supported_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn is_supported_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Interval(
            IntervalUnit::YearMonth | IntervalUnit::DayTime | IntervalUnit::MonthDayNano
        )
    )
}

fn is_decimal(data_type: &DataType) -> bool {
    is_supported_decimal(data_type)
}

/// Spark's types of STRING operands: BIGINT next to an integral one,
/// DOUBLE otherwise.
fn text_operands(types: &[DataType]) -> Option<Vec<DataType>> {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    if !types.iter().any(text) {
        return None;
    }
    let integral = types.iter().any(DataType::is_integer);
    Some(
        types
            .iter()
            .map(|t| match t {
                t if text(t) && integral => DataType::Int64,
                t if text(t) => DataType::Float64,
                other => other.clone(),
            })
            .collect(),
    )
}

fn decimal_operand(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        // A NULL literal next to a DECIMAL is DECIMAL(1, 0).
        DataType::Null => Some((1, 0)),
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((20, 0)),
        _ => None,
    }
}

fn spark_decimal_result_type(kind: ArithmeticKind, p1: u8, s1: i8, p2: u8, s2: i8) -> DataType {
    let scale = s1.max(s2);
    let integral1 = i32::from(p1) - i32::from(s1);
    let integral2 = i32::from(p2) - i32::from(s2);
    let (precision, scale) = match kind {
        ArithmeticKind::Add | ArithmeticKind::Subtract => (
            i32::from(scale) + integral1.max(integral2) + 1,
            i32::from(scale),
        ),
        ArithmeticKind::Multiply => (
            i32::from(p1) + i32::from(p2) + 1,
            i32::from(s1) + i32::from(s2),
        ),
        ArithmeticKind::Mod => (
            integral1.min(integral2) + i32::from(scale),
            i32::from(scale),
        ),
        ArithmeticKind::Divide => {
            let scale = 6.max(i32::from(s1) + i32::from(p2) + 1);
            (integral1 + i32::from(s2) + scale, scale)
        }
    };
    let scale = if precision > 38 {
        let integral_digits = precision - scale;
        let min_scale = if scale < 0 { scale } else { scale.min(6) };
        (38 - integral_digits).max(min_scale)
    } else {
        scale
    };
    DataType::Decimal128(
        precision.clamp(1, 38) as u8,
        scale.clamp(i32::from(i8::MIN), i32::from(i8::MAX)) as i8,
    )
}

fn invoke_decimal_arithmetic(
    kind: ArithmeticKind,
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    precision: u8,
    scale: i8,
    output_type: DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    use datafusion::arrow::array::Decimal128Array;

    let (left_precision, left_scale) = decimal_operand(left_type).unwrap_or((precision, scale));
    let (right_precision, right_scale) = decimal_operand(right_type).unwrap_or((precision, scale));
    let left = cast(&left, &DataType::Decimal128(left_precision, left_scale))?;
    let right = cast(&right, &DataType::Decimal128(right_precision, right_scale))?;
    let left = left
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("decimal try arithmetic expected DECIMAL128".into())
        })?;
    let right = right
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("decimal try arithmetic expected DECIMAL128".into())
        })?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let lhs = decimal_value(left.value(row), left_scale)?;
        let rhs = decimal_value(right.value(row), right_scale)?;
        let result = match kind {
            ArithmeticKind::Add => lhs + rhs,
            ArithmeticKind::Subtract => lhs - rhs,
            ArithmeticKind::Multiply => lhs * rhs,
            ArithmeticKind::Mod if rhs == BigDecimal::from(0) => {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            ArithmeticKind::Mod => lhs % rhs,
            ArithmeticKind::Divide if rhs == BigDecimal::from(0) => {
                output.push(ScalarValue::try_new_null(&output_type)?);
                continue;
            }
            ArithmeticKind::Divide => lhs / rhs,
        }
        .with_scale_round(i64::from(scale), RoundingMode::HalfUp);
        let (coefficient, _) = result.as_bigint_and_exponent();
        if coefficient.to_str_radix(10).trim_start_matches('-').len() > usize::from(precision) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let Some(value) = coefficient.to_i128() else {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        };
        output.push(ScalarValue::Decimal128(Some(value), precision, scale));
    }
    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn invoke_interval_divide(
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    output_type: DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let interval = ScalarValue::try_from_array(&left, row)?;
        let divisor = ScalarValue::try_from_array(&right, row)?;
        let result = match (left_type, interval) {
            (
                DataType::Interval(IntervalUnit::YearMonth),
                ScalarValue::IntervalYearMonth(Some(months)),
            ) => round_interval_division(i64::from(months), &divisor, right_type)
                .and_then(|value| i32::try_from(value).ok())
                .map(|months| ScalarValue::IntervalYearMonth(Some(months))),
            (
                DataType::Interval(IntervalUnit::DayTime),
                ScalarValue::IntervalDayTime(Some(interval)),
            ) => {
                let (days, millis) = IntervalDayTimeType::to_parts(interval);
                let total_millis = i64::from(days) * 86_400_000 + i64::from(millis);
                round_interval_division(total_millis, &divisor, right_type).and_then(|value| {
                    let days = i32::try_from(value.div_euclid(86_400_000)).ok()?;
                    let millis = i32::try_from(value.rem_euclid(86_400_000)).ok()?;
                    Some(ScalarValue::IntervalDayTime(Some(
                        IntervalDayTimeType::make_value(days, millis),
                    )))
                })
            }
            (
                DataType::Interval(IntervalUnit::MonthDayNano),
                ScalarValue::IntervalMonthDayNano(Some(interval)),
            ) => {
                let (months, days, nanos) =
                    datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(interval);
                divide_calendar_interval(months, days, nanos, &divisor).map(
                    |(months, days, nanos)| {
                        ScalarValue::IntervalMonthDayNano(Some(
                            datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                                months, days, nanos,
                            ),
                        ))
                    },
                )
            }
            _ => None,
        };
        output.push(result.unwrap_or(ScalarValue::try_new_null(&output_type)?));
    }
    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn invoke_interval_multiply(
    left: ArrayRef,
    right: ArrayRef,
    left_type: &DataType,
    right_type: &DataType,
    output_type: DataType,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    let (interval_array, interval_type, multiplier_array, multiplier_type) =
        if is_supported_interval(left_type) {
            (&left, left_type, &right, right_type)
        } else {
            (&right, right_type, &left, left_type)
        };
    let mut output = Vec::with_capacity(interval_array.len());
    for row in 0..interval_array.len() {
        if interval_array.is_null(row) || multiplier_array.is_null(row) {
            output.push(ScalarValue::try_new_null(&output_type)?);
            continue;
        }
        let interval = ScalarValue::try_from_array(interval_array, row)?;
        let multiplier = ScalarValue::try_from_array(multiplier_array, row)?;
        let result = match (interval_type, interval) {
            (
                DataType::Interval(IntervalUnit::YearMonth),
                ScalarValue::IntervalYearMonth(Some(months)),
            ) => round_interval_multiplication(i64::from(months), &multiplier, multiplier_type)
                .and_then(|value| i32::try_from(value).ok())
                .map(|months| ScalarValue::IntervalYearMonth(Some(months))),
            (
                DataType::Interval(IntervalUnit::DayTime),
                ScalarValue::IntervalDayTime(Some(interval)),
            ) => {
                let (days, millis) = IntervalDayTimeType::to_parts(interval);
                let total_millis = i64::from(days) * 86_400_000 + i64::from(millis);
                round_interval_multiplication(total_millis, &multiplier, multiplier_type).and_then(
                    |value| {
                        let days = i32::try_from(value.div_euclid(86_400_000)).ok()?;
                        let millis = i32::try_from(value.rem_euclid(86_400_000)).ok()?;
                        Some(ScalarValue::IntervalDayTime(Some(
                            IntervalDayTimeType::make_value(days, millis),
                        )))
                    },
                )
            }
            (
                DataType::Interval(IntervalUnit::MonthDayNano),
                ScalarValue::IntervalMonthDayNano(Some(interval)),
            ) => {
                let (months, days, nanos) =
                    datafusion::arrow::datatypes::IntervalMonthDayNanoType::to_parts(interval);
                multiply_calendar_interval(months, days, nanos, &multiplier).map(
                    |(months, days, nanos)| {
                        ScalarValue::IntervalMonthDayNano(Some(
                            datafusion::arrow::datatypes::IntervalMonthDayNanoType::make_value(
                                months, days, nanos,
                            ),
                        ))
                    },
                )
            }
            _ => None,
        };
        output.push(result.unwrap_or(ScalarValue::try_new_null(&output_type)?));
    }
    let array = ScalarValue::iter_to_array(output.into_iter())?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn round_interval_multiplication(
    interval: i64,
    multiplier: &ScalarValue,
    multiplier_type: &DataType,
) -> Option<i64> {
    if is_decimal(multiplier_type) {
        let (precision, scale) = decimal_operand(multiplier_type)?;
        let decimal = multiplier
            .cast_to(&DataType::Decimal128(precision, scale))
            .ok()?;
        let ScalarValue::Decimal128(Some(coefficient), _, _) = decimal else {
            return None;
        };
        let multiplier = decimal_value(coefficient, scale).ok()?;
        let product =
            (BigDecimal::from(interval) * multiplier).with_scale_round(0, RoundingMode::HalfUp);
        return product.to_i64();
    }

    match multiplier {
        ScalarValue::Int8(Some(value)) => interval.checked_mul(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => interval.checked_mul(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => interval.checked_mul(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => interval.checked_mul(*value),
        ScalarValue::Float32(Some(value)) => {
            round_float_interval_multiplication(interval, f64::from(*value))
        }
        ScalarValue::Float64(Some(value)) => round_float_interval_multiplication(interval, *value),
        _ => None,
    }
}

fn round_float_interval_multiplication(interval: i64, multiplier: f64) -> Option<i64> {
    if !multiplier.is_finite() {
        return None;
    }
    let product = (interval as f64 * multiplier).round();
    if !product.is_finite() || product < i64::MIN as f64 || product >= -(i64::MIN as f64) {
        return None;
    }
    Some(product as i64)
}

fn multiply_calendar_interval(
    months: i32,
    days: i32,
    nanos: i64,
    multiplier: &ScalarValue,
) -> Option<(i32, i32, i64)> {
    let multiplier = numeric_scalar_to_f64(multiplier)?;
    if !multiplier.is_finite() {
        return None;
    }
    let months = (f64::from(months) * multiplier).trunc();
    let days_with_fraction = f64::from(days) * multiplier;
    let days = days_with_fraction.trunc();
    let fractional_day_micros = (days_with_fraction - days) * 86_400_000_000.0;
    let micros = (nanos as f64 / 1_000.0 * multiplier + fractional_day_micros).round();
    if !months.is_finite()
        || !days.is_finite()
        || !micros.is_finite()
        || months < i32::MIN as f64
        || months > i32::MAX as f64
        || days < i32::MIN as f64
        || days > i32::MAX as f64
        || micros < i64::MIN as f64
        || micros >= -(i64::MIN as f64)
    {
        return None;
    }
    let nanos = (micros as i64).checked_mul(1_000)?;
    Some((months as i32, days as i32, nanos))
}

/// Spark's legacy calendar interval divides each component as a floating
/// point number, carries fractional days into the time component, and rounds
/// the final time value to microseconds.
fn divide_calendar_interval(
    months: i32,
    days: i32,
    nanos: i64,
    divisor: &ScalarValue,
) -> Option<(i32, i32, i64)> {
    let divisor = numeric_scalar_to_f64(divisor)?;
    if divisor == 0.0 || !divisor.is_finite() {
        return None;
    }
    let months = (f64::from(months) / divisor).trunc();
    let days_with_fraction = f64::from(days) / divisor;
    let days = days_with_fraction.trunc();
    let fractional_day_micros = (days_with_fraction - days) * 86_400_000_000.0;
    let micros = (nanos as f64 / 1_000.0 / divisor + fractional_day_micros).round();
    if !months.is_finite()
        || !days.is_finite()
        || !micros.is_finite()
        || months < i32::MIN as f64
        || months > i32::MAX as f64
        || days < i32::MIN as f64
        || days > i32::MAX as f64
        || micros < i64::MIN as f64
        || micros >= -(i64::MIN as f64)
    {
        return None;
    }
    let nanos = (micros as i64).checked_mul(1_000)?;
    Some((months as i32, days as i32, nanos))
}

fn numeric_scalar_to_f64(value: &ScalarValue) -> Option<f64> {
    match value.cast_to(&DataType::Float64).ok()? {
        ScalarValue::Float64(value) => value,
        _ => None,
    }
}

/// Spark rounds interval division to the nearest unit with HALF_UP semantics.
/// Day-time interval values use milliseconds in Arrow's storage type.
fn round_interval_division(
    interval: i64,
    divisor: &ScalarValue,
    divisor_type: &DataType,
) -> Option<i64> {
    if is_decimal(divisor_type) {
        let (precision, scale) = decimal_operand(divisor_type)?;
        let decimal = divisor
            .cast_to(&DataType::Decimal128(precision, scale))
            .ok()?;
        let ScalarValue::Decimal128(Some(coefficient), _, _) = decimal else {
            return None;
        };
        let divisor = decimal_value(coefficient, scale).ok()?;
        if divisor == BigDecimal::from(0) {
            return None;
        }
        let quotient =
            (BigDecimal::from(interval) / divisor).with_scale_round(0, RoundingMode::HalfUp);
        return quotient.to_i64();
    }

    match divisor {
        ScalarValue::Int8(Some(value)) => round_integral_division(interval, i64::from(*value)),
        ScalarValue::Int16(Some(value)) => round_integral_division(interval, i64::from(*value)),
        ScalarValue::Int32(Some(value)) => round_integral_division(interval, i64::from(*value)),
        ScalarValue::Int64(Some(value)) => round_integral_division(interval, *value),
        ScalarValue::Float32(Some(value)) => {
            round_float_interval_division(interval, f64::from(*value))
        }
        ScalarValue::Float64(Some(value)) => round_float_interval_division(interval, *value),
        _ => None,
    }
}

fn round_integral_division(dividend: i64, divisor: i64) -> Option<i64> {
    if divisor == 0 {
        return None;
    }
    let numerator = i128::from(dividend);
    let denominator = i128::from(divisor);
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    let rounded = if remainder.abs() * 2 >= denominator.abs() {
        quotient
            + if (numerator < 0) == (denominator < 0) {
                1
            } else {
                -1
            }
    } else {
        quotient
    };
    i64::try_from(rounded).ok()
}

fn round_float_interval_division(dividend: i64, divisor: f64) -> Option<i64> {
    if divisor == 0.0 || !divisor.is_finite() {
        return None;
    }
    let quotient = (dividend as f64 / divisor).round();
    if !quotient.is_finite() || quotient < i64::MIN as f64 || quotient >= -(i64::MIN as f64) {
        return None;
    }
    Some(quotient as i64)
}

fn decimal_value(coefficient: i128, scale: i8) -> Result<BigDecimal> {
    BigDecimal::from_str(&format!("{coefficient}e{}", -i64::from(scale))).map_err(|error| {
        DataFusionError::Internal(format!("invalid decimal try arithmetic value: {error}"))
    })
}

fn is_zero(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Int8(Some(value)) => *value == 0,
        ScalarValue::Int16(Some(value)) => *value == 0,
        ScalarValue::Int32(Some(value)) => *value == 0,
        ScalarValue::Int64(Some(value)) => *value == 0,
        ScalarValue::Float32(Some(value)) => *value == 0.0,
        ScalarValue::Float64(Some(value)) => *value == 0.0,
        _ => false,
    }
}

fn is_min_remainder_by_negative_one(left: &ScalarValue, right: &ScalarValue) -> bool {
    matches!(
        (left, right),
        (
            ScalarValue::Int8(Some(i8::MIN)),
            ScalarValue::Int8(Some(-1))
        ) | (
            ScalarValue::Int16(Some(i16::MIN)),
            ScalarValue::Int16(Some(-1))
        ) | (
            ScalarValue::Int32(Some(i32::MIN)),
            ScalarValue::Int32(Some(-1))
        ) | (
            ScalarValue::Int64(Some(i64::MIN)),
            ScalarValue::Int64(Some(-1))
        )
    )
}
