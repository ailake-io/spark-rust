//! Spark's STRING -> DATE / TIMESTAMP / TIMESTAMP_NTZ casts
//! (`stringToDate`, `stringToTimestamp`, `stringToTimestampWithoutTimeZone`):
//! `'2024'`, `'2024-1-1 1:2:3'`, `'2024-01-01T10:00Z'`, zone suffixes
//! (`+02:00`, `UTC`, `GMT+2`, `America/Sao_Paulo`, `PST`), `'T10:00'`.
//!
//! [`SparkStringDateTimeCastRule`] replaces Arrow's casts: before
//! `TypeCoercion` (`implicit: false`) explicit casts of literals get the
//! normalized text (so `DATE '2024'` stays a literal) and other explicit casts
//! the [`SparkStringCast`] function; after it (`implicit: true`) the casts
//! coercion inserted (`date_col = '2024-1-1'`, `datediff('2024', ...)`)
//! become [`SparkStringCast`], nullable as in Spark.

use std::sync::Arc;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, TryCast, Volatility, lit,
};
use datafusion::optimizer::AnalyzerRule;

use crate::spark_datetime_format::{Zone, zone_of};
use crate::spark_datetime_parse::spark_string_to_date;

/// `getZoneId`: `+h:mm` -> `+0h:mm` and `+hh:m` -> `+hh:0m` first.
pub(crate) fn spark_zone(text: &str) -> Option<Zone> {
    let mut id = text.to_owned();
    let bytes = id.as_bytes();
    if let Some(at) = (0..bytes.len().saturating_sub(2)).find(|&i| {
        matches!(bytes[i], b'+' | b'-') && bytes[i + 1].is_ascii_digit() && bytes[i + 2] == b':'
    }) {
        id.insert(at + 1, '0');
    }
    let bytes = id.as_bytes();
    let n = bytes.len();
    if n >= 5
        && matches!(bytes[n - 5], b'+' | b'-')
        && bytes[n - 4].is_ascii_digit()
        && bytes[n - 3].is_ascii_digit()
        && bytes[n - 2] == b':'
        && bytes[n - 1].is_ascii_digit()
    {
        id.insert(n - 1, '0');
    }
    zone_of(&id)
}

/// `parseTimestampString`: the nine segments (year .. microsecond, zone
/// hours/minutes unused), the zone and whether only a time was given.
fn valid(segment: usize, digits: usize) -> bool {
    segment == 6
        || (segment == 0 && (4..=6).contains(&digits))
        || (segment == 7 && digits <= 2)
        || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
}

/// Ends segment `i` with `value`; `false` when it has a wrong digit count.
fn close(segments: &mut [i64; 9], i: &mut usize, value: &mut i64, digits: &mut usize) -> bool {
    if !valid(*i, *digits) || *i >= segments.len() {
        return false;
    }
    segments[*i] = *value;
    (*value, *digits) = (0, 0);
    *i += 1;
    true
}

fn parse_timestamp(text: &str) -> Option<([i64; 9], Option<Zone>, bool)> {
    let bytes = text.as_bytes();
    let trimmed = |b: u8| b <= b' ' || b == 0x7f;
    let mut j = bytes
        .iter()
        .position(|b| !trimmed(*b))
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !trimmed(*b))
        .map_or(j, |at| at + 1);
    let mut segments = [1i64, 1, 1, 0, 0, 0, 0, 0, 0];
    let mut i = 0;
    let (mut value, mut digits) = (0i64, 0usize);
    let mut fraction_digits = 0;
    let mut just_time = false;
    let mut year_sign = None;
    let mut tz = None;
    if j < end && matches!(bytes[j], b'-' | b'+') {
        year_sign = Some(if bytes[j] == b'-' { -1 } else { 1 });
        j += 1;
    }
    while j < end {
        let b = bytes[j];
        if b.is_ascii_digit() {
            if i == 6 {
                fraction_digits += 1;
            }
            if i != 6 || digits < 6 {
                value = value.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
            }
            digits += 1;
            j += 1;
            continue;
        }
        if j == 0 && b == b'T' {
            just_time = true;
            i += 3;
        } else if i < 2 {
            if b == b'-' {
                if !close(&mut segments, &mut i, &mut value, &mut digits) {
                    return None;
                }
            } else if i == 0 && b == b':' && year_sign.is_none() {
                just_time = true;
                if !valid(3, digits) {
                    return None;
                }
                segments[3] = value;
                (value, digits) = (0, 0);
                i = 4;
            } else {
                return None;
            }
        } else if i == 2 {
            if !matches!(b, b' ' | b'T') || !close(&mut segments, &mut i, &mut value, &mut digits) {
                return None;
            }
        } else if i == 3 || i == 4 {
            if b != b':' || !close(&mut segments, &mut i, &mut value, &mut digits) {
                return None;
            }
        } else if i == 5 || i == 6 {
            if b == b'.' && i == 5 {
                if !close(&mut segments, &mut i, &mut value, &mut digits) {
                    return None;
                }
            } else {
                if !close(&mut segments, &mut i, &mut value, &mut digits) {
                    return None;
                }
                tz = Some(std::str::from_utf8(&bytes[j..end]).ok()?);
                j = end - 1;
            }
            if i == 6 && b != b'.' {
                i += 1;
            }
        } else if i < segments.len() && matches!(b, b':' | b' ') {
            if !close(&mut segments, &mut i, &mut value, &mut digits) {
                return None;
            }
        } else {
            return None;
        }
        j += 1;
    }
    if !valid(i, digits) || i >= segments.len() {
        return None;
    }
    segments[i] = value;
    while fraction_digits < 6 {
        segments[6] *= 10;
        fraction_digits += 1;
    }
    let zone = match tz {
        Some(tz) => Some(spark_zone(tz.trim())?),
        None => None,
    };
    segments[0] *= year_sign.unwrap_or(1);
    Some((segments, zone, just_time))
}

fn local_time(segments: &[i64; 9]) -> Option<NaiveTime> {
    let part = |i: usize| u32::try_from(segments[i]).ok();
    NaiveTime::from_hms_micro_opt(part(3)?, part(4)?, part(5)?, part(6)?)
}

fn local_date(segments: &[i64; 9]) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt(
        i32::try_from(segments[0]).ok()?,
        u32::try_from(segments[1]).ok()?,
        u32::try_from(segments[2]).ok()?,
    )
}

/// The instant of a local date-time in `zone` (`ZonedDateTime.of`: a gap
/// moves forward, an overlap takes the earlier offset).
pub(crate) fn zoned_micros(local: &NaiveDateTime, zone: &Zone) -> Option<i64> {
    match zone.region {
        Some(_) => crate::convert_timezone_local_to_utc_micros(local, &zone.id).ok(),
        None => local
            .and_utc()
            .timestamp_micros()
            .checked_sub(i64::from(zone.fixed) * 1_000_000),
    }
}

/// `stringToTimestamp`: microseconds since the epoch.
pub(crate) fn spark_string_to_timestamp(text: &str, session: &Zone) -> Option<i64> {
    let (segments, zone, just_time) = parse_timestamp(text)?;
    let zone = zone.as_ref().unwrap_or(session);
    let time = local_time(&segments)?;
    let date = if just_time {
        let now = chrono::Utc::now().naive_utc();
        (now + chrono::TimeDelta::seconds(i64::from(zone.offset_at_utc(&now)))).date()
    } else {
        local_date(&segments)?
    };
    zoned_micros(&date.and_time(time), zone)
}

/// [`spark_string_to_timestamp`] in the session time zone `session`.
pub(crate) fn string_to_session_timestamp(text: &str, session: &str) -> Option<i64> {
    spark_string_to_timestamp(text, &zone_or_utc(session))
}

/// `stringToTimestampWithoutTimeZone(_, allowTimeZone = true)`.
pub(crate) fn spark_string_to_timestamp_ntz(text: &str) -> Option<i64> {
    let (segments, _, just_time) = parse_timestamp(text)?;
    if just_time {
        return None;
    }
    Some(
        local_date(&segments)?
            .and_time(local_time(&segments)?)
            .and_utc()
            .timestamp_micros(),
    )
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn zone_or_utc(timezone: &str) -> Zone {
    zone_of(timezone).unwrap_or_else(|| crate::spark_datetime_format::fixed_zone("", 0))
}

/// Days (DATE) or microseconds (TIMESTAMP) of `text` cast to `target`.
fn cast_value(text: &str, target: &DataType) -> Option<i64> {
    match target {
        DataType::Date32 => spark_string_to_date(text).map(i64::from),
        DataType::Timestamp(_, Some(timezone)) => {
            spark_string_to_timestamp(text, &zone_or_utc(timezone))
        }
        DataType::Timestamp(_, None) => spark_string_to_timestamp_ntz(text),
        _ => None,
    }
}

/// Microseconds in another unit.
fn from_micros(micros: i64, unit: &TimeUnit) -> Option<i64> {
    Some(match unit {
        TimeUnit::Second => micros.div_euclid(1_000_000),
        TimeUnit::Millisecond => micros.div_euclid(1_000),
        TimeUnit::Microsecond => micros,
        TimeUnit::Nanosecond => micros.checked_mul(1_000)?,
    })
}

/// The DATE / TIMESTAMP literal `CAST(text AS target)` folds to.
fn typed_literal(value: i64, target: &DataType) -> Option<ScalarValue> {
    Some(match target {
        DataType::Date32 => ScalarValue::Date32(Some(i32::try_from(value).ok()?)),
        DataType::Timestamp(unit, timezone) => {
            let value = Some(from_micros(value, unit)?);
            match unit {
                TimeUnit::Second => ScalarValue::TimestampSecond(value, timezone.clone()),
                TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, timezone.clone()),
                TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(value, timezone.clone()),
                TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, timezone.clone()),
            }
        }
        _ => return None,
    })
}

/// The name of a typed literal `DATE '2024'` / `TIMESTAMP '...Z'` as Spark
/// prints it: by its value, TIMESTAMP in the session time zone.
pub(crate) fn typed_literal_name(type_name: &str, text: &str, zone: &str) -> Option<String> {
    let (target, value): (DataType, fn(i64, Option<Arc<str>>) -> ScalarValue) = match type_name {
        "DATE" => (DataType::Date32, |v, _| {
            ScalarValue::Date32(i32::try_from(v).ok())
        }),
        "TIMESTAMP" | "TIMESTAMP_LTZ" => (
            DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into())),
            |v, zone| ScalarValue::TimestampMicrosecond(Some(v), zone),
        ),
        "TIMESTAMP_NTZ" => (DataType::Timestamp(TimeUnit::Microsecond, None), |v, _| {
            ScalarValue::TimestampMicrosecond(Some(v), None)
        }),
        _ => return None,
    };
    let zone = match &target {
        DataType::Timestamp(_, zone) => zone.clone(),
        _ => None,
    };
    literal_sql(&value(cast_value(text, &target)?, zone))
}

/// Spark's SQL text of a DATE / TIMESTAMP literal (`TIMESTAMP '2024-01-01
/// 10:00:00.5'`, in the literal's time zone), as error messages show it.
pub(crate) fn literal_sql(value: &ScalarValue) -> Option<String> {
    let (micros, timezone) = match value {
        ScalarValue::Date32(Some(days)) => {
            let date = NaiveDate::from_ymd_opt(1970, 1, 1)?
                .checked_add_signed(chrono::TimeDelta::try_days(i64::from(*days))?)?;
            return Some(format!("DATE '{}'", date.format("%Y-%m-%d")));
        }
        ScalarValue::TimestampSecond(Some(v), tz) => (v.checked_mul(1_000_000)?, tz),
        ScalarValue::TimestampMillisecond(Some(v), tz) => (v.checked_mul(1_000)?, tz),
        ScalarValue::TimestampMicrosecond(Some(v), tz) => (*v, tz),
        ScalarValue::TimestampNanosecond(Some(v), tz) => (v.div_euclid(1_000), tz),
        _ => return None,
    };
    let utc = chrono::DateTime::from_timestamp_micros(micros)?.naive_utc();
    let offset = timezone
        .as_deref()
        .map_or(0, |timezone| zone_or_utc(timezone).offset_at_utc(&utc));
    let local = utc.checked_add_signed(chrono::TimeDelta::seconds(i64::from(offset)))?;
    let mut text = local.format("%Y-%m-%d %H:%M:%S").to_string();
    let fraction = local.nanosecond() / 1_000;
    if fraction != 0 {
        text.push_str(format!(".{fraction:06}").trim_end_matches('0'));
    }
    let kind = if timezone.is_some() {
        "TIMESTAMP"
    } else {
        "TIMESTAMP_NTZ"
    };
    Some(format!("{kind} '{text}'"))
}

fn type_name(target: &DataType) -> &'static str {
    match target {
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        _ => "TIMESTAMP_NTZ",
    }
}

pub(crate) fn cast_invalid(text: &str, target: &DataType) -> DataFusionError {
    cast_invalid_as(text, type_name(target))
}

fn cast_invalid_as(text: &str, shown: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[CAST_INVALID_INPUT] The value '{text}' of the type \"STRING\" cannot be cast to \"{shown}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018"
    ))
}

/// `spark_string_cast(text, NULL::target, try, nullable)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkStringCast {
    signature: Signature,
    /// The type Spark's error names, when it is not the target's.
    shown: Option<&'static str>,
}

impl SparkStringCast {
    fn call(inner: Expr, target: &DataType, try_cast: bool, nullable: bool) -> Option<Expr> {
        Self::call_shown(inner, target, try_cast, nullable, None)
    }

    fn call_shown(
        inner: Expr,
        target: &DataType,
        try_cast: bool,
        nullable: bool,
        shown: Option<&'static str>,
    ) -> Option<Expr> {
        let target_null = ScalarValue::try_from(target).ok()?;
        Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_impl(SparkStringCast {
                signature: Signature::any(4, Volatility::Immutable),
                shown,
            })),
            vec![
                inner,
                Expr::Literal(target_null, None),
                lit(try_cast),
                lit(nullable),
            ],
        )))
    }
}

impl ScalarUDFImpl for SparkStringCast {
    fn name(&self) -> &str {
        "spark_string_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types.get(1).cloned().unwrap_or(DataType::Date32))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let target = args
            .arg_fields
            .get(1)
            .map_or(DataType::Date32, |field| field.data_type().clone());
        let forced = !matches!(
            args.scalar_arguments.get(3),
            Some(Some(ScalarValue::Boolean(Some(false))))
        );
        let nullable = forced
            || args
                .arg_fields
                .first()
                .is_none_or(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), target, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let target = args.return_field.data_type().clone();
        let try_cast = matches!(
            args.args.get(2),
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        );
        let null_on_error = try_cast || !args.config_options.execution.enable_ansi_mode;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let input = datafusion::arrow::compute::cast(&input, &DataType::Utf8)?;
        let mut values = Vec::with_capacity(input.len());
        for text in input.as_string::<i32>().iter() {
            let Some(text) = text else {
                values.push(None);
                continue;
            };
            match cast_value(text, &target) {
                Some(value) => values.push(Some(value)),
                None if null_on_error => values.push(None),
                None => {
                    return Err(match self.shown {
                        Some(shown) => cast_invalid_as(text, shown),
                        None => cast_invalid(text, &target),
                    });
                }
            }
        }

        let output: ArrayRef = match &target {
            DataType::Date32 => Arc::new(Date32Array::from(
                values
                    .into_iter()
                    .map(|v| v.and_then(|days| i32::try_from(days).ok()))
                    .collect::<Vec<_>>(),
            )),
            DataType::Timestamp(unit, timezone) => match unit {
                TimeUnit::Microsecond => Arc::new(
                    TimestampMicrosecondArray::from(values).with_timezone_opt(timezone.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    TimestampNanosecondArray::from(
                        values
                            .into_iter()
                            .map(|v| v.and_then(|micros| micros.checked_mul(1_000)))
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_opt(timezone.clone()),
                ),
                TimeUnit::Millisecond => Arc::new(
                    TimestampMillisecondArray::from(
                        values
                            .into_iter()
                            .map(|v| v.map(|micros| micros.div_euclid(1_000)))
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_opt(timezone.clone()),
                ),
                TimeUnit::Second => Arc::new(
                    TimestampSecondArray::from(
                        values
                            .into_iter()
                            .map(|v| v.map(|micros| micros.div_euclid(1_000_000)))
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_opt(timezone.clone()),
                ),
            },
            other => {
                return Err(DataFusionError::Internal(format!(
                    "spark_string_cast cannot produce {other}"
                )));
            }
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

#[derive(Debug)]
pub(crate) struct SparkStringDateTimeCastRule {
    /// After `TypeCoercion`: the casts it inserted.
    pub(crate) implicit: bool,
}

impl AnalyzerRule for SparkStringDateTimeCastRule {
    fn name(&self) -> &str {
        if self.implicit {
            "spark_implicit_string_datetime_casts"
        } else {
            "spark_string_datetime_casts"
        }
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            let rewritten = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| rewrite(expr, &schema, self.implicit))?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })?;
            // The new casts are nullable: the plan's schema follows.
            if rewritten.transformed {
                rewritten.map_data(|plan| plan.recompute_schema())
            } else {
                Ok(rewritten)
            }
        })
        .map(|transformed| transformed.data)
    }
}

fn rewrite(expr: Expr, schema: &DFSchema, implicit: bool) -> Result<Transformed<Expr>> {
    // `DATE - '2024-01-01'` (and the reverse): the string is cast to DATE,
    // which DataFusion's coercion does not do for `-`.
    let expr = match expr {
        Expr::BinaryExpr(mut binary)
            if !implicit && binary.op == datafusion::logical_expr::Operator::Minus =>
        {
            let date = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Date32));
            let text = |e: &Expr| e.get_type(schema).is_ok_and(|t| is_string(&t));
            let side = if date(&binary.left) && text(&binary.right) {
                Some(&mut binary.right)
            } else if text(&binary.left) && date(&binary.right) {
                Some(&mut binary.left)
            } else {
                None
            };
            if let Some(side) = side {
                if let Some(call) =
                    SparkStringCast::call(side.as_ref().clone(), &DataType::Date32, false, true)
                {
                    **side = call;
                    return Ok(Transformed::yes(Expr::BinaryExpr(binary)));
                }
            }
            Expr::BinaryExpr(binary)
        }
        // `add_months('2024-1-31 10:00', 1)`, `datediff('2024-03-01', ..)`,
        // `from_utc_timestamp('2024-01-01 10:00', 'Z')`: Spark casts their
        // STRING arguments; here before `TypeCoercion`, which folds STRING
        // literals with Arrow (non-null) or leaves them to the function.
        Expr::ScalarFunction(mut function) if !implicit => {
            let ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
            // (first argument, count, target, the type Spark's error names)
            let (skip, count, target, shown) = match function.name() {
                "add_months" => (0, 1, DataType::Date32, None),
                "date_diff" | "datediff" => (0, 2, DataType::Date32, None),
                // Spark's TIMESTAMP; the engine shifts the wall clock.
                "from_utc_timestamp" | "to_utc_timestamp" => (0, 1, ntz, Some("TIMESTAMP")),
                // Spark's date fields read a DATE, the time fields a TIMESTAMP.
                "date_part" | "datepart" => match date_part_field(&function.args) {
                    Some(true) => (1, 1, DataType::Date32, None),
                    Some(false) => (1, 1, ntz, Some("TIMESTAMP")),
                    None => return Ok(Transformed::no(Expr::ScalarFunction(function))),
                },
                _ => return Ok(Transformed::no(Expr::ScalarFunction(function))),
            };
            let mut changed = false;
            for arg in function.args.iter_mut().skip(skip).take(count) {
                if arg.get_type(schema).is_ok_and(|t| is_string(&t)) {
                    if let Some(call) = SparkStringCast::call_shown(arg.clone(), &target, false, true, shown) {
                        *arg = call;
                        changed = true;
                    }
                }
            }
            return Ok(Transformed::new_transformed(
                Expr::ScalarFunction(function),
                changed,
            ));
        }
        other => other,
    };
    let (inner, target, try_cast) = match &expr {
        Expr::Cast(Cast { expr: inner, field }) => (inner, field.data_type(), false),
        Expr::TryCast(TryCast { expr: inner, field }) => (inner, field.data_type(), true),
        _ => return Ok(Transformed::no(expr)),
    };
    if !matches!(target, DataType::Date32 | DataType::Timestamp(..))
        || !inner.get_type(schema).is_ok_and(|t| is_string(&t))
    {
        return Ok(Transformed::no(expr));
    }
    // An explicit nanosecond literal (`TIMESTAMP_NTZ '..123456789'` with
    // nanosecond types on) keeps Arrow's parse, folded here so the implicit
    // pass leaves it: Spark's string casts stop at micros.
    if !implicit && matches!(target, DataType::Timestamp(TimeUnit::Nanosecond, _)) {
        return Ok(match inner.as_ref() {
            Expr::Literal(value, _) => match value.cast_to(target) {
                Ok(folded) => Transformed::yes(Expr::Literal(folded, None)),
                Err(_) => Transformed::no(expr),
            },
            _ => Transformed::no(expr),
        });
    }
    // `DATE '2024'`, `TIMESTAMP '2024-01-01 10:00+02:00'`: folded to the
    // value (so the implicit pass does not take them for coercions).
    if let (false, Expr::Literal(value, _)) = (implicit, inner.as_ref()) {
        let folded = value
            .try_as_str()
            .flatten()
            .and_then(|text| cast_value(text, target))
            .and_then(|parsed| typed_literal(parsed, target));
        if let Some(folded) = folded {
            return Ok(Transformed::yes(Expr::Literal(folded, None)));
        }
    }
    match SparkStringCast::call(inner.as_ref().clone(), target, try_cast, true) {
        Some(call) => Ok(Transformed::yes(call)),
        None => Ok(Transformed::no(expr)),
    }
}

/// Spark's implicit (nullable) STRING -> DATE cast of `expr`.
pub(crate) fn string_to_date(expr: Expr) -> Option<Expr> {
    SparkStringCast::call(expr, &DataType::Date32, false, true)
}

/// Spark's `INVALID_TIMEZONE` error.
pub(crate) fn invalid_timezone(id: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[INVALID_TIMEZONE] The timezone: {id} is invalid. The timezone must be either a region-based zone ID or a zone offset. Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. Zone offsets must be in the format '(+|-)HH', '(+|-)HH:mm’ or '(+|-)HH:mm:ss', e.g '-08' , '+01:00' or '-13:33:33', and must be in the range from -18:00 to +18:00. 'Z' and 'UTC' are accepted as synonyms for '+00:00'. SQLSTATE: 22009"
    ))
}

/// `from_utc_timestamp` / `to_utc_timestamp` with Spark's zone ids
/// (`GMT-3:30`, `PST`) and java.time's local-time rules (a DST gap moves
/// forward, an overlap takes the earlier offset). Planning is datafusion-spark's.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UtcTimestamp {
    inner: ScalarUDF,
    to_utc: bool,
}

impl UtcTimestamp {
    pub(crate) fn new(inner: ScalarUDF, to_utc: bool) -> Self {
        Self { inner, to_utc }
    }
}

impl ScalarUDFImpl for UtcTimestamp {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types.first().cloned().unwrap_or(DataType::Null))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 || !matches!(args.args[0].data_type(), DataType::Timestamp(..)) {
            return self.inner.invoke_with_args(args);
        }
        let (timestamp, zone) = (&args.args[0], &args.args[1]);
        let DataType::Timestamp(unit, tz) = timestamp.data_type() else {
            unreachable!("checked above");
        };
        let scalar = matches!(
            (timestamp, zone),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let micro_type = DataType::Timestamp(TimeUnit::Microsecond, tz.clone());
        let values =
            datafusion::arrow::compute::cast(&timestamp.to_array(args.number_rows)?, &micro_type)?;
        let zones =
            datafusion::arrow::compute::cast(&zone.to_array(args.number_rows)?, &DataType::Utf8)?;
        let mut cached: Option<(String, Zone)> = None;
        let mut out = Vec::with_capacity(values.len());
        for (value, id) in values
            .as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>()
            .iter()
            .zip(zones.as_string::<i32>().iter())
        {
            let (Some(value), Some(id)) = (value, id) else {
                out.push(None);
                continue;
            };
            if cached.as_ref().is_none_or(|(cached, _)| cached != id) {
                cached = Some((
                    id.to_owned(),
                    spark_zone(id).ok_or_else(|| invalid_timezone(id))?,
                ));
            }
            let zone = &cached.as_ref().expect("zone cached").1;
            let wall =
                chrono::DateTime::from_timestamp_micros(value).map(|instant| instant.naive_utc());
            let shifted = wall.and_then(|wall| {
                if self.to_utc {
                    zoned_micros(&wall, zone)
                } else {
                    value.checked_add(i64::from(zone.offset_at_utc(&wall)) * 1_000_000)
                }
            });
            out.push(Some(shifted.ok_or_else(|| {
                DataFusionError::Execution(format!("{}: timestamp out of range", self.name()))
            })?));
        }
        let result: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(out).with_timezone_opt(tz.clone()));
        let result = datafusion::arrow::compute::cast(&result, &DataType::Timestamp(unit, tz))?;
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(text: &str, zone: &str) -> Option<String> {
        spark_string_to_timestamp(text, &zone_of(zone).unwrap()).map(|micros| {
            chrono::DateTime::from_timestamp_micros(micros)
                .unwrap()
                .naive_utc()
                .to_string()
        })
    }

    #[test]
    fn spark_string_timestamps() {
        assert_eq!(ts("2024", "UTC").as_deref(), Some("2024-01-01 00:00:00"));
        assert_eq!(
            ts("2024-1-1 1:2:3", "UTC").as_deref(),
            Some("2024-01-01 01:02:03")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00+02:00", "UTC").as_deref(),
            Some("2024-01-01 08:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00 +2:30", "UTC").as_deref(),
            Some("2024-01-01 07:30:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00+02:3", "UTC").as_deref(),
            Some("2024-01-01 07:57:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00 GMT+2", "UTC").as_deref(),
            Some("2024-01-01 08:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00UTC", "UTC").as_deref(),
            Some("2024-01-01 10:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00 PST", "UTC").as_deref(),
            Some("2024-01-01 18:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00 EST", "UTC").as_deref(),
            Some("2024-01-01 15:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00 Europe/Paris", "UTC").as_deref(),
            Some("2024-01-01 09:00:00")
        );
        assert_eq!(
            ts("2024-01-01T10:00:00.1234567Z", "UTC").as_deref(),
            Some("2024-01-01 10:00:00.123456")
        );
        assert_eq!(
            ts("2024-01-01 10", "UTC").as_deref(),
            Some("2024-01-01 10:00:00")
        );
        assert_eq!(
            ts("2024-01-01 10:00:00.", "UTC").as_deref(),
            Some("2024-01-01 10:00:00")
        );
        assert_eq!(
            ts("2024-01-01 ", "America/Sao_Paulo").as_deref(),
            Some("2024-01-01 03:00:00")
        );
        assert_eq!(ts("2024-01-01 10:00 PST", "UTC"), None);
        assert_eq!(ts("2024-01-01 10:", "UTC"), None);
        assert_eq!(ts("2024-01-01T", "UTC"), None);
        assert_eq!(ts("2024-01-01 25:00", "UTC"), None);
        assert_eq!(ts("2024-02-30", "UTC"), None);
        assert_eq!(ts(" T10:00", "UTC"), None);
        assert_eq!(ts("2024-01-01 10:00:00 bad", "UTC"), None);
        assert!(ts("T10:00", "UTC").is_some_and(|t| t.ends_with("10:00:00")));
        assert!(ts("10:00", "UTC").is_some_and(|t| t.ends_with("10:00:00")));
        assert_eq!(spark_string_to_timestamp_ntz("10:00"), None);
        assert_eq!(
            spark_string_to_timestamp_ntz("2024-01-01 10:00:00 Europe/Paris"),
            Some(1_704_103_200_000_000)
        );
        assert_eq!(
            spark_string_to_timestamp_ntz("2024-01-01 10:00:00 bad"),
            None
        );
    }
}

/// Whether `date_part(field, ..)`'s literal field reads a date (`YEAR`) or
/// a time (`HOUR`); `None` for another field or a computed one.
fn date_part_field(args: &[Expr]) -> Option<bool> {
    let Some(Expr::Literal(field, _)) = args.first() else {
        return None;
    };
    let field = field.try_as_str()??.to_ascii_uppercase();
    match field.as_str() {
        "YEAR" | "Y" | "YEARS" | "YR" | "YRS" | "YEAROFWEEK" | "QUARTER" | "QTR" | "MONTH" | "MON"
        | "MONS" | "MONTHS" | "WEEK" | "W" | "WEEKS" | "DAY" | "D" | "DAYS" | "DAYOFWEEK" | "DOW"
        | "DAYOFWEEK_ISO" | "DOW_ISO" | "DOY" => Some(true),
        "HOUR" | "H" | "HOURS" | "HR" | "HRS" | "MINUTE" | "M" | "MIN" | "MINS" | "MINUTES" | "SECOND"
        | "S" | "SEC" | "SECONDS" | "SECS" => Some(false),
        _ => None,
    }
}
