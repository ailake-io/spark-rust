//! Spark-style `format_number` for SQL and Connect.
//!
//! String patterns support a deliberately small DecimalFormat subset: one
//! positive section made from `0`, `#`, `,` and `.`; comma groups by three,
//! `0` requires a digit and `#` is optional. A single trailing percent symbol
//! applies DecimalFormat's x100 multiplier. Quoting, localized symbols,
//! currency, scientific notation and negative subpatterns are not
//! implemented. Both scale and pattern lengths are bounded to protect the
//! local engine from pathological allocations.

use datafusion::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_SCALE: usize = 1000;
const MAX_PATTERN: usize = 512;
const MAX_INPUT: usize = 4096;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FormatNumberFunction {
    signature: Signature,
}

impl FormatNumberFunction {
    pub(crate) fn new() -> Self {
        Self {
            // Keep the numeric argument's actual type. An `Exact` signature
            // with scale-zero DECIMAL alternatives caused DataFusion to
            // coerce DECIMAL(p, s) values to DOUBLE before invocation, which
            // changes Spark's BigDecimal rounding at half-way values.
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for FormatNumberFunction {
    fn name(&self) -> &str {
        "format_number"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "format_number expects two arguments, got {}",
                args.len()
            )));
        }
        let number_type = if args[0] == DataType::Null {
            DataType::Float64
        } else {
            args[0].clone()
        };
        if !is_numeric(&number_type) {
            return Err(DataFusionError::Plan(format!(
                "format_number expects a numeric first argument, got {}",
                args[0]
            )));
        }
        let format_type = match &args[1] {
            DataType::Null => DataType::Utf8,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => DataType::Int32,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => args[1].clone(),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "format_number expects an INT or STRING format, got {other}"
                )));
            }
        };
        Ok(vec![number_type, format_type])
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() != 2
            || !(is_numeric(&args[0]) || args[0] == DataType::Null)
            || !(args[1] == DataType::Null
                || args[1] == DataType::Int32
                || matches!(
                    args[1],
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ))
        {
            return Err(DataFusionError::Plan(format!(
                "format_number expects (numeric, INT) or (numeric, STRING), got {}",
                args.first().map(ToString::to_string).unwrap_or_default()
            )));
        }
        Ok(DataType::Utf8)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        self.return_type(
            &args
                .arg_fields
                .iter()
                .map(|f| f.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(Arc::new(Field::new(
            "format_number",
            DataType::Utf8,
            args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(
                "format_number expects two arguments".into(),
            ));
        }
        let tys = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&tys)?;
        let scalar = args
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let number_values = args.args[0].to_array(rows)?;
        let numbers = cast(&number_values, &DataType::Utf8)?;
        let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let numbers = numbers
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("format_number numeric cast failed".into()))?;
        let formats = formats
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("format_number format cast failed".into()))?;
        let float_values = match &tys[0] {
            DataType::Float32 => Some(cast(&number_values, &DataType::Float32)?),
            DataType::Float64 => Some(cast(&number_values, &DataType::Float64)?),
            _ => None,
        };
        let mut out = StringBuilder::with_capacity(rows, rows.saturating_mul(16));
        for i in 0..rows {
            if numbers.is_null(i) || formats.is_null(i) {
                out.append_null();
                continue;
            }
            let pattern = formats.value(i);
            let float = match &float_values {
                Some(values) if tys[0] == DataType::Float32 => {
                    let values =
                        values
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .ok_or_else(|| {
                                DataFusionError::Internal("format_number FLOAT cast failed".into())
                            })?;
                    (!values.is_null(i)).then(|| f64::from(values.value(i)))
                }
                Some(values) => {
                    let values =
                        values
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| {
                                DataFusionError::Internal("format_number DOUBLE cast failed".into())
                            })?;
                    (!values.is_null(i)).then(|| values.value(i))
                }
                None => None,
            };
            let result = if let Some(float) = float {
                format_float(float, tys[1] == DataType::Int32, pattern)
            } else if tys[1] == DataType::Int32 {
                match pattern.parse::<i32>() {
                    Ok(s) if s >= 0 && (s as usize) <= MAX_SCALE => {
                        format_scale(numbers.value(i), s as usize)
                    }
                    _ => None,
                }
            } else if pattern.is_empty() {
                // Spark's DecimalFormat treats an empty pattern as its default
                // integer format with grouping and HALF_EVEN rounding.
                format_scale(numbers.value(i), 0)
            } else if pattern.len() <= MAX_PATTERN {
                format_pattern(numbers.value(i), pattern)
            } else {
                None
            };
            match result {
                Some(v) => out.append_value(v),
                None => out.append_null(),
            }
        }
        let arr: ArrayRef = Arc::new(out.finish());
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&arr, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    }
}

fn is_numeric(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

// Decimal text rounding is exact and implements ties-to-even, including negative values.
fn rounded_parts(
    value: &str,
    scale: usize,
    preserve_negative_zero: bool,
) -> Option<(bool, String, String)> {
    if value.len() > MAX_INPUT {
        return None;
    }
    let (negative, raw) = value
        .strip_prefix('-')
        .map(|s| (true, s))
        .unwrap_or((false, value));
    let raw = raw.strip_prefix('+').unwrap_or(raw);
    let input_nonzero = raw
        .bytes()
        .any(|byte| byte.is_ascii_digit() && byte != b'0');
    let mut p = raw.split('.');
    let whole = p.next()?;
    let frac = p.next().unwrap_or("");
    if p.next().is_some()
        || whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{whole}{frac}");
    let cut = whole.len().saturating_add(scale);
    if digits.len() < cut {
        digits.push_str(&"0".repeat(cut - digits.len()));
    }
    let round_digit = digits.as_bytes().get(cut).copied().unwrap_or(b'0');
    let tail_nonzero = digits
        .as_bytes()
        .get(cut + 1..)
        .unwrap_or_default()
        .iter()
        .any(|b| *b != b'0');
    let kept_last = if cut == 0 {
        b'0'
    } else {
        digits.as_bytes()[cut - 1]
    };
    let up = round_digit > b'5'
        || (round_digit == b'5' && (tail_nonzero || (kept_last - b'0') % 2 == 1));
    digits.truncate(cut);
    if up {
        let mut bytes = digits.into_bytes();
        let mut i = bytes.len();
        while i > 0 && bytes[i - 1] == b'9' {
            bytes[i - 1] = b'0';
            i -= 1;
        }
        if i == 0 {
            bytes.insert(0, b'1');
        } else {
            bytes[i - 1] += 1;
        }
        digits = String::from_utf8(bytes).ok()?;
    }
    if digits.len() <= scale {
        digits.insert_str(0, &"0".repeat(scale + 1 - digits.len()));
    }
    let split = digits.len() - scale;
    Some((
        negative && (input_nonzero || preserve_negative_zero),
        digits[..split].to_owned(),
        digits[split..].to_owned(),
    ))
}

fn format_scale(value: &str, scale: usize) -> Option<String> {
    format_scale_with_sign(value, scale, false)
}

fn format_scale_with_sign(
    value: &str,
    scale: usize,
    preserve_negative_zero: bool,
) -> Option<String> {
    let (neg, whole, frac) = rounded_parts(value, scale, preserve_negative_zero)?;
    let grouped = group(&whole);
    Some(format!(
        "{}{}{}",
        if neg { "-" } else { "" },
        grouped,
        if scale > 0 {
            format!(".{frac}")
        } else {
            String::new()
        }
    ))
}
fn group(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn format_pattern(value: &str, pattern: &str) -> Option<String> {
    format_pattern_with_sign(value, pattern, false)
}

fn format_pattern_with_sign(
    value: &str,
    pattern: &str,
    preserve_negative_zero: bool,
) -> Option<String> {
    if let Some(pattern_without_percent) = pattern.strip_suffix('%') {
        if pattern_without_percent.contains('%') || pattern_without_percent.is_empty() {
            return None;
        }
        let scaled_value = multiply_decimal_by_100(value)?;
        return format_pattern_with_sign(
            &scaled_value,
            pattern_without_percent,
            preserve_negative_zero,
        )
        .map(|formatted| format!("{formatted}%"));
    }
    if pattern.is_empty()
        || !pattern
            .bytes()
            .all(|b| matches!(b, b'0' | b'#' | b',' | b'.'))
        || pattern.matches('.').count() > 1
    {
        return None;
    }
    let (intpat, fracpat) = pattern.split_once('.').unwrap_or((pattern, ""));
    if intpat.is_empty()
        || intpat.starts_with(',')
        || intpat.ends_with(',')
        || intpat.contains(",,")
        || fracpat.contains(',')
    {
        return None;
    }
    let scale = fracpat.len();
    if scale > MAX_SCALE {
        return None;
    }
    let (neg, mut whole, frac) = rounded_parts(value, scale, preserve_negative_zero)?;
    let min_int = intpat.chars().filter(|c| *c == '0').count();
    if whole.len() < min_int {
        whole.insert_str(0, &"0".repeat(min_int - whole.len()));
    }
    let min_frac = fracpat.chars().rev().take_while(|c| *c == '0').count();
    let mut fraction = frac;
    while fraction.len() > min_frac && fraction.ends_with('0') {
        fraction.pop();
    }
    let grouped = if intpat.contains(',') {
        group(&whole)
    } else {
        whole
    };
    Some(format!(
        "{}{}{}{}",
        if neg { "-" } else { "" },
        grouped,
        if fraction.is_empty() {
            String::new()
        } else {
            ".".to_owned()
        },
        fraction
    ))
}

fn multiply_decimal_by_100(value: &str) -> Option<String> {
    if value.len() > MAX_INPUT {
        return None;
    }
    let (sign, value) = value
        .strip_prefix('-')
        .map(|value| ("-", value))
        .unwrap_or(("", value));
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let decimal_position = whole.len() + 2;
    let leading_zeros = digits.bytes().take_while(|byte| *byte == b'0').count();
    let digits = &digits[leading_zeros..];
    let decimal_position = decimal_position as isize - leading_zeros as isize;
    let expanded = if digits.is_empty() {
        "0".to_owned()
    } else if decimal_position <= 0 {
        format!("0.{}{}", "0".repeat((-decimal_position) as usize), digits)
    } else if decimal_position as usize >= digits.len() {
        format!(
            "{digits}{}",
            "0".repeat(decimal_position as usize - digits.len())
        )
    } else {
        format!(
            "{}.{}",
            &digits[..decimal_position as usize],
            &digits[decimal_position as usize..]
        )
    };
    Some(format!("{sign}{expanded}"))
}

fn format_float(value: f64, integer_scale: bool, pattern: &str) -> Option<String> {
    if value.is_nan() {
        return Some("NaN".to_owned());
    }
    if value.is_infinite() {
        return Some(if value.is_sign_negative() {
            "-∞".to_owned()
        } else {
            "∞".to_owned()
        });
    }
    let decimal = exact_f64_decimal(value);
    let preserve_negative_zero = value.is_sign_negative();
    if integer_scale {
        match pattern.parse::<i32>() {
            Ok(scale) if scale >= 0 && (scale as usize) <= MAX_SCALE => {
                format_scale_with_sign(&decimal, scale as usize, preserve_negative_zero)
            }
            _ => None,
        }
    } else if pattern.is_empty() {
        format_scale_with_sign(&decimal, 0, preserve_negative_zero)
    } else if pattern.len() <= MAX_PATTERN {
        format_pattern_with_sign(&decimal, pattern, preserve_negative_zero)
    } else {
        None
    }
}

/// Convert an IEEE-754 value to its exact finite decimal expansion. `DecimalFormat`
/// rounds the binary value it receives; formatting Rust's shortest round-tripping
/// text instead would incorrectly turn values such as 2.675 into decimal ties.
fn exact_f64_decimal(value: f64) -> String {
    let bits = value.to_bits();
    let negative = bits >> 63 != 0;
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1_u64 << 52) - 1);
    let (significand, exponent) = if exponent_bits == 0 {
        (fraction, -1074)
    } else {
        ((1_u64 << 52) | fraction, exponent_bits - 1023 - 52)
    };
    let mut digits = significand.to_string();
    let scale;
    if exponent >= 0 {
        for _ in 0..exponent {
            digits = multiply_decimal_digits(&digits, 2);
        }
        scale = 0;
    } else {
        scale = (-exponent) as usize;
        for _ in 0..scale {
            digits = multiply_decimal_digits(&digits, 5);
        }
    }
    if scale > 0 {
        if digits.len() <= scale {
            digits.insert_str(0, &"0".repeat(scale + 1 - digits.len()));
        }
        digits.insert(digits.len() - scale, '.');
    }
    if negative {
        digits.insert(0, '-');
    }
    digits
}

fn multiply_decimal_digits(digits: &str, factor: u8) -> String {
    let mut result = Vec::with_capacity(digits.len() + 1);
    let mut carry = 0_u16;
    for digit in digits.bytes().rev() {
        let product = u16::from(digit - b'0') * u16::from(factor) + carry;
        result.push((product % 10) as u8 + b'0');
        carry = product / 10;
    }
    while carry > 0 {
        result.push((carry % 10) as u8 + b'0');
        carry /= 10;
    }
    result.reverse();
    String::from_utf8(result).expect("decimal digit multiplication emits ASCII")
}
