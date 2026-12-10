//! Spark-style `format_number` for SQL and Connect.
//!
//! String patterns support a deliberately small DecimalFormat subset: one
//! positive section made from `0`, `#`, `,` and `.`; comma groups by three,
//! `0` requires a digit and `#` is optional. Quoting, localized symbols,
//! percent/currency, scientific notation and negative subpatterns are not
//! implemented. Both scale and pattern lengths are bounded to protect the
//! local engine from pathological allocations.

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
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
        let numeric = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
        ];
        let mut types = Vec::new();
        for n in numeric {
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::Int32]));
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::Utf8]));
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::LargeUtf8]));
            types.push(TypeSignature::Exact(vec![n, DataType::Utf8View]));
        }
        for n in [
            DataType::Decimal32(9, 0),
            DataType::Decimal64(18, 0),
            DataType::Decimal128(38, 0),
            DataType::Decimal256(76, 0),
        ] {
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::Int32]));
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::Utf8]));
            types.push(TypeSignature::Exact(vec![n.clone(), DataType::LargeUtf8]));
            types.push(TypeSignature::Exact(vec![n, DataType::Utf8View]));
        }
        Self {
            signature: Signature::one_of(types, Volatility::Immutable),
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
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() != 2
            || !is_numeric(&args[0])
            || !(args[1] == DataType::Int32
                || matches!(
                    args[1],
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ))
        {
            return Err(DataFusionError::Plan(
                "format_number expects (numeric, INT) or (numeric, STRING)".into(),
            ));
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
        let numbers = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let numbers = numbers
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("format_number numeric cast failed".into()))?;
        let formats = formats
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("format_number format cast failed".into()))?;
        let mut out = StringBuilder::with_capacity(rows, rows.saturating_mul(16));
        for i in 0..rows {
            if numbers.is_null(i) || formats.is_null(i) {
                out.append_null();
                continue;
            }
            let pattern = formats.value(i);
            let result = if tys[1] == DataType::Int32 {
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
fn rounded_parts(value: &str, scale: usize) -> Option<(bool, String, String)> {
    if value.len() > MAX_INPUT {
        return None;
    }
    let (negative, raw) = value
        .strip_prefix('-')
        .map(|s| (true, s))
        .unwrap_or((false, value));
    let raw = raw.strip_prefix('+').unwrap_or(raw);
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
        negative,
        digits[..split].to_owned(),
        digits[split..].to_owned(),
    ))
}

fn format_scale(value: &str, scale: usize) -> Option<String> {
    let (neg, whole, frac) = rounded_parts(value, scale)?;
    let grouped = group(&whole);
    Some(format!(
        "{}{}{}",
        if neg && whole.bytes().any(|b| b != b'0') || neg && frac.bytes().any(|b| b != b'0') {
            "-"
        } else {
            ""
        },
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
    let (neg, mut whole, frac) = rounded_parts(value, scale)?;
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
