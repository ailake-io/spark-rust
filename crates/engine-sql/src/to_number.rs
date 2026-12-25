//! Native Rust implementation of Spark SQL `to_number` and `try_to_number`.
//!
//! Supports the common Oracle number picture tokens (`0`, `9`, `D`, `G`, `,`,
//! `$`, `S`, `MI`, and `PR`). Input and format are bounded to avoid unbounded
//! work on notebook queries. The result precision and scale come from a literal
//! format string, matching Spark's DecimalType derivation.

use datafusion::arrow::array::{Array, ArrayRef, Decimal128Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::ScalarValue;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_TEXT: usize = 4096;
const MAX_FORMAT: usize = 512;
const DEFAULT_PRECISION: u8 = 10;
const DEFAULT_SCALE: i8 = 0;

/// Render a numeric scalar with the number picture accepted by Spark
/// `to_varchar`, following Catalyst's `ToNumberParser.format` digit alignment,
/// sign placement, grouping, and overflow behavior.
pub(crate) fn format_numeric_scalar(value: &ScalarValue, format: &str) -> Result<String> {
    const MAX_FORMAT: usize = 512;
    const MAX_VALUE: usize = 4096;
    if format.is_empty() || format.len() > MAX_FORMAT {
        return Err(DataFusionError::Plan(
            "invalid to_varchar numeric format".into(),
        ));
    }
    let mut number = match value {
        ScalarValue::Decimal128(Some(unscaled), _, scale) => decimal_text(*unscaled, *scale)?,
        ScalarValue::Int8(Some(v)) => v.to_string(),
        ScalarValue::Int16(Some(v)) => v.to_string(),
        ScalarValue::Int32(Some(v)) => v.to_string(),
        ScalarValue::Int64(Some(v)) => v.to_string(),
        ScalarValue::UInt8(Some(v)) => v.to_string(),
        ScalarValue::UInt16(Some(v)) => v.to_string(),
        ScalarValue::UInt32(Some(v)) => v.to_string(),
        ScalarValue::UInt64(Some(v)) => v.to_string(),
        ScalarValue::Float32(Some(v)) if v.is_finite() => expand_exponent(&v.to_string())?,
        ScalarValue::Float64(Some(v)) if v.is_finite() => expand_exponent(&v.to_string())?,
        _ => {
            return Err(DataFusionError::Execution(
                "to_varchar numeric value is null or unsupported".into(),
            ));
        }
    };
    if number.len() > MAX_VALUE {
        return Err(DataFusionError::Execution(
            "to_varchar numeric value exceeds local limit".into(),
        ));
    }
    let has_negative_sign = number.starts_with('-');
    if has_negative_sign {
        number.remove(0);
    }
    let mut parts = number.split('.');
    let whole = parts.next().unwrap_or_default().trim_start_matches('0');
    let fraction = parts.next().unwrap_or_default().trim_end_matches('0');
    if parts.next().is_some()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DataFusionError::Execution(
            "invalid numeric value for to_varchar".into(),
        ));
    }
    // Catalyst compares the converted Decimal with zero, so a negative-zero
    // floating input renders as positive zero.
    let negative = has_negative_sign
        && whole
            .bytes()
            .chain(fraction.bytes())
            .any(|digit| digit != b'0');
    let fmt = format.to_ascii_uppercase();
    let (core, prefix_sign, suffix_sign, pr, currency_prefix, currency_suffix) =
        parse_varchar_picture(&fmt)?;
    let decimal_at = core.find(['.', 'D']).unwrap_or(core.len());
    let integer_pattern = &core[..decimal_at];
    let fraction_pattern = if decimal_at < core.len() {
        &core[decimal_at + 1..]
    } else {
        ""
    };
    let integer_slots = integer_pattern
        .chars()
        .filter(|c| matches!(c, '0' | '9'))
        .count();
    let fraction_slots = fraction_pattern
        .chars()
        .filter(|c| matches!(c, '0' | '9'))
        .count();

    // Catalyst renders # in every numeric slot when the input has more
    // significant digits than the picture can hold.
    let overflow = whole.len() > integer_slots || fraction.len() > fraction_slots;
    let before = if overflow {
        "#".repeat(integer_slots)
    } else {
        format!("{}{}", " ".repeat(integer_slots - whole.len()), whole)
    };
    let after = if overflow {
        "#".repeat(fraction_slots)
    } else {
        format!(
            "{}{}",
            fraction,
            "0".repeat(fraction_slots - fraction.len())
        )
    };
    let mut before_index = 0usize;
    let mut after_index = 0usize;
    let mut output = String::new();
    if pr && negative {
        output.push('<');
    }
    if prefix_sign == Some(SignToken::S) {
        push_sign_rotating_spaces(&mut output, if negative { '-' } else { '+' });
    } else if prefix_sign == Some(SignToken::Mi) {
        output.push(if negative { '-' } else { ' ' });
    }
    if currency_prefix {
        output.push('$');
    }
    let mut reached_decimal = false;
    let mut chars = core.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '0' | '9' => {
                let zero_pad = ch == '0' && !reached_decimal;
                let mut run = 1;
                while chars.peek().is_some_and(|next| matches!(*next, '0' | '9')) {
                    chars.next();
                    run += 1;
                }
                for _ in 0..run {
                    let value = if reached_decimal {
                        let value = after.as_bytes()[after_index] as char;
                        after_index += 1;
                        value
                    } else {
                        let value = before.as_bytes()[before_index] as char;
                        before_index += 1;
                        value
                    };
                    if value == ' ' && !zero_pad {
                        push_space_rotating_signs(&mut output);
                    } else {
                        output.push(if value == ' ' { '0' } else { value });
                    }
                }
            }
            ',' | 'G' => {
                if output.chars().last().is_some_and(|c| c.is_ascii_digit()) {
                    output.push(',');
                } else {
                    push_space_rotating_signs(&mut output);
                }
            }
            '.' | 'D' => {
                if output.ends_with(' ') {
                    output.pop();
                    output.push('0');
                }
                output.push('.');
                reached_decimal = true;
            }
            _ => unreachable!("picture validated before rendering"),
        }
    }
    if currency_suffix {
        output.push('$');
    }
    if suffix_sign == Some(SignToken::S) {
        strip_trailing_lone_decimal(&mut output);
        push_sign_rotating_spaces(&mut output, if negative { '-' } else { '+' });
    } else if suffix_sign == Some(SignToken::Mi) {
        if negative {
            strip_trailing_lone_decimal(&mut output);
            push_sign_rotating_spaces(&mut output, '-');
        } else {
            output.push(' ');
        }
    }
    if pr {
        strip_trailing_lone_decimal(&mut output);
        if negative {
            push_sign_rotating_spaces(&mut output, '>');
        } else {
            output.push_str("  ");
        }
    }
    strip_trailing_lone_decimal(&mut output);
    if output.is_empty() || output == "+" || output == "-" {
        return Ok("0".to_owned());
    }
    Ok(output)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignToken {
    S,
    Mi,
}

fn parse_varchar_picture(
    format: &str,
) -> Result<(&str, Option<SignToken>, Option<SignToken>, bool, bool, bool)> {
    let mut core = format;
    let mut prefix_sign = None;
    let mut suffix_sign = None;
    let mut pr = false;
    if core.starts_with("PR") {
        return Err(DataFusionError::Plan(
            "invalid to_varchar PR placement".into(),
        ));
    }
    if core.starts_with("MI") {
        prefix_sign = Some(SignToken::Mi);
        core = &core[2..];
    } else if core.starts_with('S') {
        prefix_sign = Some(SignToken::S);
        core = &core[1..];
    }
    if core.ends_with("PR") {
        pr = true;
        core = &core[..core.len() - 2];
    }
    if core.ends_with("MI") {
        suffix_sign = Some(SignToken::Mi);
        core = &core[..core.len() - 2];
    } else if core.ends_with('S') {
        suffix_sign = Some(SignToken::S);
        core = &core[..core.len() - 1];
    }
    if prefix_sign.is_some() && suffix_sign.is_some() {
        return Err(DataFusionError::Plan(
            "invalid to_varchar sign format".into(),
        ));
    }

    let currency_prefix = core.starts_with('$');
    if currency_prefix {
        core = &core[1..];
    }
    let currency_suffix = core.ends_with('$');
    if currency_suffix {
        core = &core[..core.len() - 1];
    }
    if currency_prefix && currency_suffix || core.contains('$') {
        return Err(DataFusionError::Plan(
            "invalid to_varchar currency format".into(),
        ));
    }
    let decimal_marks = core.chars().filter(|c| matches!(c, '.' | 'D')).count();
    let decimal_at = core.find(['.', 'D']).unwrap_or(core.len());
    let integer = &core[..decimal_at];
    let fraction = if decimal_at < core.len() {
        &core[decimal_at + 1..]
    } else {
        ""
    };
    let invalid_grouping = integer.starts_with([',', 'G'])
        || integer.ends_with([',', 'G'])
        || integer
            .chars()
            .collect::<Vec<_>>()
            .windows(2)
            .any(|pair| matches!(pair, [',' | 'G', ',' | 'G']))
        || fraction.contains([',', 'G']);
    if decimal_marks > 1
        || invalid_grouping
        || !core
            .chars()
            .all(|c| matches!(c, '0' | '9' | '.' | 'D' | ',' | 'G'))
        || !core.chars().any(|c| matches!(c, '0' | '9'))
    {
        return Err(DataFusionError::Plan(
            "unsupported or invalid to_varchar numeric format".into(),
        ));
    }
    if currency_suffix && decimal_at < core.len() {
        return Err(DataFusionError::Plan(
            "to_varchar currency must precede the decimal point".into(),
        ));
    }
    Ok((
        core,
        prefix_sign,
        suffix_sign,
        pr,
        currency_prefix,
        currency_suffix,
    ))
}

fn push_sign_rotating_spaces(output: &mut String, sign: char) {
    output.push(sign);
    let mut index = output.len().saturating_sub(1);
    while index > 0
        && output.as_bytes()[index - 1] == b' '
        && output.as_bytes()[index] == sign as u8
    {
        output.replace_range(index..index + 1, " ");
        output.replace_range(index - 1..index, &sign.to_string());
        index -= 1;
    }
}

fn push_space_rotating_signs(output: &mut String) {
    output.push(' ');
    let mut index = output.len().saturating_sub(1);
    while index > 0
        && matches!(output.as_bytes()[index - 1], b'+' | b'-' | b'<')
        && output.as_bytes()[index] == b' '
    {
        let previous = output.as_bytes()[index - 1] as char;
        output.replace_range(index..index + 1, &previous.to_string());
        output.replace_range(index - 1..index, " ");
        index -= 1;
    }
}

fn strip_trailing_lone_decimal(output: &mut String) {
    if let Some(index) = output.find('.') {
        if index + 1 == output.len() || output.as_bytes()[index + 1] == b' ' {
            output.replace_range(index..index + 1, " ");
        }
    }
}

fn decimal_text(unscaled: i128, scale: i8) -> Result<String> {
    let negative = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let scale_abs = scale.unsigned_abs() as usize;
    if digits.len().saturating_add(scale_abs) > 4096 {
        return Err(DataFusionError::Execution(
            "to_varchar decimal value exceeds local limit".into(),
        ));
    }
    let value = if scale == 0 {
        digits
    } else if scale > 0 && digits.len() <= scale_abs {
        format!("0.{}{}", "0".repeat(scale_abs - digits.len()), digits)
    } else if scale > 0 {
        let split = digits.len() - scale_abs;
        format!("{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("{}{}", digits, "0".repeat(scale_abs))
    };
    let result = if negative { format!("-{value}") } else { value };
    if result.len() > 4096 {
        return Err(DataFusionError::Execution(
            "to_varchar decimal value exceeds local limit".into(),
        ));
    }
    Ok(result)
}

fn expand_exponent(value: &str) -> Result<String> {
    if !value.contains(['e', 'E']) {
        return Ok(value.to_owned());
    }
    let parsed = value
        .parse::<f64>()
        .map_err(|_| DataFusionError::Execution("invalid floating value".into()))?;
    if !parsed.is_finite() {
        return Err(DataFusionError::Execution(
            "non-finite floating value".into(),
        ));
    }
    // Scientific notation is uncommon for Spark format pictures; keep bounded fixed precision.
    Ok(format!("{parsed:.18}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned())
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToNumberFunction {
    name: &'static str,
    try_mode: bool,
    signature: Signature,
}

impl ToNumberFunction {
    pub(crate) fn new(name: &'static str, try_mode: bool) -> Self {
        Self {
            name,
            try_mode,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToNumberFunction {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        if types.len() != 2 || !string_castable(&types[0]) || !string_castable(&types[1]) {
            return Err(DataFusionError::Plan(format!(
                "{} expects (STRING, STRING)",
                self.name
            )));
        }
        Ok(DataType::Decimal128(DEFAULT_PRECISION, DEFAULT_SCALE))
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let format_type = match args.scalar_arguments.get(1).copied().flatten() {
            Some(datafusion::common::ScalarValue::Utf8(Some(fmt)))
            | Some(datafusion::common::ScalarValue::Utf8View(Some(fmt)))
            | Some(datafusion::common::ScalarValue::LargeUtf8(Some(fmt))) => {
                let (precision, scale) = format_precision_scale(fmt)?;
                DataType::Decimal128(precision, scale)
            }
            Some(datafusion::common::ScalarValue::Null) => DataType::Decimal128(10, 0),
            Some(datafusion::common::ScalarValue::Utf8(None))
            | Some(datafusion::common::ScalarValue::Utf8View(None))
            | Some(datafusion::common::ScalarValue::LargeUtf8(None)) => {
                DataType::Decimal128(DEFAULT_PRECISION, DEFAULT_SCALE)
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "to_number format must be a constant string".into(),
                ));
            }
        };
        Ok(Arc::new(Field::new(self.name, format_type, true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let (precision, scale) = match args.return_type() {
            DataType::Decimal128(precision, scale) => (*precision, *scale),
            other => {
                return Err(DataFusionError::Internal(format!(
                    "to_number planned with unexpected return type {other}"
                )));
            }
        };
        let scalar = args
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let values = cast(&args.args[0].clone().into_array(rows)?, &DataType::Utf8)?;
        let formats = cast(&args.args[1].clone().into_array(rows)?, &DataType::Utf8)?;
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| DataFusionError::Internal("to_number input cast failed".into()))?;
        let formats = formats
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| DataFusionError::Internal("to_number format cast failed".into()))?;
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if values.is_null(row) || formats.is_null(row) {
                output.push(None);
                continue;
            }
            let parsed = parse_number(values.value(row), formats.value(row), scale as usize);
            match parsed {
                Ok(v) => output.push(Some(v)),
                Err(_) if self.try_mode => output.push(None),
                Err(_) => {
                    return Err(DataFusionError::Execution(mismatch_input(
                        values.value(row),
                        formats.value(row),
                    )));
                }
            }
        }
        let array: ArrayRef =
            Arc::new(Decimal128Array::from(output).with_precision_and_scale(precision, scale)?);
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&array, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn string_castable(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
    ) || t.is_numeric()
}

/// Spark's `ToNumberParser.check` errors for a number format.
fn spark_format_error(fmt: &str) -> Option<String> {
    #[derive(PartialEq)]
    enum Token {
        Digits(String),
        Decimal,
        Dollar,
        Sign,
        Minus,
        Bracket,
        Other(char),
    }
    let fmt = fmt.to_ascii_uppercase();
    let invalid = |detail: String| Some(format!("[INVALID_FORMAT.{detail}. SQLSTATE: 42601",));
    if fmt.is_empty() {
        return invalid(
            "EMPTY] The format is invalid: ''. The number format string cannot be empty".into(),
        );
    }
    let chars: Vec<char> = fmt.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let pair = chars.get(i + 1).map(|next| (chars[i], *next));
        let token = match (chars[i], pair) {
            (_, Some(('M', 'I'))) => {
                i += 1;
                Token::Minus
            }
            (_, Some(('P', 'R'))) => {
                i += 1;
                Token::Bracket
            }
            ('0' | '9' | 'G' | ',', _) => {
                let mut group = String::new();
                while i < chars.len() && matches!(chars[i], '0' | '9' | 'G' | ',') {
                    group.push(chars[i]);
                    i += 1;
                }
                tokens.push(Token::Digits(group));
                continue;
            }
            ('.' | 'D', _) => Token::Decimal,
            ('$', _) => Token::Dollar,
            ('S', _) => Token::Sign,
            (other, _) => Token::Other(other),
        };
        tokens.push(token);
        i += 1;
    }
    let quoted = format!("'{fmt}'");
    if !tokens.iter().any(|t| matches!(t, Token::Digits(_))) {
        return invalid(format!(
            "WRONG_NUM_DIGIT] The format is invalid: {quoted}. The format string requires at least one number digit"
        ));
    }
    let count = |token: &Token| tokens.iter().filter(|t| *t == token).count();
    for (token, name) in [
        (Token::Decimal, ". or D"),
        (Token::Dollar, "$"),
        (Token::Sign, "S"),
        (Token::Minus, "MI"),
        (Token::Bracket, "PR"),
    ] {
        if count(&token) > 1 {
            return invalid(format!(
                "WRONG_NUM_TOKEN] The format is invalid: {quoted}. At most one {name} is allowed in the number format"
            ));
        }
    }
    let decimal_at = tokens.iter().position(|t| *t == Token::Decimal);
    for (index, token) in tokens.iter().enumerate() {
        let Token::Digits(group) = token else {
            continue;
        };
        let group: Vec<char> = group.chars().collect();
        let separator = |c: char| matches!(c, 'G' | ',');
        let loose = group.iter().enumerate().any(|(j, c)| {
            separator(*c) && (j == 0 || j + 1 == group.len() || separator(group[j - 1]))
        });
        if loose {
            return invalid(format!(
                "CONT_THOUSANDS_SEPS] The format is invalid: {quoted}. Thousands separators (, or G) must have digits in between them in the number format"
            ));
        }
        if decimal_at.is_some_and(|d| index > d) && group.iter().any(|c| separator(*c)) {
            return invalid(format!(
                "THOUSANDS_SEPS_MUST_BEFORE_DEC] The format is invalid: {quoted}. Thousands separators (, or G) may not appear after the decimal point in the number format"
            ));
        }
    }
    if let Some(dollar) = tokens.iter().position(|t| *t == Token::Dollar) {
        if tokens[..dollar]
            .iter()
            .any(|t| matches!(t, Token::Digits(_)))
        {
            return invalid(format!(
                "CUR_MUST_BEFORE_DIGIT] The format is invalid: {quoted}. Currency characters must appear before digits in the number format"
            ));
        }
        if decimal_at.is_some_and(|d| d < dollar) {
            return invalid(format!(
                "CUR_MUST_BEFORE_DEC] The format is invalid: {quoted}. Currency characters must appear before any decimal point in the number format"
            ));
        }
    }
    // [MI|S] [$] [0|9|G|,]* [.|D] [0|9]* [$] [PR|MI|S]
    let allowed: [&dyn Fn(&Token) -> bool; 7] = [
        &|t| matches!(t, Token::Minus | Token::Sign),
        &|t| *t == Token::Dollar,
        &|t| matches!(t, Token::Digits(_)),
        &|t| *t == Token::Decimal,
        &|t| matches!(t, Token::Digits(_)),
        &|t| *t == Token::Dollar,
        &|t| matches!(t, Token::Minus | Token::Sign | Token::Bracket),
    ];
    let mut next = 0;
    for allows in allowed {
        if tokens.get(next).is_some_and(|t| allows(t)) {
            next += 1;
        }
    }
    if let Some(token) = tokens.get(next) {
        let name = match token {
            Token::Digits(_) => "digit sequence".to_owned(),
            Token::Decimal => "decimal point".to_owned(),
            Token::Dollar => "$".to_owned(),
            Token::Sign => "S".to_owned(),
            Token::Minus => "MI".to_owned(),
            Token::Bracket => "PR".to_owned(),
            Token::Other(c) => format!("character '{c}''"),
        };
        return invalid(format!(
            "UNEXPECTED_TOKEN] The format is invalid: {quoted}. Found the unexpected {name} in the format string; the structure of the format string must match: `[MI|S]` `[$]` `[0|9|G|,]*` `[.|D]` `[0|9]*` `[$]` `[PR|MI|S]`"
        ));
    }
    let digits = fmt.chars().filter(|c| matches!(c, '0' | '9')).count();
    if digits > 38 {
        return Some(format!(
            "[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision {digits} exceeds max precision 38. SQLSTATE: 22003"
        ));
    }
    None
}

/// Spark's error for an input `format` does not read.
fn mismatch_input(input: &str, format: &str) -> String {
    format!(
        "[INVALID_FORMAT.MISMATCH_INPUT] The format is invalid: {}. The input \"STRING\" {input} does not match the format. SQLSTATE: 42601",
        format.to_ascii_uppercase()
    )
}

fn format_precision_scale(fmt: &str) -> Result<(u8, i8)> {
    if let Some(message) = spark_format_error(fmt) {
        return Err(DataFusionError::Plan(message));
    }
    let fmt = fmt.to_ascii_uppercase();
    if fmt.is_empty() || fmt.len() > MAX_FORMAT {
        return Err(DataFusionError::Plan("invalid to_number format".into()));
    }
    if fmt.starts_with("PR") {
        return Err(DataFusionError::Plan(
            "PR must be at the end of the format".into(),
        ));
    }
    let mut core = fmt.as_str();
    let mut sign_tokens = 0usize;
    for token in ["MI", "PR", "S"] {
        if core.starts_with(token) {
            core = &core[token.len()..];
            sign_tokens += 1;
        }
        if core.ends_with(token) {
            core = &core[..core.len() - token.len()];
            sign_tokens += 1;
        }
    }
    if sign_tokens > 1 {
        return Err(DataFusionError::Plan(
            "invalid to_number sign format".into(),
        ));
    }
    let dollar_count = core.matches('$').count();
    if dollar_count > 1 {
        return Err(DataFusionError::Plan(
            "invalid to_number currency format".into(),
        ));
    }
    if core.starts_with('$') {
        core = &core[1..];
    } else if core.ends_with('$') {
        core = &core[..core.len() - 1];
    } else if dollar_count != 0 {
        return Err(DataFusionError::Plan(
            "invalid to_number currency position".into(),
        ));
    }
    if !core
        .chars()
        .all(|c| matches!(c, '0' | '9' | 'D' | '.' | 'G' | ','))
    {
        return Err(DataFusionError::Plan(
            "unsupported to_number format token".into(),
        ));
    }
    let decimal_at = core.find(['D', '.']);
    if core.matches(['D', '.']).count() > 1 {
        return Err(DataFusionError::Plan("invalid to_number format".into()));
    }
    let precision = core.chars().filter(|c| matches!(c, '0' | '9')).count();
    let scale = decimal_at
        .map(|pos| {
            core[pos + 1..]
                .chars()
                .filter(|c| matches!(c, '0' | '9'))
                .count()
        })
        .unwrap_or(0);
    let chars: Vec<(usize, char)> = core.char_indices().collect();
    let invalid_group = chars.iter().enumerate().any(|(i, (byte, c))| {
        matches!(c, 'G' | ',')
            && (i == 0
                || i + 1 == chars.len()
                || !matches!(chars[i - 1].1, '0' | '9')
                || !matches!(chars[i + 1].1, '0' | '9')
                || decimal_at.is_some_and(|d| *byte > d))
    });
    if precision == 0 || precision > 38 || scale > precision || scale > 38 || invalid_group {
        return Err(DataFusionError::Plan(
            "to_number format must contain 1..38 digit positions".into(),
        ));
    }
    Ok((precision as u8, scale as i8))
}

fn parse_number(input: &str, fmt: &str, output_scale: usize) -> std::result::Result<i128, String> {
    if input.len() > MAX_TEXT || fmt.is_empty() || fmt.len() > MAX_FORMAT {
        return Err("to_number input or format exceeds supported bounds".into());
    }
    let mut pattern = fmt.to_ascii_uppercase();
    let mut text = input.to_owned();
    let mut negative = false;
    let mut leading_sign = false;
    let mut trailing_sign = false;
    let mut mi_sign = false;
    let mut angle_sign = false;
    if pattern.starts_with("MI") {
        pattern.drain(..2);
        leading_sign = true;
        mi_sign = true;
    } else if pattern.starts_with('S') {
        pattern.remove(0);
        leading_sign = true;
    }
    if pattern.ends_with("MI") {
        pattern.truncate(pattern.len() - 2);
        trailing_sign = true;
        mi_sign = true;
    } else if pattern.ends_with('S') {
        pattern.pop();
        trailing_sign = true;
    } else if pattern.ends_with("PR") {
        pattern.truncate(pattern.len() - 2);
        angle_sign = true;
    }
    if angle_sign {
        if text.starts_with('<') && text.ends_with('>') && text.len() >= 2 {
            negative = true;
            text = text[1..text.len() - 1].to_owned();
        } else if text.contains(['<', '>']) {
            return Err("invalid PR sign".into());
        }
    }
    if leading_sign {
        if let Some(value) = text.strip_prefix('-') {
            negative = true;
            text = value.to_owned();
        } else if let Some(value) = text.strip_prefix('+') {
            if mi_sign {
                return Err("MI sign does not accept plus".into());
            }
            text = value.to_owned();
        }
    }
    let mut trailing_sign_consumed = false;
    if trailing_sign && pattern.ends_with('$') {
        if let Some(value) = text.strip_suffix('-') {
            negative = true;
            text = value.to_owned();
            trailing_sign_consumed = true;
        } else if let Some(value) = text.strip_suffix('+') {
            if mi_sign {
                return Err("MI sign does not accept plus".into());
            }
            text = value.to_owned();
            trailing_sign_consumed = true;
        }
    }
    if pattern.contains('$') {
        if text.matches('$').count() != 1 {
            return Err("currency symbol mismatch".into());
        }
        if pattern.starts_with('$') {
            text = text
                .strip_prefix('$')
                .ok_or_else(|| "currency symbol position mismatch".to_owned())?
                .to_owned();
        } else if pattern.ends_with('$') {
            text = text
                .strip_suffix('$')
                .ok_or_else(|| "currency symbol position mismatch".to_owned())?
                .to_owned();
        } else {
            return Err("unsupported currency symbol position".into());
        }
        pattern = pattern.replace('$', "");
    } else if text.contains('$') {
        return Err("unexpected currency symbol".into());
    }
    if trailing_sign && !trailing_sign_consumed {
        if let Some(v) = text.strip_suffix('-') {
            negative = true;
            text = v.to_owned();
        } else if let Some(v) = text.strip_suffix('+') {
            if mi_sign {
                return Err("MI sign does not accept plus".into());
            }
            text = v.to_owned();
        }
    } else if !leading_sign && !trailing_sign && text.starts_with(['-', '+']) {
        return Err("sign is not allowed by the number format".into());
    }
    if text.is_empty() {
        return Err("empty number".into());
    }
    let decimal = pattern.find(['D', '.']);
    let (int_fmt, frac_fmt) = match decimal {
        Some(pos) => (&pattern[..pos], &pattern[pos + 1..]),
        None => (pattern.as_str(), ""),
    };
    if pattern.matches(['D', '.']).count() > 1
        || !int_fmt.chars().all(|c| matches!(c, '0' | '9' | 'G' | ','))
        || !frac_fmt.chars().all(|c| matches!(c, '0' | '9'))
    {
        return Err("unsupported number format".into());
    }
    let (whole, frac) = match text.find('.') {
        Some(i) => (&text[..i], &text[i + 1..]),
        None => (text.as_str(), ""),
    };
    if decimal.is_none() && text.contains('.') {
        return Err("input decimal point is not allowed by the format".into());
    }
    // Spark accepts comma input grouping only when the format declares groups;
    // groups are checked from right to left because leading format groups are optional.
    let format_groups: Vec<&str> = int_fmt.split(['G', ',']).collect();
    let input_groups: Vec<&str> = whole.split(',').collect();
    // A supplied grouping separator fixes the width of every group to its
    // right. The leading group may be shorter, but an input such as `12,34`
    // must not pass a `99,999` picture: the final group is the thousands
    // group and therefore needs all three digits. Without this check, the
    // broad upper-bound below accepted malformed group widths.
    let short_nonleading_group = input_groups
        .iter()
        .skip(1)
        .rev()
        .zip(format_groups.iter().rev())
        .any(|(actual, expected)| {
            actual.len() != expected.chars().filter(|c| matches!(c, '0' | '9')).count()
        });
    if (whole.contains(',') && input_groups.iter().any(|group| group.is_empty()))
        || input_groups.len() > format_groups.len()
        || short_nonleading_group
        || input_groups
            .iter()
            .rev()
            .zip(format_groups.iter().rev())
            .any(|(actual, expected)| {
                let width = expected.chars().filter(|c| matches!(c, '0' | '9')).count();
                actual.len() > width || (expected.starts_with('0') && actual.len() != width)
            })
    {
        return Err("input grouping does not match number format".into());
    }
    // Spark uses comma as the input grouping separator for either G or comma format tokens.
    let whole = whole.replace(',', "");
    if !whole.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err("input does not match number format".into());
    }
    let int_slots = int_fmt.chars().filter(|c| matches!(c, '0' | '9')).count();
    let frac_slots = frac_fmt.chars().filter(|c| matches!(c, '0' | '9')).count();
    let exact_integer_width = int_fmt.starts_with('0');
    if whole.is_empty() && frac.is_empty()
        || (exact_integer_width && whole.len() != int_slots)
        || whole.len() > int_slots
        || frac.len() > frac_slots
        || frac_slots != output_scale
    {
        return Err("number does not fit format".into());
    }
    let mut digits = format!("{}{}", whole, frac);
    digits.extend(std::iter::repeat('0').take(output_scale - frac.len()));
    let mut value = digits
        .parse::<i128>()
        .map_err(|_| "number out of Decimal128 range".to_owned())?;
    if negative {
        value = -value;
    }
    Ok(value)
}

#[cfg(test)]
mod spark_format_error_tests {
    use super::spark_format_error;

    #[test]
    fn invalid_formats_name_spark_conditions() {
        let condition = |fmt: &str| {
            spark_format_error(fmt).map(|m| m.split(']').next().unwrap_or("").to_owned())
        };
        for (fmt, expected) in [
            ("", "[INVALID_FORMAT.EMPTY"),
            ("x", "[INVALID_FORMAT.WRONG_NUM_DIGIT"),
            ("S99S", "[INVALID_FORMAT.WRONG_NUM_TOKEN"),
            ("9..9", "[INVALID_FORMAT.WRONG_NUM_TOKEN"),
            ("G99", "[INVALID_FORMAT.CONT_THOUSANDS_SEPS"),
            ("9,G9", "[INVALID_FORMAT.CONT_THOUSANDS_SEPS"),
            ("99.9G9", "[INVALID_FORMAT.THOUSANDS_SEPS_MUST_BEFORE_DEC"),
            ("99$", "[INVALID_FORMAT.CUR_MUST_BEFORE_DIGIT"),
            ("PR99", "[INVALID_FORMAT.UNEXPECTED_TOKEN"),
            ("99MIS", "[INVALID_FORMAT.UNEXPECTED_TOKEN"),
        ] {
            assert_eq!(condition(fmt).as_deref(), Some(expected), "{fmt}");
        }
        for fmt in [
            "999", "9g99", "MI99PR", "S$99", "99.", "$99", "9.9MI", "99S",
        ] {
            assert_eq!(spark_format_error(fmt), None, "{fmt}");
        }
        assert!(
            spark_format_error("9x9")
                .unwrap()
                .contains("Found the unexpected character 'X'' in the format string")
        );
    }
}
