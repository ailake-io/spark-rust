//! Spark SQL `LIKE` matching with arbitrary single-character escape markers.

use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, BooleanArray, BooleanBuilder, LargeStringArray, StringArray,
    StringViewArray,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{cast, like as arrow_like};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct LikeFunction {
    signature: Signature,
}

impl LikeFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for LikeFunction {
    fn name(&self) -> &str {
        "spark_like"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(3..=4).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "spark_like expects 3 or 4 arguments, got {}",
                argument_types.len()
            )));
        }
        // Spark's LIKE takes STRING operands: no nested value.
        if let Some((index, data_type)) = argument_types[..2].iter().enumerate().find(|(_, t)| t.is_nested()) {
            return Err(DataFusionError::Plan(crate::spark_implicit_casts::unexpected_input_type(
                "like",
                &crate::spark_error_sql::ordinal(index),
                index,
                "\"STRING\"",
                data_type,
            )));
        }
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        self.return_type(
            &args
                .arg_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Boolean,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(3..=4).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "spark_like expects 3 or 4 arguments, got {}",
                args.args.len()
            )));
        }

        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };

        // Fast path: pattern, escape and optional case-insensitive flag are all
        // scalar constants (99%+ of LIKE/ILIKE queries). Validate & compile once
        // per batch and evaluate directly over Utf8/LargeUtf8/Utf8View without
        // per-row String allocations or regex HashMap lookups.
        let scalar_spec = matches!(&args.args[1], ColumnarValue::Scalar(_))
            && matches!(&args.args[2], ColumnarValue::Scalar(_))
            && args
                .args
                .get(3)
                .is_none_or(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        if scalar_spec {
            let result = eval_scalar_like(&args.args, rows)?;
            return if scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &result, 0,
                )?))
            } else {
                Ok(ColumnarValue::Array(result))
            };
        }

        let mut strings = Vec::with_capacity(args.args.len());
        for argument in &args.args {
            let array = cast(&argument.to_array(rows)?, &DataType::Utf8)?;
            strings.push(
                array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("spark_like argument was not STRING".into())
                    })?
                    .clone(),
            );
        }

        let input = &strings[0];
        let pattern = &strings[1];
        let escape = &strings[2];
        let case_insensitive = strings.get(3);
        let mut regex_cache = HashMap::<(String, char, bool), fancy_regex::Regex>::new();
        let mut output = BooleanBuilder::with_capacity(rows);
        for row in 0..rows {
            let case_insensitive = match case_insensitive {
                Some(values) if !values.is_null(row) => values.value(row) == "true",
                Some(_) => {
                    output.append_null();
                    continue;
                }
                None => false,
            };
            if input.is_null(row) || pattern.is_null(row) || escape.is_null(row) {
                output.append_null();
                continue;
            }
            let escape_char = parse_escape_char(escape.value(row))?;
            let key = (pattern.value(row).to_owned(), escape_char, case_insensitive);
            validate_like_pattern(&key.0, escape_char)?;
            if !regex_cache.contains_key(&key) {
                let regex_pattern = like_pattern_to_regex(&key.0, escape_char, case_insensitive);
                let regex = fancy_regex::Regex::new(&regex_pattern).map_err(|error| {
                    DataFusionError::Execution(format!("Invalid LIKE pattern: {error}"))
                })?;
                regex_cache.insert(key.clone(), regex);
            }
            let regex = regex_cache.get(&key).ok_or_else(|| {
                DataFusionError::Internal("compiled LIKE pattern was not cached".into())
            })?;
            output.append_value(regex.is_match(input.value(row)).map_err(|error| {
                DataFusionError::Execution(format!("LIKE pattern evaluation failed: {error}"))
            })?);
        }

        let result = Arc::new(output.finish()) as _;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn parse_escape_char(escape: &str) -> Result<char> {
    let mut escape_chars = escape.chars();
    let Some(escape_char) = escape_chars.next() else {
        return Err(DataFusionError::Execution(
            "LIKE escape character must contain exactly one character".into(),
        ));
    };
    if escape_chars.next().is_some() {
        return Err(DataFusionError::Execution(
            "LIKE escape character must contain exactly one character".into(),
        ));
    }
    Ok(escape_char)
}

fn scalar_to_opt_string(value: &ColumnarValue) -> Result<Option<String>> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Utf8(v))
        | ColumnarValue::Scalar(ScalarValue::LargeUtf8(v))
        | ColumnarValue::Scalar(ScalarValue::Utf8View(v)) => Ok(v.clone()),
        ColumnarValue::Scalar(ScalarValue::Boolean(v)) => {
            Ok(v.map(|b| if b { "true" } else { "false" }.to_owned()))
        }
        ColumnarValue::Scalar(ScalarValue::Null) => Ok(None),
        ColumnarValue::Scalar(other) if other.is_null() => Ok(None),
        ColumnarValue::Scalar(_) => {
            let arr = cast(&value.to_array(1)?, &DataType::Utf8)?;
            let strings = arr
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("spark_like argument was not STRING".into())
                })?;
            Ok((!strings.is_null(0)).then(|| strings.value(0).to_owned()))
        }
        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
            "scalar_to_opt_string called with Array".into(),
        )),
    }
}

#[derive(Debug)]
enum LikeToken {
    Percent,
    AnyChar,
    Literal(String),
}

fn tokenize_like_pattern(pattern: &str, escape: char) -> Vec<LikeToken> {
    let mut tokens: Vec<LikeToken> = Vec::new();
    let mut literal = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if ch == escape {
            if let Some(escaped) = chars.next() {
                literal.push(escaped);
            } else {
                literal.push(ch);
            }
        } else if ch == '%' {
            if !literal.is_empty() {
                tokens.push(LikeToken::Literal(std::mem::take(&mut literal)));
            }
            if !matches!(tokens.last(), Some(LikeToken::Percent)) {
                tokens.push(LikeToken::Percent);
            }
        } else if ch == '_' {
            if !literal.is_empty() {
                tokens.push(LikeToken::Literal(std::mem::take(&mut literal)));
            }
            tokens.push(LikeToken::AnyChar);
        } else {
            literal.push(ch);
        }
    }
    if !literal.is_empty() {
        tokens.push(LikeToken::Literal(literal));
    }
    tokens
}

enum CompiledLike {
    MatchAll,
    Exact(String),
    Prefix(String),
    Suffix(String),
    /// `%needle%` where `needle` contains no `%`, `_` or `\`, so Arrow's SIMD
    /// `memchr::memmem`-backed `like` kernel is 100% equivalent (including `\n`).
    ArrowContains(String),
    Contains(String),
    PrefixSuffix(String, String),
    Regex(fancy_regex::Regex),
}

impl CompiledLike {
    fn compile(pattern: &str, escape: char, case_insensitive: bool) -> Result<Self> {
        let tokens = tokenize_like_pattern(pattern, escape);
        if matches!(tokens.as_slice(), [LikeToken::Percent]) {
            return Ok(Self::MatchAll);
        }
        if !case_insensitive {
            match tokens.as_slice() {
                [] => return Ok(Self::Exact(String::new())),
                [LikeToken::Literal(s)] => return Ok(Self::Exact(s.clone())),
                [LikeToken::Literal(p), LikeToken::Percent] => return Ok(Self::Prefix(p.clone())),
                [LikeToken::Percent, LikeToken::Literal(s)] => return Ok(Self::Suffix(s.clone())),
                [LikeToken::Percent, LikeToken::Literal(s), LikeToken::Percent] => {
                    if !s.contains(['%', '_', '\\']) {
                        return Ok(Self::ArrowContains(format!("%{s}%")));
                    }
                    return Ok(Self::Contains(s.clone()));
                }
                [LikeToken::Literal(p), LikeToken::Percent, LikeToken::Literal(s)] => {
                    return Ok(Self::PrefixSuffix(p.clone(), s.clone()));
                }
                _ => {}
            }
        }
        let regex_pattern = like_pattern_to_regex(pattern, escape, case_insensitive);
        let regex = fancy_regex::Regex::new(&regex_pattern)
            .map_err(|error| DataFusionError::Execution(format!("Invalid LIKE pattern: {error}")))?;
        Ok(Self::Regex(regex))
    }
}

fn eval_scalar_like(args: &[ColumnarValue], rows: usize) -> Result<ArrayRef> {
    let case_insensitive = match args.get(3) {
        Some(arg) => match scalar_to_opt_string(arg)? {
            Some(s) => s == "true",
            None => return Ok(new_null_array(&DataType::Boolean, rows)),
        },
        None => false,
    };
    let Some(pattern) = scalar_to_opt_string(&args[1])? else {
        return Ok(new_null_array(&DataType::Boolean, rows));
    };
    let Some(escape) = scalar_to_opt_string(&args[2])? else {
        return Ok(new_null_array(&DataType::Boolean, rows));
    };

    let input_raw = args[0].to_array(rows)?;
    let input_array: ArrayRef = match input_raw.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => input_raw,
        DataType::Null => return Ok(new_null_array(&DataType::Boolean, rows)),
        _ => cast(&input_raw, &DataType::Utf8)?,
    };

    // Match row-by-row semantics: if every input row is NULL (or batch is empty),
    // skip pattern/escape validation and return all-NULL.
    if rows == 0 || input_array.null_count() == rows {
        return Ok(new_null_array(&DataType::Boolean, rows));
    }

    let escape_char = parse_escape_char(&escape)?;
    validate_like_pattern(&pattern, escape_char)?;
    let matcher = CompiledLike::compile(&pattern, escape_char, case_insensitive)?;

    match &matcher {
        CompiledLike::MatchAll => {
            let values = BooleanBuffer::new_set(rows);
            return Ok(Arc::new(BooleanArray::new(
                values,
                input_array.nulls().cloned(),
            )));
        }
        CompiledLike::ArrowContains(arrow_pat) => {
            let res = match input_array.data_type() {
                DataType::Utf8View => {
                    arrow_like(&input_array, &StringViewArray::new_scalar(arrow_pat))?
                }
                DataType::LargeUtf8 => {
                    arrow_like(&input_array, &LargeStringArray::new_scalar(arrow_pat))?
                }
                _ => arrow_like(&input_array, &StringArray::new_scalar(arrow_pat))?,
            };
            return Ok(Arc::new(res));
        }
        _ => {}
    }

    match input_array.data_type() {
        DataType::Utf8 => {
            let arr = input_array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("expected StringArray".into()))?;
            eval_compiled_str(rows, arr.nulls(), |i| arr.value(i), &matcher)
        }
        DataType::LargeUtf8 => {
            let arr = input_array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| DataFusionError::Internal("expected LargeStringArray".into()))?;
            eval_compiled_str(rows, arr.nulls(), |i| arr.value(i), &matcher)
        }
        DataType::Utf8View => {
            let arr = input_array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("expected StringViewArray".into()))?;
            eval_compiled_str(rows, arr.nulls(), |i| arr.value(i), &matcher)
        }
        other => Err(DataFusionError::Internal(format!(
            "spark_like unexpected input type {other}"
        ))),
    }
}

fn eval_compiled_str<'a, F>(
    rows: usize,
    nulls: Option<&datafusion::arrow::buffer::NullBuffer>,
    value_at: F,
    matcher: &CompiledLike,
) -> Result<ArrayRef>
where
    F: Fn(usize) -> &'a str,
{
    let mut output = BooleanBuilder::with_capacity(rows);
    match matcher {
        CompiledLike::Exact(lit) => {
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(value_at(row) == lit.as_str());
                    }
                }
            } else {
                for row in 0..rows {
                    output.append_value(value_at(row) == lit.as_str());
                }
            }
        }
        CompiledLike::Prefix(prefix) => {
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(value_at(row).starts_with(prefix.as_str()));
                    }
                }
            } else {
                for row in 0..rows {
                    output.append_value(value_at(row).starts_with(prefix.as_str()));
                }
            }
        }
        CompiledLike::Suffix(suffix) => {
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(value_at(row).ends_with(suffix.as_str()));
                    }
                }
            } else {
                for row in 0..rows {
                    output.append_value(value_at(row).ends_with(suffix.as_str()));
                }
            }
        }
        CompiledLike::Contains(needle) => {
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(value_at(row).contains(needle.as_str()));
                    }
                }
            } else {
                for row in 0..rows {
                    output.append_value(value_at(row).contains(needle.as_str()));
                }
            }
        }
        CompiledLike::PrefixSuffix(prefix, suffix) => {
            let min_len = prefix.len() + suffix.len();
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        let s = value_at(row);
                        output.append_value(
                            s.len() >= min_len
                                && s.starts_with(prefix.as_str())
                                && s.ends_with(suffix.as_str()),
                        );
                    }
                }
            } else {
                for row in 0..rows {
                    let s = value_at(row);
                    output.append_value(
                        s.len() >= min_len
                            && s.starts_with(prefix.as_str())
                            && s.ends_with(suffix.as_str()),
                    );
                }
            }
        }
        CompiledLike::Regex(regex) => {
            if let Some(nulls) = nulls {
                for row in 0..rows {
                    if nulls.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(regex.is_match(value_at(row)).map_err(|error| {
                            DataFusionError::Execution(format!(
                                "LIKE pattern evaluation failed: {error}"
                            ))
                        })?);
                    }
                }
            } else {
                for row in 0..rows {
                    output.append_value(regex.is_match(value_at(row)).map_err(|error| {
                        DataFusionError::Execution(format!(
                            "LIKE pattern evaluation failed: {error}"
                        ))
                    })?);
                }
            }
        }
        CompiledLike::MatchAll | CompiledLike::ArrowContains(_) => unreachable!(),
    }
    Ok(Arc::new(output.finish()))
}

/// Spark only allows the escape character before `%`, `_` or itself.
fn validate_like_pattern(pattern: &str, escape: char) -> Result<()> {
    let display = pattern.replace('\\', "\\\\");
    let mut chars = pattern.chars();
    while let Some(character) = chars.next() {
        if character != escape {
            continue;
        }
        match chars.next() {
            None => {
                return Err(DataFusionError::Execution(format!(
                    "[INVALID_FORMAT.ESC_AT_THE_END] The format is invalid: \
                     '{display}'. The escape character is not allowed to end with. \
                     SQLSTATE: 42601"
                )));
            }
            Some(escaped) if escaped != '%' && escaped != '_' && escaped != escape => {
                return Err(DataFusionError::Execution(format!(
                    "[INVALID_FORMAT.ESC_IN_THE_MIDDLE] The format is invalid: \
                     '{display}'. The escape character is not allowed to precede \
                     '{escaped}'. SQLSTATE: 42601"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn like_pattern_to_regex(pattern: &str, escape: char, case_insensitive: bool) -> String {
    let mut regex = String::with_capacity(pattern.len() * 2 + 12);
    regex.push_str("\\A");
    if case_insensitive {
        regex.push_str("(?i)");
    }
    regex.push_str("(?s:");
    let mut characters = pattern.chars();
    while let Some(character) = characters.next() {
        if character == escape {
            match characters.next() {
                Some(escaped) => regex.push_str(&fancy_regex::escape(&escaped.to_string())),
                None => regex.push_str(&fancy_regex::escape(&character.to_string())),
            }
        } else {
            match character {
                '%' => regex.push_str(".*"),
                '_' => regex.push('.'),
                other => regex.push_str(&fancy_regex::escape(&other.to_string())),
            }
        }
    }
    regex.push_str(")\\z");
    regex
}

/// Spark's quantified `x [NOT] LIKE|ILIKE ANY|SOME|ALL (p1, p2, ..)`, which
/// the parser reads as `LIKE ANY (tuple)` or `LIKE all(..)`/`some(..)`.
pub(crate) struct Quantified<'a> {
    pub(crate) all: bool,
    pub(crate) negated: bool,
    pub(crate) ilike: bool,
    pub(crate) expr: &'a sqlparser::ast::Expr,
    pub(crate) patterns: Vec<&'a sqlparser::ast::Expr>,
}

pub(crate) fn quantified(expr: &sqlparser::ast::Expr) -> Option<Quantified<'_>> {
    use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments};
    let (negated, any, target, pattern, ilike) = match expr {
        Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char: None,
        } => (*negated, *any, expr, pattern, false),
        Expr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char: None,
        } => (*negated, *any, expr, pattern, true),
        _ => return None,
    };
    let (all, patterns) = match pattern.as_ref() {
        Expr::Tuple(items) if any => (false, items.iter().collect()),
        Expr::Nested(item) if any => (false, vec![item.as_ref()]),
        Expr::Function(function) if !any => {
            // Spark's grammar reads `LIKE ALL|SOME|ANY (` as the quantifier.
            let all = match function.name.to_string().to_ascii_lowercase().as_str() {
                "all" => true,
                "some" | "any" => false,
                _ => return None,
            };
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            if function.over.is_some()
                || function.filter.is_some()
                || list.duplicate_treatment.is_some()
                || !list.clauses.is_empty()
            {
                return None;
            }
            let patterns = list
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(pattern)) => Some(pattern),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            (all, patterns)
        }
        _ => return None,
    };
    (!patterns.is_empty()).then_some(Quantified {
        all,
        negated,
        ilike,
        expr: target,
        patterns,
    })
}

/// Expands every quantified LIKE into Spark's chain of single LIKEs joined
/// by OR (ANY/SOME) or AND (ALL); SQL's three-valued logic gives the values
/// of Spark's `LikeAny`/`LikeAll` (a NULL pattern included).
pub(crate) fn rewrite_like_quantifiers(sql: &str) -> Option<String> {
    use sqlparser::ast::{BinaryOperator, Expr, VisitMut, VisitorMut};
    use std::ops::ControlFlow;

    let lower = sql.to_ascii_lowercase();
    if !lower.contains("like") || !["any", "some", "all"].iter().any(|q| lower.contains(q)) {
        return None;
    }
    // The operand is copied once per pattern, so nested quantified LIKEs
    // grow geometrically; the expansion stops past this many bytes.
    const MAX_EXPANSION: usize = 1 << 20;
    const MAX_PATTERNS: usize = 4096;
    struct Expand(bool, usize);
    impl VisitorMut for Expand {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Some(found) = quantified(expr) else {
                return ControlFlow::Continue(());
            };
            self.1 += found.expr.to_string().len() * found.patterns.len()
                + found
                    .patterns
                    .iter()
                    .map(|p| p.to_string().len())
                    .sum::<usize>();
            if self.1 > MAX_EXPANSION || found.patterns.len() > MAX_PATTERNS {
                return ControlFlow::Break(());
            }
            let like = |pattern: &Expr| {
                let (negated, expr, pattern) = (
                    found.negated,
                    Box::new(found.expr.clone()),
                    Box::new(pattern.clone()),
                );
                if found.ilike {
                    Expr::ILike {
                        negated,
                        any: false,
                        expr,
                        pattern,
                        escape_char: None,
                    }
                } else {
                    Expr::Like {
                        negated,
                        any: false,
                        expr,
                        pattern,
                        escape_char: None,
                    }
                }
            };
            let op = if found.all {
                BinaryOperator::And
            } else {
                BinaryOperator::Or
            };
            // A balanced tree keeps the depth logarithmic, for printing and
            // for the re-parse's recursion limit.
            fn balanced(
                patterns: &[&Expr],
                like: &dyn Fn(&Expr) -> Expr,
                op: &BinaryOperator,
            ) -> Option<Expr> {
                match patterns {
                    [] => None,
                    [pattern] => Some(like(pattern)),
                    _ => {
                        let (left, right) = patterns.split_at(patterns.len() / 2);
                        Some(Expr::Nested(Box::new(Expr::BinaryOp {
                            left: Box::new(balanced(left, like, op)?),
                            op: op.clone(),
                            right: Box::new(balanced(right, like, op)?),
                        })))
                    }
                }
            }
            let chain = balanced(&found.patterns, &like, &op);
            if let Some(chain) = chain {
                // Spark's LikeAny/LikeAll are always nullable.
                *expr = Expr::Function(sqlparser::ast::Function {
                    name: sqlparser::ast::ObjectName::from(vec![sqlparser::ast::Ident::new(
                        "spark_nullable",
                    )]),
                    uses_odbc_syntax: false,
                    parameters: sqlparser::ast::FunctionArguments::None,
                    args: sqlparser::ast::FunctionArguments::List(
                        sqlparser::ast::FunctionArgumentList {
                            duplicate_treatment: None,
                            args: vec![sqlparser::ast::FunctionArg::Unnamed(
                                sqlparser::ast::FunctionArgExpr::Expr(chain),
                            )],
                            clauses: vec![],
                        },
                    ),
                    filter: None,
                    null_treatment: None,
                    over: None,
                    within_group: vec![],
                });
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    let mut expand = Expand(false, 0);
    if statements.visit(&mut expand).is_break() {
        return None;
    }
    expand.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[cfg(test)]
mod quantifier_tests {
    #[test]
    fn like_any_all_expand_to_spark_chains() {
        let out = super::rewrite_like_quantifiers(
            "SELECT s LIKE ANY ('a%', NULL), s NOT ILIKE ALL ('a%', 'b%') FROM t WHERE s LIKE SOME ('x')",
        )
        .unwrap();
        assert!(
            out.contains("spark_nullable((s LIKE 'a%' OR s LIKE NULL))"),
            "{out}"
        );
        assert!(
            out.contains("spark_nullable((s NOT ILIKE 'a%' AND s NOT ILIKE 'b%'))"),
            "{out}"
        );
        assert!(out.contains("WHERE spark_nullable(s LIKE 'x')"), "{out}");
        assert!(super::rewrite_like_quantifiers("SELECT s LIKE 'a%' FROM t").is_none());
        // Nested quantified LIKEs stop expanding past the size cap.
        let mut nested = "s".to_owned();
        for _ in 0..12 {
            nested = format!("concat({nested} LIKE ANY ('a', 'b', 'c', 'd'), '')");
        }
        assert!(super::rewrite_like_quantifiers(&format!("SELECT {nested}")).is_none());
        // Many patterns give a shallow tree that parses again.
        let many = (0..1000)
            .map(|i| format!("'p{i}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let out =
            super::rewrite_like_quantifiers(&format!("SELECT s LIKE ANY ({many}) FROM t")).unwrap();
        assert!(crate::spark_names::parse_spark_sql(&out).is_some());
    }

    #[test]
    fn scalar_like_fast_paths_preserve_spark_semantics() {
        use datafusion::arrow::array::{Array, BooleanArray, StringArray, StringViewArray};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::sync::Arc;

        let eval = |input: ColumnarValue, pat: &str, esc: &str, ci: bool, rows: usize| {
            let args = vec![
                input,
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(pat.to_owned()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(esc.to_owned()))),
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(ci))),
            ];
            super::eval_scalar_like(&args, rows)
        };

        let view = ColumnarValue::Array(Arc::new(StringViewArray::from(vec![
            Some("user_9990"),
            Some("user_1234"),
            Some("a\n999\nb"),
            None,
        ])));
        let res = eval(view.clone(), "%999%", "\\", false, 4).unwrap();
        let b = res.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            (0..4).map(|i| (!b.is_null(i)).then(|| b.value(i))).collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(true), None]
        );

        let res = eval(view.clone(), "user_%", "\\", false, 4).unwrap();
        let b = res.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            (0..4).map(|i| (!b.is_null(i)).then(|| b.value(i))).collect::<Vec<_>>(),
            vec![Some(true), Some(true), Some(false), None]
        );

        let res = eval(view.clone(), "%1234", "\\", false, 4).unwrap();
        let b = res.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            (0..4).map(|i| (!b.is_null(i)).then(|| b.value(i))).collect::<Vec<_>>(),
            vec![Some(false), Some(true), Some(false), None]
        );

        let res = eval(view.clone(), "user_%90", "\\", false, 4).unwrap();
        let b = res.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            (0..4).map(|i| (!b.is_null(i)).then(|| b.value(i))).collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(false), None]
        );

        // Escaped % inside %...% substring
        let escaped_in = ColumnarValue::Array(Arc::new(StringArray::from(vec![
            Some("100% done"),
            Some("100 done"),
        ])));
        let res = eval(escaped_in, "%!%%", "!", false, 2).unwrap();
        let b = res.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!((b.value(0), b.value(1)), (true, false));

        // Multiline `_` matches `\n`
        let nl = ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("a\nb")])));
        let res = eval(nl, "a_b", "\\", false, 1).unwrap();
        assert!(res.as_any().downcast_ref::<BooleanArray>().unwrap().value(0));

        // Invalid escape fails on non-null input, returns NULL on all-NULL input
        let non_null = ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("abc")])));
        let err = eval(non_null, "\\a", "\\", false, 1).unwrap_err();
        assert!(err.to_string().contains("INVALID_FORMAT.ESC_IN_THE_MIDDLE"));

        let all_null = ColumnarValue::Array(Arc::new(StringArray::from(vec![None::<&str>])));
        let res = eval(all_null, "\\a", "\\", false, 1).unwrap();
        assert!(res.as_any().downcast_ref::<BooleanArray>().unwrap().is_null(0));

        // Case-insensitive Unicode ILIKE
        let uni = ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("USER_999")])));
        let res = eval(uni, "user_%", "\\", true, 1).unwrap();
        assert!(res.as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
    }
}
