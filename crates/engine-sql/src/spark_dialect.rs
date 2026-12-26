//! Spark SQL syntax the stock `SparkSqlDialect` cannot plan: exponent
//! literals typed as DOUBLE (not decimals),
//! `<<`, `>>`, `>>>` (rewritten to `shiftleft`/`shiftright`/
//! `shiftrightunsigned`) and unary `~` (the native `~` function below).
//! Precedence follows Spark's grammar: unary `~` binds tighter than `*`,
//! shifts sit between `+`/`-` and `&`.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int8Array, Int16Array, Int32Array, Int64Array,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sqlparser::ast::{
    DataType as SqlDataType, ExactNumberInfo, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentList, FunctionArguments, Ident, ObjectName, TypedString,
    UnaryOperator, Value,
};
use sqlparser::dialect::{Dialect, Precedence, SparkSqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;
use std::any::TypeId;
use std::sync::Arc;

/// `SparkSqlDialect` plus Spark's shift operators and unary `~`.
/// `dialect()` reports `SparkSqlDialect` so sqlparser's dialect checks match.
#[derive(Debug, Default)]
pub(crate) struct SparkDialect;

/// Spark ranks shifts above `&` (23) and below `+`/`-` (30).
const SHIFT_PRECEDENCE: u8 = 25;

/// Spark numeric literal suffixes (`1Y`, `1S`, `2.0D`, `1.5F`, `1.5BD`). The
/// tokenizer splits them into a number and an adjacent word, which would
/// otherwise parse as an alias. `L` is handled by the tokenizer itself.
fn suffixed_literal(parser: &mut Parser) -> Option<Expr> {
    // Spark's grammar folds a leading minus into the literal, so `-128Y` fits.
    let tokens = parser.peek_tokens_ref::<3>();
    let negative = tokens[0].token == Token::Minus;
    let (number, word) = if negative {
        (tokens[1], tokens[2])
    } else {
        (tokens[0], tokens[1])
    };
    let (Token::Number(digits, false), Token::Word(suffix)) = (&number.token, &word.token) else {
        return None;
    };
    if suffix.quote_style.is_some() || number.span.end != word.span.start {
        return None;
    }
    let integral = !digits.contains(['.', 'e', 'E']);
    let data_type = match suffix.value.to_ascii_uppercase().as_str() {
        "Y" if integral => SqlDataType::TinyInt(None),
        "S" if integral => SqlDataType::SmallInt(None),
        "D" => SqlDataType::Double(ExactNumberInfo::None),
        "F" => SqlDataType::Real,
        "BD" if !digits.contains(['e', 'E']) => {
            // Spark keeps the literal's BigDecimal precision and scale.
            let scale = digits
                .split_once('.')
                .map_or(0, |(_, fraction)| fraction.len());
            let significant = digits.replace('.', "").trim_start_matches('0').len().max(1);
            let precision = significant.max(scale) as u64;
            SqlDataType::Decimal(ExactNumberInfo::PrecisionAndScale(precision, scale as i64))
        }
        _ => return None,
    };
    let sign = if negative { "-" } else { "" };
    let value = Value::SingleQuotedString(format!("{sign}{digits}")).with_empty_span();
    for _ in 0..2 + usize::from(negative) {
        parser.next_token();
    }
    Some(Expr::TypedString(TypedString {
        data_type,
        value,
        uses_odbc_syntax: false,
    }))
}

/// Spark's `TIMESTAMP_LTZ '...'`/`TIMESTAMP_NTZ '...'` type constructors.
fn timestamp_type_constructor(parser: &mut Parser) -> Option<Expr> {
    let [word, string] = parser.peek_tokens_ref::<2>();
    let (Token::Word(word), Token::SingleQuotedString(value)) = (&word.token, &string.token) else {
        return None;
    };
    if word.quote_style.is_some() {
        return None;
    }
    let data_type = crate::spark_timestamp_types::standard_timestamp_type(&word.value, None)?;
    let value = Value::SingleQuotedString(value.clone()).with_empty_span();
    parser.next_token();
    parser.next_token();
    Some(Expr::TypedString(TypedString {
        data_type,
        value,
        uses_odbc_syntax: false,
    }))
}

fn is_interval_unit(word: &str) -> bool {
    let word = word.to_ascii_lowercase();
    let word = word.strip_suffix('s').unwrap_or(&word);
    matches!(
        word,
        "year"
            | "month"
            | "week"
            | "day"
            | "hour"
            | "minute"
            | "second"
            | "millisecond"
            | "microsecond"
    )
}

/// Spark's multi-unit intervals: `INTERVAL 5 days 3 hours` and
/// `INTERVAL '5 days 3 hours'`. sqlparser (with the required qualifier) reads
/// one value and unit; build an unqualified interval from the whole text,
/// which DataFusion parses unit by unit.
fn multi_unit_interval(parser: &mut Parser) -> Option<Expr> {
    let [keyword, first, second] = parser.peek_tokens_ref::<3>();
    if !matches!(&keyword.token, Token::Word(word) if word.keyword == Keyword::INTERVAL) {
        return None;
    }
    let unit_word =
        |token: &Token| matches!(token, Token::Word(word) if is_interval_unit(&word.value));
    if let Token::SingleQuotedString(text) = &first.token {
        if unit_word(&second.token)
            || !text.split_whitespace().any(is_interval_unit)
            || matches!(&second.token, Token::Word(word) if word.keyword == Keyword::TO)
        {
            return None;
        }
        let text = text.clone();
        parser.next_token();
        parser.next_token();
        return Some(unqualified_interval(text));
    }
    let mut parts = Vec::new();
    let mut index = 1;
    loop {
        let mut sign = "";
        let mut token = parser.peek_nth_token_ref(index);
        if token.token == Token::Minus {
            sign = "-";
            index += 1;
            token = parser.peek_nth_token_ref(index);
        }
        let Token::Number(number, _) = &token.token else {
            break;
        };
        let Token::Word(unit) = &parser.peek_nth_token_ref(index + 1).token else {
            break;
        };
        if !is_interval_unit(&unit.value) {
            break;
        }
        parts.push(format!("{sign}{number} {}", unit.value));
        index += 2;
    }
    if parts.len() < 2 {
        return None;
    }
    for _ in 0..index {
        parser.next_token();
    }
    Some(unqualified_interval(parts.join(" ")))
}

fn unqualified_interval(text: String) -> Expr {
    Expr::Interval(sqlparser::ast::Interval {
        value: Box::new(Expr::Value(
            Value::SingleQuotedString(text).with_empty_span(),
        )),
        leading_field: None,
        leading_precision: None,
        last_field: None,
        fractional_seconds_precision: None,
    })
}

/// Spark's `TRIM(...)` forms as calls in Spark's argument order, where the
/// trim characters come first: `TRIM([side] [chars] FROM str)` and
/// `TRIM(chars, str)` become `trim`/`ltrim`/`rtrim`(chars, str) (or (str)
/// without characters). `TRIM(str)` stays sqlparser's `Expr::Trim`.
fn spark_trim(parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let [name, open, side, after_side] = parser.peek_tokens_ref::<4>();
    if !matches!(&name.token, Token::Word(word) if word.keyword == Keyword::TRIM && word.quote_style.is_none())
        || open.token != Token::LParen
    {
        return None;
    }
    // A side keyword followed by `)` or `,` is a column of that name.
    let side = match &side.token {
        Token::Word(word)
            if word.quote_style.is_none()
                && !matches!(after_side.token, Token::RParen | Token::Comma) =>
        {
            match word.keyword {
                Keyword::BOTH => Some("trim"),
                Keyword::LEADING => Some("ltrim"),
                Keyword::TRAILING => Some("rtrim"),
                _ => None,
            }
        }
        _ => None,
    };
    parser.next_token();
    parser.next_token();
    if side.is_some() {
        parser.next_token();
    }
    let mut parse = || -> Result<Expr, ParserError> {
        if let Some(function) = side.filter(|_| parser.parse_keyword(Keyword::FROM)) {
            let source = parser.parse_expr()?;
            parser.expect_token(&Token::RParen)?;
            return Ok(call(function, vec![source]));
        }
        let first = parser.parse_expr()?;
        if parser.parse_keyword(Keyword::FROM)
            || (side.is_none() && parser.consume_token(&Token::Comma))
        {
            let source = parser.parse_expr()?;
            parser.expect_token(&Token::RParen)?;
            return Ok(call(side.unwrap_or("trim"), vec![first, source]));
        }
        if side.is_some() {
            return parser.expected("FROM", parser.peek_token());
        }
        parser.expect_token(&Token::RParen)?;
        Ok(Expr::Trim {
            expr: Box::new(first),
            trim_where: None,
            trim_what: None,
            trim_characters: None,
        })
    };
    Some(parse())
}

/// Spark's `X '...'` type constructor: like `X'...'` but with whitespace
/// between, which the tokenizer splits into a word and a string. An odd
/// number of digits gets a leading zero, as in Spark.
fn spaced_hex_literal(parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
    let [word, string] = parser.peek_tokens_ref::<2>();
    let (Token::Word(word), Token::SingleQuotedString(digits)) = (&word.token, &string.token)
    else {
        return None;
    };
    if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case("x") {
        return None;
    }
    let digits = digits.clone();
    parser.next_token();
    parser.next_token();
    if !digits.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(Err(ParserError::ParserError(format!(
            "[INVALID_TYPED_LITERAL] The value of the typed literal \"X\" is invalid: '{digits}'."
        ))));
    }
    let padded = if digits.len() % 2 == 1 {
        format!("0{digits}")
    } else {
        digits
    };
    Some(Ok(Expr::Value(
        Value::HexStringLiteral(padded).with_empty_span(),
    )))
}

pub(crate) fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::with_quote('`', name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

impl Dialect for SparkDialect {
    fn dialect(&self) -> TypeId {
        TypeId::of::<SparkSqlDialect>()
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        SparkSqlDialect.is_delimited_identifier_start(ch)
    }
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        SparkSqlDialect.identifier_quote_style(identifier)
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        SparkSqlDialect.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        SparkSqlDialect.is_identifier_part(ch)
    }
    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }
    fn supports_group_by_expr(&self) -> bool {
        true
    }
    fn supports_group_by_with_modifier(&self) -> bool {
        true
    }
    fn supports_lambda_functions(&self) -> bool {
        true
    }
    fn supports_select_wildcard_except(&self) -> bool {
        true
    }
    fn supports_struct_literal(&self) -> bool {
        true
    }
    fn supports_nested_comments(&self) -> bool {
        true
    }
    fn supports_create_table_using(&self) -> bool {
        true
    }
    fn supports_long_type_as_bigint(&self) -> bool {
        true
    }
    fn supports_values_as_table_factor(&self) -> bool {
        true
    }
    fn require_interval_qualifier(&self) -> bool {
        true
    }
    fn supports_bang_not_operator(&self) -> bool {
        true
    }
    fn supports_select_item_multi_column_alias(&self) -> bool {
        true
    }
    fn supports_cte_without_as(&self) -> bool {
        true
    }
    fn supports_map_literal_with_angle_brackets(&self) -> bool {
        true
    }
    fn supports_pipe_operator(&self) -> bool {
        true
    }
    // `EXTRACT(YEAROFWEEK FROM ...)`, `EXTRACT(DOW_ISO FROM ...)`, `EXTRACT(Y ...)`.
    fn allow_extract_custom(&self) -> bool {
        true
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        matches!(
            parser.peek_token_ref().token,
            Token::ShiftLeft | Token::ShiftRight
        )
        .then_some(Ok(SHIFT_PRECEDENCE))
    }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        if let Some(literal) = suffixed_literal(parser) {
            return Some(Ok(literal));
        }
        if let Some(literal) = spaced_hex_literal(parser) {
            return Some(literal);
        }
        // `ceil(x, scale)`/`floor(x, scale)`: sqlparser's CEIL/FLOOR syntax
        // takes a datetime field, which DataFusion rejects with a scale.
        let [word, open] = parser.peek_tokens_ref::<2>();
        let rounding = match &word.token {
            Token::Word(word)
                if word.quote_style.is_none()
                    && matches!(
                        word.keyword,
                        Keyword::CEIL | Keyword::CEILING | Keyword::FLOOR
                    )
                    && open.token == Token::LParen =>
            {
                Some(ObjectName::from(vec![Ident::new(word.value.clone())]))
            }
            _ => None,
        };
        if let Some(name) = rounding {
            parser.next_token();
            return Some(parser.parse_function(name));
        }
        if let Some(interval) = multi_unit_interval(parser) {
            return Some(Ok(interval));
        }
        if let Some(literal) = timestamp_type_constructor(parser) {
            return Some(Ok(literal));
        }
        if let Some(trim) = spark_trim(parser) {
            return Some(trim);
        }
        // Spark types exponent literals (`1.0E308`) as DOUBLE, while
        // `parse_float_as_decimal` would make them (out-of-range) decimals.
        let exponent = match &parser.peek_token_ref().token {
            Token::Number(number, false) if number.contains(['e', 'E']) => Some(number.clone()),
            _ => None,
        };
        if let Some(number) = exponent {
            let value = Value::SingleQuotedString(number).with_empty_span();
            parser.next_token();
            return Some(Ok(Expr::TypedString(TypedString {
                data_type: SqlDataType::Double(ExactNumberInfo::None),
                value,
                uses_odbc_syntax: false,
            })));
        }
        // Spark's `!` is `NOT` (same grammar rule); DataFusion cannot plan
        // sqlparser's `BangNot`.
        if parser.peek_token_ref().token == Token::ExclamationMark {
            parser.next_token();
            return Some(
                parser
                    .parse_subexpr(self.prec_value(Precedence::UnaryNot))
                    .map(|expr| Expr::UnaryOp {
                        op: UnaryOperator::Not,
                        expr: Box::new(expr),
                    }),
            );
        }
        if parser.peek_token_ref().token != Token::Tilde {
            return None;
        }
        parser.next_token();
        Some(
            parser
                .parse_subexpr(self.prec_value(Precedence::MulDivModOp))
                .map(|expr| call("~", vec![expr])),
        )
    }

    fn parse_infix(
        &self,
        parser: &mut Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        if matches!(&parser.peek_token_ref().token, Token::Word(word) if word.keyword == Keyword::DIV)
        {
            parser.next_token();
            return Some(
                parser
                    .parse_subexpr(precedence)
                    .map(|right| Expr::BinaryOp {
                        left: Box::new(expr.clone()),
                        op: sqlparser::ast::BinaryOperator::MyIntegerDivide,
                        right: Box::new(right),
                    }),
            );
        }
        let name = match parser.peek_token_ref().token {
            Token::ShiftLeft => "shiftleft",
            Token::ShiftRight => "shiftright",
            _ => return SparkSqlDialect.parse_infix(parser, expr, precedence),
        };
        parser.next_token();
        // The tokenizer splits `>>>` into `>>` followed by `>`.
        let name = if name == "shiftright" && parser.consume_token(&Token::Gt) {
            "shiftrightunsigned"
        } else {
            name
        };
        Some(
            parser
                .parse_subexpr(precedence)
                .map(|right| call(name, vec![expr.clone(), right])),
        )
    }
}

/// Spark `~expr` (`BitwiseNot`): integral input, same output type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct BitwiseNotFunction {
    signature: Signature,
}

impl BitwiseNotFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for BitwiseNotFunction {
    fn name(&self) -> &str {
        "~"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::Null] => Ok(DataType::Int32),
            [
                data_type @ (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
            ] => Ok(data_type.clone()),
            // Spark's analysis error is raised by `spark_cast_rules`.
            [other] => Ok(other.clone()),
            other => Err(DataFusionError::Plan(format!(
                "~ expects one argument, got {other:?}"
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Plan("~ expects one argument".into()));
        };
        let rows = args.number_rows;
        let input = value.to_array(rows)?;
        let output: ArrayRef = match input.data_type() {
            DataType::Null => Arc::new(Int32Array::new_null(input.len())),
            DataType::Int8 => {
                Arc::new(downcast::<Int8Array>(&input)?.unary::<_, _>(|v| !v) as Int8Array)
            }
            DataType::Int16 => {
                Arc::new(downcast::<Int16Array>(&input)?.unary::<_, _>(|v| !v) as Int16Array)
            }
            DataType::Int32 => {
                Arc::new(downcast::<Int32Array>(&input)?.unary::<_, _>(|v| !v) as Int32Array)
            }
            DataType::Int64 => {
                Arc::new(downcast::<Int64Array>(&input)?.unary::<_, _>(|v| !v) as Int64Array)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "~ expects an integral argument, got {other}"
                )));
            }
        };
        Ok(match value {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(output),
        })
    }
}

/// Spark `NOT` / `~` on integrands: logical NOT for BOOLEAN, bitwise NOT
/// for integral types (PySpark's `~col` also arrives as function `not`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkNotFunction {
    signature: Signature,
}

impl SparkNotFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkNotFunction {
    fn name(&self) -> &str {
        "not"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            // Spark casts a string to BOOLEAN (SparkArgTypesRule adds the cast).
            [DataType::Null | DataType::Boolean | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View] => {
                Ok(DataType::Boolean)
            }
            [
                data_type @ (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
            ] => Ok(data_type.clone()),
            other => Err(DataFusionError::Plan(format!(
                "not expects one boolean or integral argument, got {other:?}"
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Plan("not expects one argument".into()));
        };
        let rows = args.number_rows;
        let input = value.to_array(rows)?;
        let output: ArrayRef = match input.data_type() {
            DataType::Boolean => {
                let values = downcast::<BooleanArray>(&input)?;
                Arc::new(BooleanArray::from_iter(
                    values.iter().map(|value| value.map(|value| !value)),
                ))
            }
            DataType::Null => Arc::new(BooleanArray::new_null(input.len())),
            DataType::Int8 => {
                Arc::new(downcast::<Int8Array>(&input)?.unary::<_, _>(|v| !v) as Int8Array)
            }
            DataType::Int16 => {
                Arc::new(downcast::<Int16Array>(&input)?.unary::<_, _>(|v| !v) as Int16Array)
            }
            DataType::Int32 => {
                Arc::new(downcast::<Int32Array>(&input)?.unary::<_, _>(|v| !v) as Int32Array)
            }
            DataType::Int64 => {
                Arc::new(downcast::<Int64Array>(&input)?.unary::<_, _>(|v| !v) as Int64Array)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "not expects boolean or integral input, got {other}"
                )));
            }
        };
        Ok(match value {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(output),
        })
    }
}

fn downcast<T: 'static>(array: &ArrayRef) -> Result<&T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| DataFusionError::Internal("~ input array type mismatch".into()))
}

/// Re-renders SQL parsed with [`SparkDialect`], so the Spark-only syntax above
/// becomes plain function calls and typed literals that DataFusion's own
/// parser accepts (used where DataFusion parses the text itself).
pub(crate) fn to_standard_sql(sql: &str) -> Option<String> {
    let statements = Parser::parse_sql(&SparkDialect, sql).ok()?;
    Some(
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; "),
    )
}

/// Spark's unary minus casts a string operand to DOUBLE (`-'2'` is -2.0);
/// DataFusion's SQL planner rejects it before any coercion runs. Runs after
/// output names are taken, and turns `-expr` into `spark_negate(expr)`,
/// which coerces like `abs` and simplifies back to `Expr::Negative`.
pub(crate) fn rewrite_unary_minus(sql: &str) -> Option<String> {
    use sqlparser::ast::{VisitMut, VisitorMut};
    use std::ops::ControlFlow;
    /// Whether it changed, and how many `INTERVAL`s it is inside (their
    /// `-'1'` value is the interval's sign).
    struct Rewriter(bool, usize);
    impl VisitorMut for Rewriter {
        type Break = ();
        fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
            if matches!(expression, Expr::Interval(_)) {
                self.1 += 1;
            }
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
            if matches!(expression, Expr::Interval(_)) {
                self.1 -= 1;
                return ControlFlow::Continue(());
            }
            if self.1 > 0 {
                return ControlFlow::Continue(());
            }
            // DataFusion plans `SUBSTRING`/`substr` syntax with its own UDF,
            // past Spark's implicit casts (`substring(s, '2')`).
            if let Expr::Substring {
                expr,
                substring_from: Some(from),
                substring_for,
                shorthand,
                ..
            } = expression
            {
                let mut args = vec![(**expr).clone(), (**from).clone()];
                args.extend(substring_for.as_deref().cloned());
                let name = if *shorthand { "substr" } else { "substring" };
                *expression = call(name, args);
                self.0 = true;
                return ControlFlow::Continue(());
            }
            if let Expr::UnaryOp {
                op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
                expr,
            } = expression
            {
                let name = if *op == UnaryOperator::Minus {
                    "spark_negate"
                } else {
                    "spark_positive"
                };
                if !matches!(
                    **expr,
                    Expr::Value(sqlparser::ast::ValueWithSpan {
                        value: Value::Number(..),
                        ..
                    }) | Expr::Interval(_)
                ) {
                    *expression = call(name, vec![(**expr).clone()]);
                    self.0 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let lower = sql.to_ascii_lowercase();
    if !sql.contains(['-', '+']) && !lower.contains("substr") {
        return None;
    }
    let mut statements = Parser::parse_sql(&SparkDialect, sql).ok()?;
    let mut rewriter = Rewriter(false, 0);
    let _ = statements.visit(&mut rewriter);
    rewriter.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// `spark_negate(x)`: `-x` after Spark's operand coercion.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct NegateFunction {
    negate: bool,
    signature: Signature,
}

impl NegateFunction {
    /// `spark_negate` (`-x`), or `spark_positive` (`+x`) without `negate`.
    pub(crate) fn new(negate: bool) -> Self {
        Self {
            negate,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NegateFunction {
    fn name(&self) -> &str {
        if self.negate {
            "spark_negate"
        } else {
            "spark_positive"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Ok(argument_types.first().cloned().unwrap_or(DataType::Null))
    }

    // ANSI: overflow raises, NULL only from a NULL operand.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                self.return_type(&types)?,
                args.arg_fields.iter().any(|f| f.is_nullable()),
            ),
        ))
    }

    fn simplify(
        &self,
        mut args: Vec<datafusion::logical_expr::Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        let Some(arg) = args.pop() else {
            return Err(DataFusionError::Plan("- expects one argument".into()));
        };
        // Without ANSI an integer negation wraps; constant folding of
        // `Expr::Negative` would raise instead.
        if self.negate
            && !info.config_options().execution.enable_ansi_mode
            && info.get_data_type(&arg).is_ok_and(|t| t.is_integer())
        {
            return Ok(datafusion::logical_expr::simplify::ExprSimplifyResult::Original(vec![arg]));
        }
        Ok(
            datafusion::logical_expr::simplify::ExprSimplifyResult::Simplified(if self.negate {
                datafusion::logical_expr::Expr::Negative(Box::new(arg))
            } else {
                arg
            }),
        )
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Plan("- expects one argument".into()));
        };
        if !self.negate {
            return Ok(value.clone());
        }
        if !args.config_options.execution.enable_ansi_mode && value.data_type().is_integer() {
            let array = value.to_array(1)?;
            let negated = datafusion::arrow::compute::kernels::numeric::neg_wrapping(&array)?;
            return Ok(match value {
                ColumnarValue::Scalar(_) => ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::try_from_array(&negated, 0)?,
                ),
                ColumnarValue::Array(_) => ColumnarValue::Array(negated),
            });
        }
        match value {
            ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(scalar.arithmetic_negate()?)),
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(
                datafusion::arrow::compute::kernels::numeric::neg(array)?,
            )),
        }
    }
}
