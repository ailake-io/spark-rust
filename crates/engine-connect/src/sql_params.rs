//! Spark SQL parameters (`spark.sql(query, args=...)`): `:name` and `?`
//! markers are replaced by the argument's SQL text before planning, as
//! Spark binds them before analysis.

use crate::{ConnectError, proto};
use datafusion::arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use proto::expression::literal::LiteralType;

fn unsupported(message: String) -> ConnectError {
    ConnectError::UnsupportedPlan(message)
}

/// `query` with its parameter markers bound to `sql`'s arguments.
pub(crate) fn bind_sql_parameters(sql: &proto::Sql) -> Result<String, ConnectError> {
    let mut named: Vec<(String, String)> = Vec::new();
    for (name, literal) in &sql.args {
        named.push((name.clone(), literal_sql(literal)?));
    }
    for (name, expression) in &sql.named_arguments {
        named.push((name.clone(), expression_sql(expression)?));
    }
    let mut positional = Vec::new();
    #[allow(deprecated)]
    for literal in &sql.pos_args {
        positional.push(literal_sql(literal)?);
    }
    for expression in &sql.pos_arguments {
        positional.push(expression_sql(expression)?);
    }
    bind_parameters(&sql.query, &named, &positional)
}

/// `query` with its `:name` / `?` markers bound to SQL texts.
pub(crate) fn bind_parameters(
    query: &str,
    named: &[(String, String)],
    positional: &[String],
) -> Result<String, ConnectError> {
    if named.is_empty() && positional.is_empty() {
        return Ok(query.to_owned());
    }
    if !named.is_empty() && !positional.is_empty() {
        return Err(unsupported(
            "[INVALID_QUERY_MIXED_QUERY_PARAMETERS] Parameterized query must either use positional, or named parameters, but not both. SQLSTATE: 42613".into(),
        ));
    }
    let tokens = Tokenizer::new(&GenericDialect {}, query)
        .tokenize_with_location()
        .map_err(|error| {
            unsupported(format!(
                "[PARSE_SYNTAX_ERROR] Syntax error: {error}. SQLSTATE: 42601"
            ))
        })?;
    // Byte offset of each line start, to turn (line, column) into offsets.
    let mut line_starts = vec![0];
    line_starts.extend(query.match_indices('\n').map(|(at, _)| at + 1));
    let offset = |line: u64, column: u64| -> usize {
        let start = line_starts[(line as usize).saturating_sub(1).min(line_starts.len() - 1)];
        query[start..]
            .char_indices()
            .nth((column as usize).saturating_sub(1))
            .map(|(at, _)| start + at)
            .unwrap_or(query.len())
    };
    let mut positional_marker = false;
    let mut named_marker = false;
    for (index, token) in tokens.iter().enumerate() {
        match &token.token {
            Token::Placeholder(marker) if marker == "?" => positional_marker = true,
            Token::Placeholder(marker) if marker.starts_with(':') => named_marker = true,
            Token::Colon => {
                named_marker |= tokens.get(index + 1).is_some_and(|next| {
                    next.span.start == token.span.end && matches!(next.token, Token::Word(_))
                })
            }
            _ => {}
        }
    }
    if positional_marker && named_marker {
        return Err(unsupported(
            "[INVALID_QUERY_MIXED_QUERY_PARAMETERS] Parameterized query must either use positional, or named parameters, but not both. SQLSTATE: 42613".into(),
        ));
    }
    let mut out = String::with_capacity(query.len());
    let mut copied = 0;
    let mut next_position = 0;
    for (index, token) in tokens.iter().enumerate() {
        // `:name` tokenizes as a colon right before a word.
        let (marker, end_span) = match &token.token {
            Token::Placeholder(marker) => (marker.clone(), token.span.end),
            Token::Colon => match tokens.get(index + 1) {
                Some(next) if next.span.start == token.span.end => match &next.token {
                    Token::Word(word) if word.quote_style.is_none() => {
                        (format!(":{}", word.value), next.span.end)
                    }
                    _ => continue,
                },
                _ => continue,
            },
            _ => continue,
        };
        let marker = &marker;
        let value = if marker == "?" {
            if positional.is_empty() {
                continue;
            }
            let value = positional.get(next_position).ok_or_else(|| {
                // Spark names a positional marker by its character offset.
                let at = query[..offset(token.span.start.line, token.span.start.column)]
                    .chars()
                    .count();
                unsupported(format!(
                    "[UNBOUND_SQL_PARAMETER] Found the unbound parameter: _{at}. Please, fix `args` and provide a mapping of the parameter to either a SQL literal or collection constructor functions such as `map()`, `array()`, `struct()`. SQLSTATE: 42P02"
                ))
            })?;
            next_position += 1;
            value
        } else if let Some(name) = marker.strip_prefix(':') {
            if named.is_empty() {
                continue;
            }
            &named
                .iter()
                .find(|(key, _)| key == name)
                .ok_or_else(|| {
                    unsupported(format!(
                        "[UNBOUND_SQL_PARAMETER] Found the unbound parameter: {name}. Please, fix `args` and provide a mapping of the parameter to either a SQL literal or collection constructor functions such as `map()`, `array()`, `struct()`. SQLSTATE: 42P02"
                    ))
                })?
                .1
        } else {
            continue;
        };
        let start = offset(token.span.start.line, token.span.start.column);
        let end = offset(end_span.line, end_span.column);
        out.push_str(&query[copied..start]);
        out.push('(');
        out.push_str(value);
        out.push(')');
        copied = end;
    }
    out.push_str(&query[copied..]);
    Ok(out)
}

fn string_sql(value: &str) -> String {
    if value
        .chars()
        .all(|c| c != '\'' && c != '\\' && !c.is_control())
    {
        format!("'{value}'")
    } else {
        // Hex keeps quotes, backslashes and control characters exact.
        let hex: String = value.bytes().map(|b| format!("{b:02X}")).collect();
        format!("decode(X'{hex}', 'UTF-8')")
    }
}

fn literal_sql(literal: &proto::expression::Literal) -> Result<String, ConnectError> {
    let Some(value) = literal.literal_type.as_ref() else {
        return Ok("NULL".into());
    };
    Ok(match value {
        LiteralType::Null(_) => "NULL".into(),
        LiteralType::Binary(bytes) => {
            format!(
                "X'{}'",
                bytes.iter().map(|b| format!("{b:02X}")).collect::<String>()
            )
        }
        LiteralType::Boolean(value) => value.to_string().to_uppercase(),
        LiteralType::Byte(value) => format!("CAST({value} AS TINYINT)"),
        LiteralType::Short(value) => format!("CAST({value} AS SMALLINT)"),
        LiteralType::Integer(value) => value.to_string(),
        LiteralType::Long(value) => format!("CAST({value} AS BIGINT)"),
        LiteralType::Float(value) => format!("CAST('{value}' AS FLOAT)"),
        LiteralType::Double(value) => format!("CAST('{value}' AS DOUBLE)"),
        LiteralType::Decimal(decimal) => {
            // Spark types a parameter from its digits alone; clients send a
            // default precision/scale that it ignores here.
            let (unscaled, precision, scale) = crate::parse_decimal_literal(&decimal.value)?;
            let text = unscaled.unsigned_abs().to_string();
            let text = format!("{:0>width$}", text, width = scale as usize + 1);
            let (whole, fraction) = text.split_at(text.len() - scale as usize);
            let sign = if unscaled < 0 { "-" } else { "" };
            let value = if scale == 0 {
                format!("{sign}{whole}")
            } else {
                format!("{sign}{whole}.{fraction}")
            };
            format!("CAST('{value}' AS DECIMAL({precision}, {scale}))")
        }
        LiteralType::String(value) => string_sql(value),
        LiteralType::Date(days) => {
            let date = date32_to_datetime(*days)
                .ok_or_else(|| unsupported(format!("date literal out of range: {days}")))?;
            format!("DATE'{}'", date.format("%Y-%m-%d"))
        }
        LiteralType::Timestamp(micros) => format!("timestamp_micros({micros})"),
        LiteralType::TimestampNtz(micros) => {
            let time = timestamp_us_to_datetime(*micros)
                .ok_or_else(|| unsupported(format!("timestamp literal out of range: {micros}")))?;
            format!("TIMESTAMP_NTZ'{}'", time.format("%Y-%m-%d %H:%M:%S%.6f"))
        }
        LiteralType::YearMonthInterval(months) => format!("make_ym_interval(0, {months})"),
        LiteralType::DayTimeInterval(micros) => {
            format!("make_dt_interval(0, 0, 0, CAST({micros} AS DECIMAL(38, 6)) / 1000000)")
        }
        LiteralType::CalendarInterval(interval) => format!(
            "make_interval(0, {}, 0, {}, 0, 0, CAST({} AS DECIMAL(38, 6)) / 1000000)",
            interval.months, interval.days, interval.microseconds
        ),
        LiteralType::Array(array) => {
            let items: Result<Vec<_>, _> = array.elements.iter().map(literal_sql).collect();
            format!("array({})", items?.join(", "))
        }
        LiteralType::Map(map) => {
            let mut items = Vec::new();
            for (key, value) in map.keys.iter().zip(&map.values) {
                items.push(literal_sql(key)?);
                items.push(literal_sql(value)?);
            }
            format!("map({})", items.join(", "))
        }
        #[allow(deprecated)]
        LiteralType::Struct(value) => {
            let names: Vec<String> = match value
                .struct_type
                .as_ref()
                .and_then(|data_type| data_type.kind.as_ref())
            {
                Some(proto::data_type::Kind::Struct(fields)) => fields
                    .fields
                    .iter()
                    .map(|field| field.name.clone())
                    .collect(),
                _ => (0..value.elements.len())
                    .map(|i| format!("col{}", i + 1))
                    .collect(),
            };
            let mut items = Vec::new();
            for (name, element) in names.iter().zip(&value.elements) {
                items.push(string_sql(name));
                items.push(literal_sql(element)?);
            }
            format!("named_struct({})", items.join(", "))
        }
        other => {
            return Err(unsupported(format!(
                "SQL parameter literal is not supported: {other:?}"
            )));
        }
    })
}

/// Arguments are literals or collection constructors over them (`array()`, `map()`, ...).
fn expression_sql(expression: &proto::Expression) -> Result<String, ConnectError> {
    use proto::expression::ExprType;
    match expression.expr_type.as_ref() {
        Some(ExprType::Literal(literal)) => literal_sql(literal),
        Some(ExprType::UnresolvedFunction(function)) => {
            let name = &function.function_name;
            if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(unsupported(format!("invalid SQL parameter function {name}")));
            }
            let arguments: Result<Vec<_>, _> =
                function.arguments.iter().map(expression_sql).collect();
            Ok(format!("{name}({})", arguments?.join(", ")))
        }
        _ => Err(unsupported(
            "[INVALID_SQL_ARG] The argument of `sql()` is invalid. Consider to replace it either by a SQL literal or by collection constructor functions such as `map()`, `array()`, `struct()`. SQLSTATE: 42K08".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit(value: LiteralType) -> proto::expression::Literal {
        proto::expression::Literal {
            literal_type: Some(value),
            ..Default::default()
        }
    }

    #[test]
    fn binds_named_and_positional_markers() {
        let mut sql = proto::Sql {
            query: "SELECT :a, ':a', :b -- :a\nFROM t".into(),
            ..Default::default()
        };
        sql.args.insert("a".into(), lit(LiteralType::Integer(1)));
        sql.args
            .insert("b".into(), lit(LiteralType::String("it's".into())));
        assert_eq!(
            bind_sql_parameters(&sql).unwrap(),
            "SELECT (1), ':a', (decode(X'69742773', 'UTF-8')) -- :a\nFROM t"
        );
        let sql = proto::Sql {
            query: "SELECT ? + ?".into(),
            pos_args: vec![lit(LiteralType::Long(2)), lit(LiteralType::Boolean(true))],
            ..Default::default()
        };
        assert_eq!(
            bind_sql_parameters(&sql).unwrap(),
            "SELECT (CAST(2 AS BIGINT)) + (TRUE)"
        );
        let mut sql = proto::Sql {
            query: "SELECT :missing".into(),
            ..Default::default()
        };
        sql.args.insert("a".into(), lit(LiteralType::Integer(1)));
        assert!(bind_sql_parameters(&sql).is_err());
    }

    #[test]
    fn parses_decimal_literals() {
        assert_eq!(
            crate::parse_decimal_literal("12.345").unwrap(),
            (12345, 5, 3)
        );
        assert_eq!(crate::parse_decimal_literal("-0.001").unwrap(), (-1, 3, 3));
        assert_eq!(crate::parse_decimal_literal("1E+3").unwrap(), (1000, 4, 0));
        assert_eq!(crate::parse_decimal_literal("1.5E-2").unwrap(), (15, 3, 3));
        assert!(crate::parse_decimal_literal("x").is_err());
        assert!(crate::parse_decimal_literal("1E+999999999").is_err());
        assert!(crate::parse_decimal_literal("1E-999999999").is_err());
        assert!(crate::parse_decimal_literal("1E+37").is_ok());
    }
}
