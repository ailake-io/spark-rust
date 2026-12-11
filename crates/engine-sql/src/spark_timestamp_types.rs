//! Spark's `TIMESTAMP_NTZ[(p)]` and `TIMESTAMP_LTZ` type names. sqlparser
//! reads `TIMESTAMP_NTZ` as its own type and `TIMESTAMP_LTZ` as a custom one,
//! neither of which DataFusion plans. Rewrite both to the standard spellings
//! the engine already maps to Spark's types: `TIMESTAMP(p) WITHOUT TIME ZONE`
//! (default precision 6) and `TIMESTAMP(6) WITH TIME ZONE`.

use std::ops::ControlFlow;

use sqlparser::ast::{DataType, Expr, TimezoneInfo, VisitMut, VisitorMut};
use sqlparser::parser::Parser;

/// The standard type for a Spark timestamp type name, if it is one.
pub(crate) fn standard_timestamp_type(name: &str, precision: Option<u64>) -> Option<DataType> {
    if name.eq_ignore_ascii_case("timestamp_ntz") {
        Some(DataType::Timestamp(
            Some(precision.unwrap_or(6)),
            TimezoneInfo::WithoutTimeZone,
        ))
    } else if name.eq_ignore_ascii_case("timestamp_ltz") {
        Some(DataType::Timestamp(
            Some(precision.unwrap_or(6)),
            TimezoneInfo::WithTimeZone,
        ))
    } else {
        None
    }
}

pub(crate) fn rewrite_timestamp_type_names(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("timestamp_ntz") && !lower.contains("timestamp_ltz") {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = TimestampTypeRewriter { changed: false };
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct TimestampTypeRewriter {
    changed: bool,
}

impl VisitorMut for TimestampTypeRewriter {
    type Break = ();

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let data_type = match expression {
            Expr::Cast { data_type, .. } => data_type,
            Expr::TypedString(value) => &mut value.data_type,
            _ => return ControlFlow::Continue(()),
        };
        let replacement = match data_type {
            DataType::TimestampNtz(precision) => {
                standard_timestamp_type("timestamp_ntz", *precision)
            }
            DataType::Custom(name, modifiers) if modifiers.len() <= 1 => {
                let precision = modifiers.first().and_then(|value| value.parse().ok());
                standard_timestamp_type(&name.to_string(), precision)
            }
            _ => None,
        };
        if let Some(replacement) = replacement {
            *data_type = replacement;
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}
