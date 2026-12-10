//! Normalize bare Spark TIMESTAMP casts to Spark's default microsecond precision.

use std::ops::ControlFlow;

use sqlparser::ast::{DataType, Expr, TimezoneInfo, VisitMut, VisitorMut};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;

/// DataFusion interprets an unqualified `TIMESTAMP` cast as nanoseconds.
/// Spark's unparameterized timestamp types use precision 6, so add that
/// precision before DataFusion builds the logical plan. Explicit precision and
/// timezone spellings are preserved.
pub(crate) fn normalize_bare_timestamp_casts(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    let mut rewriter = BareTimestampCastRewriter::default();
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct BareTimestampCastRewriter {
    changed: bool,
}

impl VisitorMut for BareTimestampCastRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let data_type = match expression {
            Expr::Cast { data_type, .. } => Some(data_type),
            Expr::TypedString(value) => Some(&mut value.data_type),
            _ => None,
        };
        if let Some(data_type) = data_type {
            self.changed |= normalize_timestamp_precision(data_type);
        }
        ControlFlow::Continue(())
    }
}

fn normalize_timestamp_precision(data_type: &mut DataType) -> bool {
    match data_type {
        DataType::Timestamp(precision, TimezoneInfo::None) if precision.is_none() => {
            *precision = Some(6);
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_bare_timestamp_casts;

    #[test]
    fn bare_cast_is_rewritten_to_spark_default_precision() {
        let rewritten =
            normalize_bare_timestamp_casts("SELECT CAST('2020-01-02 00:00:00' AS TIMESTAMP) AS ts")
                .expect("bare timestamp cast should be rewritten");
        assert!(rewritten.contains("TIMESTAMP(6)"), "{rewritten}");
    }

    #[test]
    fn explicit_timestamp_precision_is_preserved() {
        assert_eq!(
            normalize_bare_timestamp_casts(
                "SELECT CAST('2020-01-02 00:00:00.123456789' AS TIMESTAMP(9)) AS ts",
            ),
            None
        );
    }

    #[test]
    fn typed_timestamp_literal_gets_spark_default_precision() {
        let rewritten =
            normalize_bare_timestamp_casts("SELECT TIMESTAMP '2020-01-02 00:00:00.123456' AS ts")
                .expect("bare timestamp literal should be rewritten");
        assert!(rewritten.contains("TIMESTAMP(6) '2020-01-02 00:00:00.123456'"));
    }
}
