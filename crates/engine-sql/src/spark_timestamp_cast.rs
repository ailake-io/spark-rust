//! Normalize bare Spark TIMESTAMP casts to Spark's default microsecond precision.

use std::ops::ControlFlow;

use sqlparser::ast::{DataType, Expr, TimezoneInfo, VisitMut, VisitorMut};
use sqlparser::parser::Parser;

/// DataFusion interprets an unqualified `TIMESTAMP` cast as nanoseconds.
/// Spark's unparameterized timestamp types use precision 6, so add that
/// precision before DataFusion builds the logical plan. Explicit precision and
/// timezone spellings are preserved.
pub(crate) fn normalize_timestamp_casts(sql: &str, timestamp_type_ntz: bool) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = BareTimestampCastRewriter {
        changed: false,
        timestamp_type_ntz,
    };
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
    timestamp_type_ntz: bool,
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
            self.changed |= normalize_timestamp_precision(data_type, self.timestamp_type_ntz);
        }
        ControlFlow::Continue(())
    }
}

fn normalize_timestamp_precision(data_type: &mut DataType, timestamp_type_ntz: bool) -> bool {
    if let DataType::Time(precision, TimezoneInfo::None) = data_type {
        // Spark's unparameterized TIME also uses precision 6.
        if precision.is_none() {
            *precision = Some(6);
            return true;
        }
        return false;
    }
    if let DataType::Timestamp(precision, timezone @ TimezoneInfo::None) = data_type {
        if precision.is_none() {
            *precision = Some(6);
        }
        *timezone = if timestamp_type_ntz {
            TimezoneInfo::WithoutTimeZone
        } else {
            TimezoneInfo::WithTimeZone
        };
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_timestamp_casts;

    #[test]
    fn bare_cast_is_rewritten_to_spark_default_precision() {
        let rewritten = normalize_timestamp_casts(
            "SELECT CAST('2020-01-02 00:00:00' AS TIMESTAMP) AS ts",
            false,
        )
        .expect("bare timestamp cast should be rewritten");
        assert!(rewritten.contains("TIMESTAMP(6)"), "{rewritten}");
    }

    #[test]
    fn explicit_timestamp_precision_is_preserved() {
        let rewritten = normalize_timestamp_casts(
            "SELECT CAST('2020-01-02 00:00:00.123456789' AS TIMESTAMP(9)) AS ts",
            false,
        )
        .expect("an explicit TIMESTAMP precision still needs its Spark timezone type");
        assert!(
            rewritten.contains("TIMESTAMP(9) WITH TIME ZONE"),
            "{rewritten}"
        );
    }

    #[test]
    fn default_timestamp_type_uses_the_spark_session_setting() {
        let ltz = super::normalize_timestamp_casts("SELECT TIMESTAMP '2020-01-02 00:00:00'", false)
            .expect("default LTZ timestamp should be rewritten");
        assert!(ltz.contains("WITH TIME ZONE"), "{ltz}");

        let ntz = super::normalize_timestamp_casts("SELECT TIMESTAMP '2020-01-02 00:00:00'", true)
            .expect("default NTZ timestamp should be rewritten");
        assert!(ntz.contains("WITHOUT TIME ZONE"), "{ntz}");
    }

    #[test]
    fn typed_timestamp_literal_gets_spark_default_precision() {
        let rewritten =
            normalize_timestamp_casts("SELECT TIMESTAMP '2020-01-02 00:00:00.123456' AS ts", false)
                .expect("bare timestamp literal should be rewritten");
        assert!(
            rewritten.contains("TIMESTAMP(6) WITH TIME ZONE"),
            "{rewritten}"
        );
        assert!(
            rewritten.contains("'2020-01-02 00:00:00.123456'"),
            "{rewritten}"
        );
    }
}
