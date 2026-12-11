//! Preserve sub-microsecond digits on Spark NTZ timestamp literals when enabled.

use sqlparser::ast::{DataType, Expr, TimezoneInfo, Value, VisitMut, VisitorMut};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn preserve_nanos_literals(sql: &str, enabled: bool) -> Option<String> {
    if !enabled {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = NanosLiteralRewriter::default();
    let _ = statements.visit(&mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct NanosLiteralRewriter {
    changed: bool,
}

impl VisitorMut for NanosLiteralRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::TypedString(literal) = expression else {
            return ControlFlow::Continue(());
        };
        if !matches!(
            &literal.data_type,
            DataType::TimestampNtz(None)
                | DataType::Timestamp(Some(6), TimezoneInfo::WithoutTimeZone)
        ) {
            return ControlFlow::Continue(());
        }
        let Value::SingleQuotedString(value) = &literal.value.value else {
            return ControlFlow::Continue(());
        };
        let Some((_, fraction)) = value.split_once('.') else {
            return ControlFlow::Continue(());
        };
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if (7..=9).contains(&digits) {
            literal.data_type = DataType::Timestamp(Some(9), TimezoneInfo::WithoutTimeZone);
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}
