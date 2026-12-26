//! Spark session variables (`system.session.<name>`) as SQL text: the
//! literal SQL of a value (Spark's `Literal.sql`) and the substitution of
//! variable references by their values, keeping Spark's output names
//! (`v1` for a bare reference, `variablereference(system.session.v1=5)`
//! inside an expression).

use std::ops::ControlFlow;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use sqlparser::ast::{Expr, Ident, SelectItem, Statement, VisitMut, VisitorMut};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

fn java_float(value: f64, suffix: &str, type_name: &str) -> String {
    if value.is_nan() {
        return format!("CAST('NaN' AS {type_name})");
    }
    if value.is_infinite() {
        let sign = if value < 0.0 { "-" } else { "" };
        return format!("CAST('{sign}Infinity' AS {type_name})");
    }
    let abs = value.abs();
    let text = if abs == 0.0 || (1e-3..1e7).contains(&abs) {
        let text = format!("{value}");
        if text.contains('.') { text } else { format!("{text}.0") }
    } else {
        let text = format!("{value:E}");
        match text.split_once('E') {
            Some((mantissa, exponent)) if !mantissa.contains('.') => {
                format!("{mantissa}.0E{exponent}")
            }
            _ => text,
        }
    };
    format!("{text}{suffix}")
}

fn string_sql(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Spark's `Literal.sql` of a value.
pub fn literal_sql(value: &ScalarValue) -> String {
    if value.is_null() {
        return match value.data_type() {
            DataType::Null => "NULL".to_string(),
            data_type => format!("CAST(NULL AS {})", crate::spark_error_sql::type_sql(&data_type)),
        };
    }
    match value {
        ScalarValue::Boolean(Some(v)) => v.to_string(),
        ScalarValue::Int8(Some(v)) => format!("{v}Y"),
        ScalarValue::Int16(Some(v)) => format!("{v}S"),
        ScalarValue::Int32(Some(v)) => v.to_string(),
        ScalarValue::Int64(Some(v)) => format!("{v}L"),
        ScalarValue::Float32(Some(v)) => java_float(f64::from(*v), "F", "FLOAT"),
        ScalarValue::Float64(Some(v)) => java_float(*v, "D", "DOUBLE"),
        ScalarValue::Decimal128(Some(_), _, _) => format!("{value}BD"),
        ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => {
            string_sql(v)
        }
        ScalarValue::Binary(Some(v)) | ScalarValue::LargeBinary(Some(v)) | ScalarValue::BinaryView(Some(v)) => {
            format!("X'{}'", v.iter().map(|b| format!("{b:02X}")).collect::<String>())
        }
        ScalarValue::List(array) => {
            let values = array.value(0);
            let items = (0..values.len())
                .map(|i| ScalarValue::try_from_array(&values, i).map(|v| literal_sql(&v)))
                .collect::<Result<Vec<_>, _>>()
                .unwrap_or_default();
            format!("ARRAY({})", items.join(", "))
        }
        ScalarValue::Struct(array) => {
            let fields = array.fields();
            let items = fields
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    ScalarValue::try_from_array(array.column(i), 0)
                        .map(|v| format!("{}, {}", string_sql(field.name()), literal_sql(&v)))
                })
                .collect::<Result<Vec<_>, _>>()
                .unwrap_or_default();
            format!("NAMED_STRUCT({})", items.join(", "))
        }
        other => crate::spark_string_datetime_cast::literal_sql(other)
            .unwrap_or_else(|| other.to_string()),
    }
}

/// A session variable reference: `v`, `session.v` or `system.session.v`.
fn variable_name(expr: &Expr) -> Option<(String, String)> {
    match expr {
        Expr::Identifier(ident) => Some((ident.value.to_ascii_lowercase(), ident.value.clone())),
        Expr::CompoundIdentifier(parts) => {
            let names: Vec<String> = parts.iter().map(|p| p.value.to_ascii_lowercase()).collect();
            let qualified = match names.as_slice() {
                [session, _] => session == "session",
                [system, session, _] => system == "system" && session == "session",
                _ => false,
            };
            let last = parts.last()?;
            qualified.then(|| (last.value.to_ascii_lowercase(), last.value.clone()))
        }
        _ => None,
    }
}

fn placeholder(name: &str, value: &ScalarValue) -> String {
    format!("variablereference(system.session.{name}={})", literal_sql(value))
}

/// `sql` with each reference to the given variables (lowercase name, value)
/// replaced by its value; `None` when nothing changed.
pub fn substitute_session_variables(
    sql: &str,
    variables: &[(String, ScalarValue)],
    zone: Option<&str>,
) -> Option<String> {
    substitute_session_variables_over(sql, variables, zone, &[])
}

/// The relations a query reads (`FROM`/`JOIN` tables and subqueries), as
/// SQL text, for [`substitute_session_variables_over`]'s columns.
pub fn query_relations(sql: &str) -> Vec<String> {
    struct Relations(Vec<String>);
    impl sqlparser::ast::Visitor for Relations {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &sqlparser::ast::TableFactor) -> ControlFlow<()> {
            use sqlparser::ast::TableFactor;
            match factor {
                // Tables and table functions (`range(3)`), alias included.
                TableFactor::Table { .. } => self.0.push(factor.to_string()),
                TableFactor::Derived { lateral: false, subquery, .. } => self.0.push(format!("({subquery})")),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let Ok(statements) = Parser::parse_sql(&SparkDialect, sql) else {
        return Vec::new();
    };
    let mut relations = Relations(Vec::new());
    let _ = sqlparser::ast::Visit::visit(&statements, &mut relations);
    relations.0
}

/// The table names a statement reads or writes, lowercase without quotes
/// (`t`, `db.t`, `spark_catalog.db.t`).
pub fn table_names(sql: &str) -> Vec<String> {
    struct Names(Vec<String>);
    impl sqlparser::ast::Visitor for Names {
        type Break = ();
        fn pre_visit_relation(&mut self, relation: &sqlparser::ast::ObjectName) -> ControlFlow<()> {
            let name = relation.0.iter().map(|p| p.to_string().replace('`', "")).collect::<Vec<_>>().join(".");
            self.0.push(name.to_ascii_lowercase());
            ControlFlow::Continue(())
        }
    }
    let Ok(statements) = Parser::parse_sql(&SparkDialect, sql) else {
        return Vec::new();
    };
    let mut names = Names(Vec::new());
    let _ = sqlparser::ast::Visit::visit(&statements, &mut names);
    names.0
}

/// [`substitute_session_variables`] where a bare name that is one of
/// `columns` (lowercase) stays the column, as Spark resolves it; a
/// qualified `session.v` is always the variable.
// ponytail: columns of any relation of the query, not per scope.
pub fn substitute_session_variables_over(
    sql: &str,
    variables: &[(String, ScalarValue)],
    zone: Option<&str>,
    columns: &[String],
) -> Option<String> {
    let variable_name = |expr: &Expr| {
        let found = variable_name(expr)?;
        let column = matches!(expr, Expr::Identifier(_)) && columns.iter().any(|c| c.eq_ignore_ascii_case(&found.0));
        (!column).then_some(found)
    };
    struct Alias<'a, F: Fn(&Expr) -> Option<(String, String)>>(&'a [(String, ScalarValue)], bool, F);
    impl<F: Fn(&Expr) -> Option<(String, String)>> VisitorMut for Alias<'_, F> {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                if let SelectItem::UnnamedExpr(expr) = item {
                    if let Some((name, written)) = (self.2)(expr) {
                        if self.0.iter().any(|(n, _)| *n == name) {
                            *item = SelectItem::ExprWithAlias {
                                expr: expr.clone(),
                                alias: Ident::with_quote('`', written),
                            };
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Some((name, _)) = (self.2)(expr) {
                if let Some((_, value)) = self.0.iter().find(|(n, _)| *n == name) {
                    *expr = Expr::Identifier(Ident::with_quote('`', placeholder(&name, value)));
                    self.1 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    struct Values<'a>(&'a [(String, ScalarValue)], bool);
    impl VisitorMut for Values<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Identifier(ident) = expr {
                if ident.quote_style == Some('`') {
                    if let Some((_, value)) =
                        self.0.iter().find(|(n, v)| ident.value == placeholder(n, v))
                    {
                        if let Ok(literal) = Parser::new(&SparkDialect)
                            .try_with_sql(&literal_sql(value))
                            .and_then(|mut p| p.parse_expr())
                        {
                            *expr = Expr::Nested(Box::new(literal));
                            self.1 = true;
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements: Vec<Statement> = Parser::parse_sql(&SparkDialect, sql).ok()?;
    let mut alias = Alias(variables, false, variable_name);
    let _ = VisitMut::visit(&mut statements, &mut alias);
    if !alias.1 {
        return None;
    }
    let text = statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
    let named = crate::spark_names::name_select_items_in_zone(&text, zone).unwrap_or(text);
    let mut statements: Vec<Statement> = Parser::parse_sql(&SparkDialect, &named).ok()?;
    let mut values = Values(variables, false);
    let _ = VisitMut::visit(&mut statements, &mut values);
    values.1.then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_sql_matches_spark() {
        assert_eq!(literal_sql(&ScalarValue::Int32(Some(5))), "5");
        assert_eq!(literal_sql(&ScalarValue::Int64(Some(5))), "5L");
        assert_eq!(literal_sql(&ScalarValue::Float64(Some(1.0))), "1.0D");
        assert_eq!(literal_sql(&ScalarValue::Float64(Some(1.5e10))), "1.5E10D");
        assert_eq!(literal_sql(&ScalarValue::Utf8(Some("a'b".into()))), "'a\\'b'");
        assert_eq!(literal_sql(&ScalarValue::Utf8(None)), "CAST(NULL AS STRING)");
    }

    #[test]
    fn substitutes_variables_with_spark_names() {
        let vars = vec![("v1".to_string(), ScalarValue::Int32(Some(5)))];
        let out = substitute_session_variables("SELECT v1 + 1, V1, session.v1 AS w FROM t WHERE v1 > 0", &vars, None)
            .unwrap();
        assert!(out.contains("(5) + 1 AS `(variablereference(system.session.v1=5) + 1)`"), "{out}");
        assert!(out.contains("(5) AS `V1`"), "{out}");
        assert!(out.contains("(5) AS w"), "{out}");
        assert!(out.contains("WHERE (5) > 0"), "{out}");
        assert!(substitute_session_variables("SELECT k FROM t", &vars, None).is_none());
    }
}
