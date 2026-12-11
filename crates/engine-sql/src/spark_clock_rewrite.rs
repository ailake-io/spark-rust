//! Rewrite Spark clock aliases before DataFusion's expression simplifier.

use sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, Query, SelectItem, SetExpr, TableFactor,
    UnaryOperator, Value, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::collections::HashMap;
use std::ops::ControlFlow;

pub(crate) fn rewrite_clock_aliases(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = ClockAliasRewriter::default();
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
struct ClockAliasRewriter {
    changed: bool,
    static_type_aliases: Vec<HashMap<String, String>>,
}

impl VisitorMut for ClockAliasRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.static_type_aliases
            .push(collect_static_type_aliases(query));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.static_type_aliases.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let name = function.name.to_string().to_ascii_lowercase();
        if name == "typeof" {
            if let Some(type_name) = typeof_static_spark_type(
                function,
                self.static_type_aliases.last().unwrap_or(&HashMap::new()),
            ) {
                *expression = Expr::Value(Value::SingleQuotedString(type_name).with_empty_span());
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        if fold_clock_precision(function) {
            self.changed = true;
        }
        if !arguments_empty(&function.args) {
            return ControlFlow::Continue(());
        }
        match name.as_str() {
            "curdate" => {
                function.name = function_name("current_date");
                self.changed = true;
            }
            "unix_timestamp" => {
                function.args = FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(function_call(
                        "now",
                        FunctionArguments::List(FunctionArgumentList {
                            duplicate_treatment: None,
                            args: vec![],
                            clauses: vec![],
                        }),
                    )))],
                    clauses: vec![],
                });
                self.changed = true;
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn collect_static_type_aliases(query: &Query) -> HashMap<String, String> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return HashMap::new();
    };
    let mut aliases = HashMap::new();
    for table in &select.from {
        let TableFactor::Derived {
            subquery, alias, ..
        } = &table.relation
        else {
            continue;
        };
        let SetExpr::Select(subquery_select) = subquery.body.as_ref() else {
            continue;
        };
        for (index, projection) in subquery_select.projection.iter().enumerate() {
            let (expression, explicit_alias) = match projection {
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(&alias.value)),
                SelectItem::UnnamedExpr(expr) => (expr, None),
                _ => continue,
            };
            if let Some(type_name) = static_spark_type(expression) {
                if let Some(column_alias) =
                    alias.as_ref().and_then(|alias| alias.columns.get(index))
                {
                    aliases.insert(column_alias.name.value.to_ascii_lowercase(), type_name);
                } else if let Some(explicit_alias) = explicit_alias {
                    aliases.insert(explicit_alias.to_ascii_lowercase(), type_name);
                }
            }
        }
    }
    aliases
}

fn typeof_static_spark_type(
    function: &Function,
    aliases: &HashMap<String, String>,
) -> Option<String> {
    let FunctionArguments::List(arguments) = &function.args else {
        return None;
    };
    if arguments.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = &arguments.args[0] else {
        return None;
    };
    static_spark_type(expression).or_else(|| match expression {
        Expr::Identifier(identifier) => {
            aliases.get(&identifier.value.to_ascii_lowercase()).cloned()
        }
        _ => None,
    })
}

fn static_spark_type(expression: &Expr) -> Option<String> {
    let Expr::Function(function) = expression else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    match name.as_str() {
        "current_time" | "localtime" => {
            let precision = match &function.args {
                FunctionArguments::None => 6,
                FunctionArguments::List(arguments) if arguments.args.len() == 1 => {
                    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) =
                        &arguments.args[0]
                    else {
                        return None;
                    };
                    constant_integer(expression)?
                }
                _ => return None,
            };
            (0..=9)
                .contains(&precision)
                .then(|| format!("time({precision})"))
        }
        "make_interval" | "try_make_interval" => Some("interval".to_owned()),
        _ => None,
    }
}

fn fold_clock_precision(function: &mut Function) -> bool {
    if !matches!(
        function.name.to_string().to_ascii_lowercase().as_str(),
        "current_time" | "localtime"
    ) {
        return false;
    }
    let FunctionArguments::List(arguments) = &mut function.args else {
        return false;
    };
    if arguments.args.len() != 1 {
        return false;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = &mut arguments.args[0] else {
        return false;
    };
    let Some(precision) = constant_integer(expression) else {
        return false;
    };
    *expression = Expr::Value(Value::Number(precision.to_string(), false).with_empty_span());
    true
}

fn constant_integer(expression: &Expr) -> Option<i64> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => number.replace('_', "").parse().ok(),
            _ => None,
        },
        Expr::Nested(expression) => constant_integer(expression),
        Expr::UnaryOp { op, expr } => {
            let value = constant_integer(expr)?;
            match op {
                UnaryOperator::Plus => Some(value),
                UnaryOperator::Minus => value.checked_neg(),
                _ => None,
            }
        }
        Expr::BinaryOp { left, op, right } => {
            let left = constant_integer(left)?;
            let right = constant_integer(right)?;
            match op {
                BinaryOperator::Plus => left.checked_add(right),
                BinaryOperator::Minus => left.checked_sub(right),
                BinaryOperator::Multiply => left.checked_mul(right),
                BinaryOperator::Divide if right != 0 && left % right == 0 => {
                    left.checked_div(right)
                }
                BinaryOperator::Modulo if right != 0 => left.checked_rem(right),
                _ => None,
            }
        }
        _ => None,
    }
}

fn arguments_empty(arguments: &FunctionArguments) -> bool {
    match arguments {
        FunctionArguments::None => true,
        FunctionArguments::List(arguments) => arguments.args.is_empty(),
        FunctionArguments::Subquery(_) => false,
    }
}

fn function_name(name: &str) -> ObjectName {
    ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))])
}

fn function_call(name: &str, args: FunctionArguments) -> Expr {
    Expr::Function(Function {
        name: function_name(name),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

#[cfg(test)]
mod tests {
    use super::rewrite_clock_aliases;

    #[test]
    fn folds_constant_current_clock_precision() {
        let rewritten = rewrite_clock_aliases("SELECT current_time(1 + 1), localtime(1 + 1)")
            .expect("clock precision should be rewritten");
        assert_eq!(rewritten, "SELECT current_time(2), localtime(2)");
    }

    #[test]
    fn rewrites_typeof_for_direct_and_subquery_clock_values() {
        let rewritten = rewrite_clock_aliases(
            "SELECT typeof(current_time(1 + 1)), typeof(c0), typeof(c1) FROM (SELECT localtime(2), current_time(1 + 1)) AS t(c0, c1)",
        )
        .expect("clock typeof should be rewritten");
        assert!(
            rewritten.contains("'time(2)'"),
            "rewritten SQL: {rewritten}"
        );
        assert!(!rewritten.contains("typeof"), "rewritten SQL: {rewritten}");
    }

    #[test]
    fn rewrites_typeof_for_interval_constructors() {
        let rewritten =
            rewrite_clock_aliases("SELECT typeof(c0) FROM (SELECT make_interval(1, 2)) AS t(c0)")
                .expect("interval typeof should be rewritten");
        assert!(
            rewritten.contains("'interval'"),
            "rewritten SQL: {rewritten}"
        );
    }
}
