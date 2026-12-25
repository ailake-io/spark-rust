//! Rewrite Spark temporal constructor calls into SQL casts.

use sqlparser::ast::{
    DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, TimezoneInfo, Value, VisitMut,
    VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_temporal_calls(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = TemporalCallRewriter::default();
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
struct TemporalCallRewriter {
    changed: bool,
    skip_function_once: Option<String>,
    skip_time_literal_once: bool,
}

impl VisitorMut for TemporalCallRewriter {
    type Break = ();

    // Spark's CAST of a STRING literal to DATE/TIMESTAMP is nullable (the
    // plan folds it to a literal, which is not); DATE '..' literals stay
    // non-null.
    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Cast {
            kind: sqlparser::ast::CastKind::Cast | sqlparser::ast::CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } = expression
        {
            let target = data_type.to_string().to_ascii_uppercase();
            let text = matches!(
                expr.as_ref(),
                Expr::Value(value) if matches!(value.value, Value::SingleQuotedString(_) | Value::DoubleQuotedString(_))
            );
            if text && (target.starts_with("DATE") || target.starts_with("TIMESTAMP")) {
                *expression = function_call("spark_nullable", expression.clone());
                self.changed = true;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        // Spark TIME supports precision 0..6. DataFusion's parser/runtime
        // accepts the bare type but not all precision-qualified targets, so
        // route precision-qualified casts through the internal converter.
        if let Expr::Cast {
            data_type: DataType::Time(precision, TimezoneInfo::None),
            ..
        } = expression
        {
            let target_precision = *precision;
            if self.skip_time_literal_once {
                self.skip_time_literal_once = false;
                return ControlFlow::Continue(());
            }
            if matches!(target_precision, None | Some(0..=6)) {
                let mut original = expression.clone();
                if let Expr::Cast { data_type, .. } = &mut original {
                    *data_type = DataType::Time(None, TimezoneInfo::None);
                }
                self.skip_time_literal_once = true;
                let converted = match target_precision {
                    Some(precision) => function_call_args(
                        "spark_time_microsecond",
                        vec![
                            original,
                            Expr::Value(Value::Number(precision.to_string(), false).into()),
                        ],
                    ),
                    None => function_call("spark_time_microsecond", original),
                };
                *expression = mark_explicit_time_cast(converted);
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        if let Expr::TypedString(literal) = expression {
            if self.skip_time_literal_once {
                self.skip_time_literal_once = false;
                return ControlFlow::Continue(());
            }
            if matches!(literal.data_type, DataType::Time(None, TimezoneInfo::None)) {
                let original = expression.clone();
                self.skip_time_literal_once = true;
                *expression = function_call("spark_time_microsecond", original);
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        if let Expr::Function(function) = expression {
            let name = function.name.to_string().to_ascii_lowercase();
            if self.skip_function_once.as_deref() == Some(name.as_str()) {
                self.skip_function_once = None;
                return ControlFlow::Continue(());
            }
            // Spark spells the timestampadd/timestampdiff unit as a bare
            // keyword (`timestampadd(DAY, 1, ts)`); DataFusion would read it
            // as a column. Rewrite it to a string literal.
            // `datediff(DAY, a, b)` / `dateadd(DAY, 1, ts)`: Spark's
            // timestampdiff / timestampadd.
            let three_argument_alias = matches!(
                name.as_str(),
                "datediff" | "date_diff" | "dateadd" | "date_add"
            );
            if three_argument_alias
                || matches!(
                    name.as_str(),
                    "timestampadd" | "timestamp_add" | "timestampdiff" | "timestamp_diff"
                )
            {
                if let FunctionArguments::List(arguments) = &mut function.args {
                    if arguments.args.len() == 3 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) =
                            &mut arguments.args[0]
                        {
                            let unit = match argument {
                                Expr::Identifier(ident) => Some(ident.value.clone()),
                                Expr::CompoundIdentifier(parts) if parts.len() == 1 => {
                                    Some(parts[0].value.clone())
                                }
                                _ => None,
                            };
                            if let Some(unit) = unit {
                                let normalized =
                                    unit.trim().trim_end_matches('S').to_ascii_uppercase();
                                if matches!(
                                    normalized.as_str(),
                                    "YEAR"
                                        | "QUARTER"
                                        | "MONTH"
                                        | "WEEK"
                                        | "DAY"
                                        | "HOUR"
                                        | "MINUTE"
                                        | "SECOND"
                                        | "MILLISECOND"
                                        | "MICROSECOND"
                                        | "NANOSECOND"
                                ) {
                                    *argument = Expr::Value(
                                        Value::SingleQuotedString(normalized).with_empty_span(),
                                    );
                                    self.changed = true;
                                    if three_argument_alias {
                                        let target = if name.ends_with("diff") {
                                            "timestampdiff"
                                        } else {
                                            "timestampadd"
                                        };
                                        function.name = sqlparser::ast::ObjectName::from(vec![
                                            sqlparser::ast::Ident::new(target),
                                        ]);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if matches!(name.as_str(), "to_time" | "try_to_time" | "time_trunc") {
                let original = expression.clone();
                self.skip_function_once = Some(name.clone());
                let mut wrapped_args = vec![original.clone()];
                if name == "try_to_time" {
                    if let Expr::Function(original_call) = &original {
                        if let FunctionArguments::List(arguments) = &original_call.args {
                            let values = arguments
                                .args
                                .iter()
                                .filter_map(|argument| match argument {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) => {
                                        Some(value.clone())
                                    }
                                    _ => None,
                                })
                                .collect::<Vec<_>>();
                            if values.len() == 2 {
                                wrapped_args.extend(values);
                            }
                        }
                    }
                }
                *expression = function_call_args("spark_time_microsecond", wrapped_args);
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        let replacement = {
            let Expr::Function(function) = expression else {
                return ControlFlow::Continue(());
            };
            let name = function.name.to_string().to_ascii_lowercase();
            let FunctionArguments::List(arguments) = &function.args else {
                return ControlFlow::Continue(());
            };
            if arguments.args.len() != 1 {
                return ControlFlow::Continue(());
            }
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) = &arguments.args[0] else {
                return ControlFlow::Continue(());
            };
            let target = match name.as_str() {
                "date" => Some((DataType::Date, true)),
                "timestamp" => Some((DataType::Timestamp(None, TimezoneInfo::None), true)),
                "monthname" if is_string_literal(argument) => Some((DataType::Date, false)),
                _ => None,
            };
            target.map(|(data_type, replace_function)| {
                (data_type, argument.clone(), replace_function)
            })
        };
        if let Some((data_type, original, replace_function)) = replacement {
            let cast = Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(original),
                data_type,
                format: None,
            };
            if replace_function {
                *expression = cast;
            } else if let Expr::Function(function) = expression {
                if let FunctionArguments::List(arguments) = &mut function.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) =
                        &mut arguments.args[0]
                    {
                        *argument = cast;
                    }
                }
            }
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

fn function_call(name: &str, expression: Expr) -> Expr {
    function_call_args(name, vec![expression])
}

pub(crate) fn mark_explicit_time_cast(expression: Expr) -> Expr {
    function_call_args(
        "spark_explicit_time_cast",
        vec![expression, Expr::Value(Value::Boolean(true).into())],
    )
}

fn function_call_args(name: &str, expressions: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: expressions
                .into_iter()
                .map(|expression| FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn is_string_literal(expression: &Expr) -> bool {
    match expression {
        Expr::Value(value) => matches!(
            &value.value,
            sqlparser::ast::Value::SingleQuotedString(_)
                | sqlparser::ast::Value::DoubleQuotedString(_)
                | sqlparser::ast::Value::NationalStringLiteral(_)
        ),
        Expr::Nested(expression) => is_string_literal(expression),
        _ => false,
    }
}
