//! Spark SQL `LIKE` matching with arbitrary single-character escape markers.

use datafusion::arrow::array::{Array, BooleanBuilder, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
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
            let mut escape_chars = escape.value(row).chars();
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
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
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
}
