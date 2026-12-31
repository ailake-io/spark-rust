//! SQL rewrite for Spark's `variant_explode` table functions.

/// Rewrites `LATERAL variant_explode[_outer](<expr>) [AS] [alias] [(c1, c2, c3)]`
/// into `LATERAL (SELECT pos [AS c1], key [AS c2], value [AS c3] FROM variant_explode[_outer](<expr>)) [AS alias]`
/// so `sqlparser` and `spark_lateral` can plan correlated `variant_explode` over columns.
pub(crate) fn rewrite_lateral_variant_explode(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("lateral") || !lower.contains("variant_explode") {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let mut i = 0;
    let mut changed = false;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;

    let is_ident_char = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            out.push(b as char);
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            out.push(b as char);
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if in_backtick {
            out.push(b as char);
            if b == b'`' {
                in_backtick = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            out.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            out.push('"');
            i += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            out.push('`');
            i += 1;
            continue;
        }

        let boundary_before = i == 0 || !is_ident_char(bytes[i - 1]);
        if boundary_before
            && lower[i..].starts_with("lateral")
            && (i + 7 >= bytes.len() || !is_ident_char(bytes[i + 7]))
        {
            let mut j = i + 7;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            let fn_name = if lower[j..].starts_with("variant_explode_outer")
                && (j + 21 >= bytes.len() || !is_ident_char(bytes[j + 21]))
            {
                Some(("variant_explode_outer", j + 21))
            } else if lower[j..].starts_with("variant_explode")
                && (j + 15 >= bytes.len() || !is_ident_char(bytes[j + 15]))
            {
                Some(("variant_explode", j + 15))
            } else {
                None
            };
            if let Some((fname, mut k)) = fn_name {
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k < bytes.len() && bytes[k] == b'(' {
                    // Find matching ')' for the function call arguments.
                    let arg_start = k + 1;
                    let mut depth = 1usize;
                    let mut p = arg_start;
                    let mut s_q = false;
                    let mut bt = false;
                    while p < bytes.len() && depth > 0 {
                        let ch = bytes[p];
                        if s_q {
                            if ch == b'\'' {
                                if p + 1 < bytes.len() && bytes[p + 1] == b'\'' {
                                    p += 2;
                                    continue;
                                }
                                s_q = false;
                            }
                        } else if bt {
                            if ch == b'`' {
                                bt = false;
                            }
                        } else if ch == b'\'' {
                            s_q = true;
                        } else if ch == b'`' {
                            bt = true;
                        } else if ch == b'(' {
                            depth += 1;
                        } else if ch == b')' {
                            depth -= 1;
                        }
                        p += 1;
                    }
                    if depth == 0 {
                        let arg_text = sql[arg_start..p - 1].trim();
                        let mut rest = p;
                        while rest < bytes.len() && bytes[rest].is_ascii_whitespace() {
                            rest += 1;
                        }
                        // Optional `AS`
                        let had_as = if lower[rest..].starts_with("as")
                            && (rest + 2 >= bytes.len() || !is_ident_char(bytes[rest + 2]))
                        {
                            rest += 2;
                            while rest < bytes.len() && bytes[rest].is_ascii_whitespace() {
                                rest += 1;
                            }
                            true
                        } else {
                            false
                        };
                        // Optional table alias (stop if keyword like WHERE/ORDER/GROUP/LIMIT/JOIN/ON/HAVING/UNION)
                        let mut table_alias: Option<String> = None;
                        let alias_start = rest;
                        if rest < bytes.len() && (bytes[rest] == b'`' || bytes[rest].is_ascii_alphabetic() || bytes[rest] == b'_') {
                            let mut a_end = rest;
                            if bytes[a_end] == b'`' {
                                a_end += 1;
                                while a_end < bytes.len() && bytes[a_end] != b'`' {
                                    a_end += 1;
                                }
                                if a_end < bytes.len() {
                                    a_end += 1;
                                }
                            } else {
                                while a_end < bytes.len() && is_ident_char(bytes[a_end]) {
                                    a_end += 1;
                                }
                            }
                            let word = &sql[alias_start..a_end];
                            let w_lower = word.to_ascii_lowercase();
                            let is_kw = matches!(
                                w_lower.as_str(),
                                "where"
                                    | "order"
                                    | "group"
                                    | "limit"
                                    | "having"
                                    | "join"
                                    | "left"
                                    | "right"
                                    | "inner"
                                    | "outer"
                                    | "cross"
                                    | "full"
                                    | "on"
                                    | "union"
                                    | "except"
                                    | "intersect"
                                    | "lateral"
                            );
                            if !is_kw || had_as {
                                table_alias = Some(word.to_owned());
                                rest = a_end;
                                while rest < bytes.len() && bytes[rest].is_ascii_whitespace() {
                                    rest += 1;
                                }
                            }
                        }
                        // Optional column alias list `(c1, c2, c3)`
                        let mut col_aliases: Vec<String> = Vec::new();
                        if rest < bytes.len() && bytes[rest] == b'(' {
                            let c_start = rest + 1;
                            let mut c_end = c_start;
                            while c_end < bytes.len() && bytes[c_end] != b')' {
                                c_end += 1;
                            }
                            if c_end < bytes.len() && bytes[c_end] == b')' {
                                col_aliases = sql[c_start..c_end]
                                    .split(',')
                                    .map(|s| s.trim().to_owned())
                                    .filter(|s| !s.is_empty())
                                    .collect();
                                rest = c_end + 1;
                            }
                        }
                        let defaults = ["pos", "key", "value"];
                        let select_cols: Vec<String> = defaults
                            .iter()
                            .enumerate()
                            .map(|(idx, def)| match col_aliases.get(idx) {
                                Some(alias) => format!("{def} AS {alias}"),
                                None => (*def).to_owned(),
                            })
                            .collect();
                        let alias_suffix = match table_alias {
                            Some(alias) => format!(" AS {alias}"),
                            None => String::new(),
                        };
                        out.push_str(&format!(
                            "LATERAL (SELECT {} FROM {fname}({arg_text})){alias_suffix}",
                            select_cols.join(", ")
                        ));
                        changed = true;
                        i = rest;
                        continue;
                    }
                }
            }
        }
        out.push(b as char);
        i += 1;
    }
    changed.then_some(out)
}

/// Drops Spark's `input =>` named argument from `variant_explode[_outer]`
/// table functions, which DataFusion's table-function planner rejects.
pub(crate) fn rewrite_variant_explode_args(sql: &str) -> Option<String> {
    use sqlparser::ast::{FunctionArg, ObjectNamePart, TableFactor, VisitMut, VisitorMut};
    use std::ops::ControlFlow;

    if !sql.to_ascii_lowercase().contains("variant_explode") {
        return None;
    }
    struct Rewriter(bool);
    impl VisitorMut for Rewriter {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            let TableFactor::Table {
                name,
                args: Some(args),
                ..
            } = factor
            else {
                return ControlFlow::Continue(());
            };
            let is_explode = matches!(name.0.last(), Some(ObjectNamePart::Identifier(id))
                if id.value.eq_ignore_ascii_case("variant_explode")
                    || id.value.eq_ignore_ascii_case("variant_explode_outer"));
            if !is_explode {
                return ControlFlow::Continue(());
            }
            for arg in &mut args.args {
                if let FunctionArg::Named {
                    name, arg: value, ..
                } = arg
                {
                    if name.value.eq_ignore_ascii_case("input") {
                        *arg = FunctionArg::Unnamed(value.clone());
                        self.0 = true;
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = Rewriter(false);
    let _ = statements.visit(&mut rewriter);
    rewriter.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// Rewrites `CAST(x AS VARIANT)` / `TRY_CAST(x AS VARIANT)`, which DataFusion
/// cannot plan, into the internal `spark_cast_to_variant(x)`.
pub(crate) fn rewrite_variant_casts(sql: &str) -> Option<String> {
    use sqlparser::ast::{
        DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
        FunctionArguments, Ident, ObjectName, ObjectNamePart, VisitMut, VisitorMut,
    };
    use std::ops::ControlFlow;

    if !sql.to_ascii_lowercase().contains("variant") {
        return None;
    }
    struct Rewriter(bool);
    impl VisitorMut for Rewriter {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Cast {
                expr: inner,
                data_type: DataType::Custom(name, modifiers),
                ..
            } = expr
            else {
                return ControlFlow::Continue(());
            };
            let is_variant = modifiers.is_empty()
                && matches!(name.0.as_slice(), [ObjectNamePart::Identifier(id)]
                    if id.value.eq_ignore_ascii_case("variant"));
            if !is_variant {
                return ControlFlow::Continue(());
            }
            *expr = Expr::Function(Function {
                name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
                    "spark_cast_to_variant",
                ))]),
                uses_odbc_syntax: false,
                parameters: FunctionArguments::None,
                args: FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(
                        inner.as_ref().clone(),
                    ))],
                    clauses: vec![],
                }),
                filter: None,
                null_treatment: None,
                over: None,
                within_group: vec![],
            });
            self.0 = true;
            ControlFlow::Continue(())
        }
    }
    let mut statements =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = Rewriter(false);
    let _ = statements.visit(&mut rewriter);
    rewriter.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}
