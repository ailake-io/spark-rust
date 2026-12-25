//! Spark's `v:a.b[0]` variant path extraction: `variant_get(v, '$.a.b[0]')`
//! aliased with the path's last key (`b`), as Spark names it.

use std::ops::ControlFlow;

use sqlparser::ast::{
    CastKind, Expr, Ident, JsonPathElem, SelectItem, Value, VisitMut, VisitorMut,
};

fn path_text(path: &[JsonPathElem]) -> Option<(String, Option<String>)> {
    let mut text = String::from("$");
    let mut key = None;
    for element in path {
        match element {
            JsonPathElem::Dot { key: k, .. } => {
                text.push('.');
                text.push_str(k);
                key = Some(k.clone());
            }
            JsonPathElem::Bracket { key: k } | JsonPathElem::ColonBracket { key: k } => match k {
                Expr::Value(v) => match &v.value {
                    Value::Number(n, _) => text.push_str(&format!("[{n}]")),
                    Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                        text.push_str(&format!("['{}']", s.replace('\'', "\\'")));
                        key = Some(s.clone());
                    }
                    _ => return None,
                },
                _ => return None,
            },
        }
    }
    Some((text, key))
}

/// `variant_get(value, 'path')` of a `JsonAccess`, with its alias key.
fn variant_get(expr: &Expr) -> Option<(Expr, Option<String>)> {
    let Expr::JsonAccess { value, path } = expr else {
        return None;
    };
    let (text, key) = path_text(&path.path)?;
    let call = crate::spark_dialect::call(
        "variant_get",
        vec![(**value).clone(), Expr::value(Value::SingleQuotedString(text))],
    );
    Some((call, key))
}

fn strip_casts(mut expr: &Expr) -> &Expr {
    loop {
        match expr {
            Expr::Cast { kind: CastKind::Cast | CastKind::DoubleColon, expr: inner, .. } => expr = inner,
            Expr::Nested(inner) => expr = inner,
            _ => return expr,
        }
    }
}

struct Calls(Vec<(Expr, Option<String>)>);
impl VisitorMut for Calls {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Some((call, key)) = variant_get(expr) {
            self.0.push((call.clone(), key));
            *expr = call;
        }
        ControlFlow::Continue(())
    }
}

fn name_of(expr: &Expr, zone: Option<&str>) -> Option<String> {
    let named = crate::spark_names::name_select_items_in_zone(&format!("SELECT {expr}"), zone)?;
    let statements = crate::spark_names::parse_spark_sql(&named)?;
    let sqlparser::ast::Statement::Query(query) = statements.first()? else {
        return None;
    };
    let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    match select.projection.first()? {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        _ => None,
    }
}

pub(crate) fn rewrite_variant_colon(sql: &str, zone: Option<&str>) -> Option<String> {
    if !sql.contains(':') {
        return None;
    }
    struct Rewrite<'a>(bool, Option<&'a str>);
    impl VisitorMut for Rewrite<'_> {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                let SelectItem::UnnamedExpr(expr) = item else { continue };
                let top = variant_get(strip_casts(expr)).map(|(_, key)| key);
                let mut rewritten = expr.clone();
                let mut calls = Calls(Vec::new());
                let _ = VisitMut::visit(&mut rewritten, &mut calls);
                if calls.0.is_empty() {
                    continue;
                }
                self.0 = true;
                let alias = match top {
                    Some(key) => key,
                    // Spark's name keeps each extraction's alias (`... AS b`).
                    None => name_of(&rewritten, self.1).map(|mut name| {
                        for (call, key) in &calls.0 {
                            if let (Some(key), Some(call_name)) = (key, name_of(call, self.1)) {
                                name = name.replacen(&call_name, &format!("{call_name} AS {key}"), 1);
                            }
                        }
                        name
                    }),
                };
                *item = match alias {
                    Some(alias) => SelectItem::ExprWithAlias { expr: rewritten, alias: Ident::with_quote('`', alias) },
                    None => SelectItem::UnnamedExpr(rewritten),
                };
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Some((call, _)) = variant_get(expr) {
                *expr = call;
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    let mut rewrite = Rewrite(false, zone);
    let _ = VisitMut::visit(&mut statements, &mut rewrite);
    rewrite.0.then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))
}

#[cfg(test)]
mod tests {
    #[test]
    fn colon_paths_become_variant_get() {
        let out = super::rewrite_variant_colon("SELECT v:a.b, v:a[1]::int, v:[0] FROM t", None).unwrap();
        assert!(out.contains("variant_get`(v, '$.a.b') AS `b`"), "{out}");
        assert!(out.contains("AS `a`"), "{out}");
        assert!(out.contains("variant_get`(v, '$[0]') FROM"), "{out}");
        assert!(super::rewrite_variant_colon("SELECT 1", None).is_none());
    }
}
