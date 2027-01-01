//! Spark accepts `FROM VALUES 1, 2 AS t(c)` (one row per bare expression);
//! DataFusion only parses parenthesised rows, so wrap each bare row.

use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, Tokenizer};

/// Keywords that end a bare `VALUES` list at nesting depth zero.
const END: &[Keyword] = &[
    Keyword::AS,
    Keyword::WHERE,
    Keyword::GROUP,
    Keyword::ORDER,
    Keyword::LIMIT,
    Keyword::UNION,
    Keyword::EXCEPT,
    Keyword::INTERSECT,
    Keyword::JOIN,
    Keyword::LEFT,
    Keyword::RIGHT,
    Keyword::INNER,
    Keyword::CROSS,
    Keyword::FULL,
    Keyword::HAVING,
    Keyword::WINDOW,
    Keyword::PIVOT,
    Keyword::UNPIVOT,
];

pub(crate) fn rewrite_bare_values(sql: &str) -> Option<String> {
    if !sql.to_ascii_uppercase().contains("VALUES") {
        return None;
    }
    let tokens = Tokenizer::new(&crate::spark_dialect::SparkDialect, sql)
        .tokenize()
        .ok()?;
    let significant = |from: usize, step: isize| -> Option<usize> {
        let mut index = from as isize + step;
        while index >= 0 && (index as usize) < tokens.len() {
            if !matches!(tokens[index as usize], Token::Whitespace(_)) {
                return Some(index as usize);
            }
            index += step;
        }
        None
    };
    let is_word = |index: Option<usize>, keyword: Keyword| matches!(index.map(|i| &tokens[i]), Some(Token::Word(w)) if w.keyword == keyword);
    let mut out = Vec::with_capacity(tokens.len() + 8);
    let mut changed = false;
    let mut index = 0;
    while index < tokens.len() {
        out.push(tokens[index].to_string());
        let starts_bare_list = is_word(Some(index), Keyword::VALUES)
            && is_word(significant(index, -1), Keyword::FROM)
            && significant(index, 1).is_some_and(|next| tokens[next] != Token::LParen);
        if !starts_bare_list {
            index += 1;
            continue;
        }
        // Collect the rows up to the first depth-zero terminator.
        let mut depth = 0_i32;
        let mut row = String::new();
        let mut rows = Vec::new();
        index += 1;
        while index < tokens.len() {
            let token = &tokens[index];
            match token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen | Token::RBracket if depth == 0 => break,
                Token::RParen | Token::RBracket => depth -= 1,
                Token::Comma if depth == 0 => {
                    rows.push(std::mem::take(&mut row));
                    index += 1;
                    continue;
                }
                Token::SemiColon => break,
                // Table alias without AS (`... 'd' tab(expr)`): a bare
                // identifier right after a complete row, followed by a column
                // list, a separator, the enclosing `)` or a clause keyword.
                Token::Word(w)
                    if depth == 0
                        && w.keyword == Keyword::NoKeyword
                        && !row.trim().is_empty()
                        && significant(index, 1).is_some_and(|next| {
                            matches!(
                                &tokens[next],
                                Token::LParen
                                    | Token::Comma
                                    | Token::RParen
                                    | Token::SemiColon
                            ) || matches!(&tokens[next], Token::Word(nw) if END.contains(&nw.keyword))
                        }) =>
                {
                    break;
                }
                Token::Word(w) if depth == 0 && END.contains(&w.keyword) => break,
                _ => {}
            }
            row.push_str(&token.to_string());
            index += 1;
        }
        let trailing = row.len() - row.trim_end().len();
        let tail = row[row.len() - trailing..].to_owned();
        rows.push(row.trim_end().to_owned());
        out.push(format!(
            " {}{tail}",
            rows.iter()
                .map(|row| format!("({})", row.trim()))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        changed = true;
    }
    changed.then(|| out.concat())
}

/// Wraps `FROM VALUES (...), (...)` in parentheses as `FROM (VALUES (...), (...))`
/// when `PIVOT` or `UNPIVOT` appears in the query, because sqlparser only
/// attaches trailing `PIVOT`/`UNPIVOT` clauses to a parenthesised derived table.
pub(crate) fn parenthesize_values_for_pivot(sql: &str) -> Option<String> {
    let upper = sql.to_ascii_uppercase();
    if !upper.contains("VALUES") || (!upper.contains("PIVOT") && !upper.contains("UNPIVOT")) {
        return None;
    }
    let bare_fixed = rewrite_bare_values(sql);
    let sql = bare_fixed.as_deref().unwrap_or(sql);
    let tokens = Tokenizer::new(&crate::spark_dialect::SparkDialect, sql)
        .tokenize()
        .ok()?;
    let significant = |from: usize, step: isize| -> Option<usize> {
        let mut index = from as isize + step;
        while index >= 0 && (index as usize) < tokens.len() {
            if !matches!(tokens[index as usize], Token::Whitespace(_)) {
                return Some(index as usize);
            }
            index += step;
        }
        None
    };
    let is_word = |index: Option<usize>, keyword: Keyword| {
        matches!(index.map(|i| &tokens[i]), Some(Token::Word(w)) if w.keyword == keyword)
    };
    let mut out = Vec::with_capacity(tokens.len() + 4);
    let mut changed = bare_fixed.is_some();
    let mut index = 0;
    while index < tokens.len() {
        let starts_values = is_word(Some(index), Keyword::VALUES)
            && (is_word(significant(index, -1), Keyword::FROM)
                || is_word(significant(index, -1), Keyword::JOIN))
            && significant(index, 1).is_some_and(|next| tokens[next] == Token::LParen);
        if !starts_values {
            out.push(tokens[index].to_string());
            index += 1;
            continue;
        }
        // Scan one or more parenthesised tuples `( ... ) [, ( ... )]*`.
        let mut cursor = significant(index, 1).unwrap();
        let mut last_rparen = None;
        loop {
            if tokens.get(cursor) != Some(&Token::LParen) {
                break;
            }
            let mut depth = 0_i32;
            let mut end = None;
            let mut pos = cursor;
            while pos < tokens.len() {
                match tokens[pos] {
                    Token::LParen => depth += 1,
                    Token::RParen => {
                        depth -= 1;
                        if depth == 0 {
                            end = Some(pos);
                            break;
                        }
                    }
                    _ => {}
                }
                pos += 1;
            }
            let Some(rparen) = end else {
                last_rparen = None;
                break;
            };
            last_rparen = Some(rparen);
            match significant(rparen, 1) {
                Some(comma) if tokens[comma] == Token::Comma => {
                    if let Some(next_tuple) = significant(comma, 1) {
                        if tokens[next_tuple] == Token::LParen {
                            cursor = next_tuple;
                            continue;
                        }
                    }
                    break;
                }
                _ => break,
            }
        }
        if let Some(rparen) = last_rparen {
            out.push("(".to_owned());
            for tok in &tokens[index..=rparen] {
                out.push(tok.to_string());
            }
            out.push(")".to_owned());
            index = rparen + 1;
            changed = true;
        } else {
            out.push(tokens[index].to_string());
            index += 1;
        }
    }
    changed.then(|| out.concat())
}

/// Spark names inline table columns `col1`, `col2`, ... (DataFusion:
/// `column1`): `FROM VALUES ...` without column aliases gets them, and a
/// query (or INSERT source) that is only `VALUES ...` selects from them.
pub(crate) fn name_inline_columns(sql: &str) -> Option<String> {
    use sqlparser::ast::{
        Ident, Query, SetExpr, Statement, TableAlias, TableAliasColumnDef, TableFactor, VisitMut,
        VisitorMut,
    };
    use std::ops::ControlFlow;

    const UNNAMED: &str = "__spark_inline_table";
    /// Width of rows that all have the same number of values.
    fn width(set: &SetExpr) -> Option<usize> {
        let SetExpr::Values(values) = set else {
            return None;
        };
        let width = values.rows.first()?.content.len();
        (width > 0 && values.rows.iter().all(|row| row.content.len() == width)).then_some(width)
    }
    fn columns(width: usize) -> Vec<TableAliasColumnDef> {
        (1..=width)
            .map(|index| TableAliasColumnDef {
                name: Ident::new(format!("col{index}")),
                data_type: None,
            })
            .collect()
    }
    struct Namer(bool);
    impl VisitorMut for Namer {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Derived {
                subquery, alias, ..
            } = factor
            {
                let unnamed = alias.as_ref().is_none_or(|alias| alias.columns.is_empty());
                if let (true, Some(width)) = (unnamed, width(&subquery.body)) {
                    let name = alias
                        .as_ref()
                        .map_or_else(|| Ident::new(UNNAMED), |alias| alias.name.clone());
                    *alias = Some(TableAlias {
                        explicit: true,
                        name,
                        columns: columns(width),
                        at: None,
                    });
                    self.0 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    if !sql.to_ascii_uppercase().contains("VALUES") {
        return None;
    }
    let mut statements = crate::parse_spark_sql(sql)?;
    let mut namer = Namer(false);
    let _ = statements.visit(&mut namer);
    for statement in &mut statements {
        let query: Option<&mut Query> = match statement {
            Statement::Query(query) => Some(query.as_mut()),
            Statement::Insert(insert) => insert.source.as_deref_mut(),
            _ => None,
        };
        let Some(query) = query else { continue };
        let Some(width) = width(&query.body) else {
            continue;
        };
        let names = (1..=width)
            .map(|index| format!("col{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let select = format!("SELECT * FROM ({}) AS {UNNAMED}({names})", query.body);
        let Some(Statement::Query(select)) = crate::parse_spark_sql(&select)?.pop() else {
            continue;
        };
        query.body = select.body;
        namer.0 = true;
    }
    namer.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[cfg(test)]
mod tests {
    use super::{name_inline_columns, rewrite_bare_values};

    #[test]
    fn names_inline_columns_like_spark() {
        assert_eq!(
            name_inline_columns("SELECT * FROM VALUES (1, 2) t").as_deref(),
            Some("SELECT * FROM (VALUES (1, 2)) AS t (col1, col2)")
        );
        assert_eq!(name_inline_columns("SELECT * FROM VALUES (1) t(a)"), None);
        assert_eq!(
            name_inline_columns("VALUES (1, 2)").as_deref(),
            Some("SELECT * FROM (VALUES (1, 2)) AS __spark_inline_table (col1, col2)")
        );
    }

    #[test]
    fn wraps_bare_rows() {
        assert_eq!(
            rewrite_bare_values("SELECT * FROM VALUES 'a', 'b', f(1, 2) AS tab(expr)").as_deref(),
            Some("SELECT * FROM VALUES ('a'), ('b'), (f(1, 2)) AS tab(expr)")
        );
        assert_eq!(
            rewrite_bare_values("SELECT * FROM VALUES (1), (2) t(a)"),
            None
        );
        assert_eq!(
            rewrite_bare_values(
                "SELECT approx_top_k_estimate(approx_top_k_accumulate(expr), 2) \
                 FROM VALUES 'a', 'b', 'c' tab(expr)"
            )
            .as_deref(),
            Some(
                "SELECT approx_top_k_estimate(approx_top_k_accumulate(expr), 2) \
                 FROM VALUES ('a'), ('b'), ('c') tab(expr)"
            )
        );
    }
}
