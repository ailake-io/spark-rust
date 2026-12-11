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

#[cfg(test)]
mod tests {
    use super::rewrite_bare_values;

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
