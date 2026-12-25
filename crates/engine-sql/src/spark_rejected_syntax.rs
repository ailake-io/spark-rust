//! Syntax Spark's grammar rejects but sqlparser accepts: `x = ANY (SELECT
//! ...)`, `UNION BY NAME` and `TABLESAMPLE` on a table-valued function.

use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

fn syntax_error(token: &TokenWithSpan, text: &str) -> String {
    format!(
        "[PARSE_SYNTAX_ERROR] Syntax error at or near '{text}'. SQLSTATE: 42601 (line {}, pos {})",
        token.span.start.line,
        token.span.start.column.saturating_sub(1)
    )
}

fn keyword(token: &Token) -> Option<Keyword> {
    match token {
        Token::Word(word) if word.quote_style.is_none() => Some(word.keyword),
        _ => None,
    }
}

/// Spark's `PARSE_SYNTAX_ERROR` for `sql`, if its grammar rejects it.
pub fn spark_rejected_syntax(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !(lower.contains("any") || lower.contains("some") || lower.contains("all")
        || lower.contains("by name") || lower.contains("tablesample"))
    {
        return None;
    }
    let tokens: Vec<TokenWithSpan> = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    for (i, token) in tokens.iter().enumerate() {
        let previous = i.checked_sub(1).map(|p| &tokens[p].token);
        match keyword(&token.token) {
            Some(Keyword::ANY | Keyword::SOME | Keyword::ALL)
                if matches!(
                    previous,
                    Some(Token::Eq | Token::Neq | Token::Lt | Token::Gt | Token::LtEq | Token::GtEq)
                ) && matches!(tokens.get(i + 1).map(|t| &t.token), Some(Token::LParen))
                    && tokens
                        .get(i + 2)
                        .and_then(|t| keyword(&t.token))
                        .is_some_and(|k| matches!(k, Keyword::SELECT | Keyword::WITH)) =>
            {
                return Some(syntax_error(&tokens[i + 1], "("));
            }
            Some(Keyword::UNION | Keyword::EXCEPT | Keyword::INTERSECT | Keyword::MINUS) => {
                let mut next = i + 1;
                if tokens
                    .get(next)
                    .and_then(|t| keyword(&t.token))
                    .is_some_and(|k| matches!(k, Keyword::ALL | Keyword::DISTINCT))
                {
                    next += 1;
                }
                if tokens.get(next).and_then(|t| keyword(&t.token)) == Some(Keyword::BY)
                    && tokens.get(next + 1).and_then(|t| keyword(&t.token)) == Some(Keyword::NAME)
                {
                    let text = match &tokens[next].token {
                        Token::Word(word) => word.value.clone(),
                        other => other.to_string(),
                    };
                    return Some(syntax_error(&tokens[next], &text));
                }
            }
            Some(Keyword::TABLESAMPLE) if matches!(previous, Some(Token::RParen)) => {
                // The `(` matching the `)`: a function table when a name precedes it.
                let mut depth = 0;
                let mut open = None;
                for j in (0..i).rev() {
                    match tokens[j].token {
                        Token::RParen => depth += 1,
                        Token::LParen => {
                            depth -= 1;
                            if depth == 0 {
                                open = Some(j);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                let function = open
                    .and_then(|j| j.checked_sub(1))
                    .map(|j| &tokens[j].token)
                    .is_some_and(|t| match t {
                        Token::Word(word) => !matches!(
                            word.keyword,
                            Keyword::FROM | Keyword::JOIN | Keyword::LATERAL | Keyword::TABLE
                        ),
                        _ => false,
                    });
                if function && matches!(tokens.get(i + 1).map(|t| &t.token), Some(Token::LParen)) {
                    return Some(syntax_error(&tokens[i + 1], "("));
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::spark_rejected_syntax as check;

    #[test]
    fn rejects_what_spark_grammar_rejects() {
        assert!(check("select * from t where a = any (select a from t)").unwrap().contains("'('. SQLSTATE: 42601 (line 1, pos 30)"));
        assert!(check("select a from t union by name select a from t").unwrap().contains("'by'. SQLSTATE: 42601 (line 1, pos 22)"));
        assert!(check("select * from range(3) tablesample (2 rows)").unwrap().contains("(line 1, pos 35)"));
        assert!(check("select * from t tablesample (2 rows)").is_none());
        assert!(check("select * from (select 1) tablesample (50 percent)").is_none());
        assert!(check("select k from t where k like any ('1%')").is_none());
        assert!(check("select any(b) from t union all select 1").is_none());
    }
}
