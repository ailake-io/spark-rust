//! Rewrites Spark's higher-order `exists(array, lambda)` spelling before the
//! SQL parser, which otherwise interprets every `EXISTS (` as a subquery.

use sqlparser::dialect::SparkSqlDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

/// Rewrite only unquoted `exists(` calls whose first argument is not a query.
/// Token spans keep strings, comments, and genuine EXISTS subqueries intact.
pub(crate) fn rewrite_exists_lambda(sql: &str) -> Option<String> {
    let mut tokenizer = Tokenizer::new(&SparkSqlDialect {}, sql);
    let tokens = tokenizer.tokenize_with_location().ok()?;
    let mut spans = Vec::new();

    for (index, token) in tokens.iter().enumerate() {
        let Token::Word(word) = &token.token else {
            continue;
        };
        if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case("exists") {
            continue;
        }
        let Some(open_index) = next_significant(&tokens, index + 1) else {
            continue;
        };
        if !matches!(tokens[open_index].token, Token::LParen) {
            continue;
        }
        let Some(mut first_index) = next_significant(&tokens, open_index + 1) else {
            continue;
        };
        // Some Spark SQL forms wrap the subquery body in extra parentheses.
        while matches!(tokens[first_index].token, Token::LParen) {
            let Some(nested_index) = next_significant(&tokens, first_index + 1) else {
                break;
            };
            first_index = nested_index;
        }
        if is_query_start(&tokens[first_index].token) {
            continue;
        }
        spans.push(token.span);
    }

    if spans.is_empty() {
        return None;
    }
    let mut result = sql.to_owned();
    for span in spans.into_iter().rev() {
        let start = byte_offset(sql, span.start)?;
        let end = byte_offset(sql, span.end)?;
        result.replace_range(start..end, "array_any_match");
    }
    Some(result)
}

fn next_significant(tokens: &[TokenWithSpan], mut index: usize) -> Option<usize> {
    while index < tokens.len() {
        if !matches!(tokens[index].token, Token::Whitespace(_)) {
            return Some(index);
        }
        index += 1;
    }
    None
}

fn is_query_start(token: &Token) -> bool {
    let Token::Word(word) = token else {
        return false;
    };
    word.value.eq_ignore_ascii_case("select")
        || word.value.eq_ignore_ascii_case("with")
        || word.value.eq_ignore_ascii_case("values")
        || word.value.eq_ignore_ascii_case("table")
}

fn byte_offset(sql: &str, location: Location) -> Option<usize> {
    let line = usize::try_from(location.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
    let mut lines = sql.split_inclusive('\n');
    let mut base = 0usize;
    for current in 0..=line {
        let text = lines.next()?;
        if current == line {
            let byte = text
                .char_indices()
                .nth(column)
                .map(|(i, _)| i)
                .or_else(|| (column == text.chars().count()).then_some(text.len()))?;
            let offset = base.checked_add(byte)?;
            return Some(offset);
        }
        base = base.checked_add(text.len())?;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::rewrite_exists_lambda;

    #[test]
    fn rewrites_function_without_touching_subqueries_strings_or_comments() {
        let sql = "SELECT exists(array(1), x -> x > 0), EXISTS (SELECT 1), 'exists(array(2), x -> true)' -- exists(array(3), x -> true)\n";
        assert_eq!(
            rewrite_exists_lambda(sql).as_deref(),
            Some(
                "SELECT array_any_match(array(1), x -> x > 0), EXISTS (SELECT 1), 'exists(array(2), x -> true)' -- exists(array(3), x -> true)\n"
            )
        );
    }

    #[test]
    fn leaves_quoted_identifiers_and_subqueries_unchanged() {
        for sql in [
            "SELECT EXISTS (SELECT 1)",
            "SELECT EXISTS ((SELECT 1))",
            "SELECT `exists`(array(1), x -> true)",
        ] {
            assert_eq!(rewrite_exists_lambda(sql), None);
        }
    }
}
