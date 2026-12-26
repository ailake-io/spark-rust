//! `CREATE [OR REPLACE] [GLOBAL] TEMPORARY VIEW v [(columns)] USING provider
//! [OPTIONS (key value, ...)]`: Spark's data source temp view, read through
//! the same path as `spark.read.format(provider).options(...).load()`.

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use crate::{ConnectError, ConnectSession, proto};

#[derive(Debug, PartialEq)]
pub(crate) struct TempViewUsing {
    pub replace: bool,
    pub global: bool,
    pub name: String,
    /// The written column list (`a INT, b STRING`), the read's schema.
    pub columns: Option<String>,
    pub provider: String,
    pub options: Vec<(String, String)>,
}

/// The statement's parts; `None` when `sql` is not a temp view over a data source.
pub(crate) fn parse(sql: &str) -> Option<TempViewUsing> {
    let tokens: Vec<TokenWithSpan> = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::EOF | Token::SemiColon))
        .collect();
    let word = |i: usize| match tokens.get(i).map(|t| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    let mut i = 0;
    if word(i) != "create" {
        return None;
    }
    i += 1;
    let replace = word(i) == "or" && word(i + 1) == "replace";
    if replace {
        i += 2;
    }
    let global = word(i) == "global";
    if global {
        i += 1;
    }
    if !matches!(word(i).as_str(), "temporary" | "temp") || word(i + 1) != "view" {
        return None;
    }
    i += 2;
    // The (possibly qualified, quoted) name runs up to `(` or USING.
    let mut name = String::new();
    while let Some(token) = tokens.get(i).map(|t| &t.token) {
        match token {
            Token::LParen => break,
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("using") => break,
            Token::Word(w) => name.push_str(&w.value),
            Token::Period => name.push('.'),
            _ => return None,
        }
        i += 1;
    }
    if name.is_empty() {
        return None;
    }
    let mut columns = None;
    if matches!(tokens.get(i).map(|t| &t.token), Some(Token::LParen)) {
        let close = matching_paren(&tokens, i)?;
        columns = Some(text_between(sql, &tokens[i], &tokens[close]));
        i = close + 1;
    }
    if word(i) != "using" {
        return None;
    }
    i += 1;
    let mut provider = String::new();
    while let Some(token) = tokens.get(i).map(|t| &t.token) {
        match token {
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("options") => break,
            Token::Word(w) => provider.push_str(&w.value),
            Token::Period => provider.push('.'),
            _ => return None,
        }
        i += 1;
    }
    let mut options = Vec::new();
    if word(i) == "options" {
        i += 1;
        if !matches!(tokens.get(i).map(|t| &t.token), Some(Token::LParen)) {
            return None;
        }
        let close = matching_paren(&tokens, i)?;
        i += 1;
        while i < close {
            // key: dotted identifiers or a string; then an optional `=`.
            let mut key = String::new();
            while i < close {
                match &tokens[i].token {
                    Token::Word(w) => key.push_str(&w.value),
                    Token::Period => key.push('.'),
                    Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) if key.is_empty() => {
                        key.push_str(s);
                        i += 1;
                        break;
                    }
                    _ => break,
                }
                i += 1;
                if !matches!(tokens.get(i).map(|t| &t.token), Some(Token::Period | Token::Word(_))) {
                    break;
                }
                if matches!(tokens.get(i).map(|t| &t.token), Some(Token::Word(_)))
                    && !matches!(tokens.get(i - 1).map(|t| &t.token), Some(Token::Period))
                {
                    break;
                }
            }
            if matches!(tokens.get(i).map(|t| &t.token), Some(Token::Eq)) {
                i += 1;
            }
            let value = match tokens.get(i).map(|t| &t.token) {
                Some(Token::SingleQuotedString(s) | Token::DoubleQuotedString(s)) => s.clone(),
                Some(Token::Number(n, _)) => n.clone(),
                Some(Token::Word(w)) if matches!(w.value.to_ascii_lowercase().as_str(), "true" | "false") => {
                    w.value.to_ascii_lowercase()
                }
                _ => return None,
            };
            i += 1;
            if key.is_empty() {
                return None;
            }
            options.push((key, value));
            if matches!(tokens.get(i).map(|t| &t.token), Some(Token::Comma)) {
                i += 1;
            }
        }
        i = close + 1;
    }
    if i != tokens.len() || provider.is_empty() {
        return None;
    }
    Some(TempViewUsing { replace, global, name, columns, provider, options })
}

fn matching_paren(tokens: &[TokenWithSpan], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (j, token) in tokens.iter().enumerate().skip(open) {
        match token.token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
    }
    None
}

/// The source text strictly between two tokens.
fn text_between(sql: &str, open: &TokenWithSpan, close: &TokenWithSpan) -> String {
    let start = crate::sql_commands::offset_of(sql, open.span.end);
    let end = crate::sql_commands::offset_of(sql, close.span.start);
    sql[start..end].trim().to_owned()
}

impl ConnectSession {
    /// Creates the temp view `view` over its data source.
    pub(crate) async fn create_temp_view_using(&self, view: TempViewUsing) -> Result<(), ConnectError> {
        let mut paths = Vec::new();
        let mut options = std::collections::HashMap::new();
        for (key, value) in view.options {
            if key.eq_ignore_ascii_case("path") {
                paths.push(value);
            } else {
                options.insert(key, value);
            }
        }
        let read = proto::Read {
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some(view.provider.to_ascii_lowercase()),
                schema: view.columns,
                options,
                paths,
                ..Default::default()
            })),
            ..Default::default()
        };
        let command = proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(proto::CreateDataFrameViewCommand {
                input: Some(proto::Relation { common: None, rel_type: Some(proto::relation::RelType::Read(read)) }),
                name: view.name,
                is_global: view.global,
                replace: view.replace,
            })),
        };
        Box::pin(self.execute_command(&command)).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_temp_views_over_sources() {
        let view = parse(
            "CREATE OR REPLACE TEMPORARY VIEW jv (a INT, b STRING) USING jdbc OPTIONS (url 'jdbc:x', dbtable = 'T1', fetchsize 10, spark.x.y 'z')",
        )
        .unwrap();
        assert!(view.replace && !view.global);
        assert_eq!(view.name, "jv");
        assert_eq!(view.columns.as_deref(), Some("a INT, b STRING"));
        assert_eq!(view.provider, "jdbc");
        assert_eq!(
            view.options,
            vec![
                ("url".into(), "jdbc:x".into()),
                ("dbtable".into(), "T1".into()),
                ("fetchsize".into(), "10".into()),
                ("spark.x.y".into(), "z".into()),
            ]
        );
        assert!(parse("CREATE TEMPORARY VIEW v AS SELECT 1").is_none());
        assert!(parse("CREATE GLOBAL TEMP VIEW g USING parquet OPTIONS (path '/p')").unwrap().global);
    }
}
