//! Spark SQL session variables (`DECLARE VARIABLE`, `SET VAR`,
//! `DROP TEMPORARY VARIABLE`) and `EXECUTE IMMEDIATE`.

use datafusion::common::ScalarValue;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Span, Token, Tokenizer};
use engine_sql::NativeQuery;

use crate::{ConnectError, ConnectSession};

fn error(message: String) -> ConnectError {
    ConnectError::UnsupportedPlan(message)
}

fn word(token: &Token) -> Option<String> {
    match token {
        Token::Word(word) if word.quote_style.is_none() => Some(word.value.to_ascii_lowercase()),
        _ => None,
    }
}

/// Tokens without whitespace and comments, with their spans.
fn tokens(sql: &str) -> Option<(Vec<Token>, Vec<Span>)> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location().ok()?;
    Some(
        tokens
            .into_iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::SemiColon | Token::EOF))
            .map(|t| (t.token, t.span))
            .unzip(),
    )
}

/// The statement's tokens and their source text.
struct Source<'a> {
    sql: &'a str,
    tokens: &'a [Token],
    spans: Vec<Span>,
}

impl Source<'_> {
    /// The original text of `part` (a subslice of the tokens): SQL is never
    /// rebuilt from tokens, whose rendering can differ from the source.
    fn text(&self, part: &[Token]) -> String {
        if part.is_empty() {
            return String::new();
        }
        let size = std::mem::size_of::<Token>().max(1);
        let first = (part.as_ptr() as usize - self.tokens.as_ptr() as usize) / size;
        let last = first + part.len() - 1;
        let start = crate::sql_commands::offset_of(self.sql, self.spans[first].start);
        let end = crate::sql_commands::offset_of(self.sql, self.spans[last].end);
        self.sql[start..end].to_owned()
    }
}

/// Splits `tokens` at depth-0 commas.
fn split_commas(tokens: &[Token]) -> Vec<&[Token]> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut start = 0;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen | Token::LBracket => depth += 1,
            Token::RParen | Token::RBracket => depth -= 1,
            Token::Comma if depth == 0 => {
                parts.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&tokens[start..]);
    parts
}

/// Index of the first depth-0 token matching `is`.
fn find_top(tokens: &[Token], is: impl Fn(&Token) -> bool) -> Option<usize> {
    let mut depth = 0i32;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen | Token::LBracket => depth += 1,
            Token::RParen | Token::RBracket => depth -= 1,
            _ if depth == 0 && is(token) => return Some(i),
            _ => {}
        }
    }
    None
}

/// A variable name (`v`, `session.v`, `system.session.v`), lowercase.
fn variable_name(tokens: &[Token]) -> Option<String> {
    let parts: Vec<String> = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Period))
        .map(|t| match t {
            Token::Word(word) => Some(word.value.clone()),
            _ => None,
        })
        .collect::<Option<_>>()?;
    let lower: Vec<String> = parts.iter().map(|p| p.to_ascii_lowercase()).collect();
    match lower.as_slice() {
        [name] => Some(name.clone()),
        [session, name] if session == "session" => Some(name.clone()),
        [system, session, name] if system == "system" && session == "session" => Some(name.clone()),
        _ => None,
    }
}

fn not_found(name: &str) -> ConnectError {
    error(format!(
        "[VARIABLE_NOT_FOUND] The variable `system`.`session`.`{name}` cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a schema and catalog, verify the current_schema() output, or qualify the name with the correct schema and catalog.\nTo tolerate the error on drop use DROP VARIABLE IF EXISTS. SQLSTATE: 42883"
    ))
}

impl ConnectSession {
    fn variables(&self) -> Vec<(String, ScalarValue)> {
        self.session_variables.lock().map(|v| v.clone()).unwrap_or_default()
    }

    fn set_variable(&self, name: &str, value: ScalarValue) {
        if let Ok(mut variables) = self.session_variables.lock() {
            match variables.iter_mut().find(|(n, _)| n == name) {
                Some(slot) => slot.1 = value,
                None => variables.push((name.to_owned(), value)),
            }
        }
    }

    /// Removes `name`, returning its value.
    pub(crate) fn take_variable(&self, name: &str) -> Option<ScalarValue> {
        let mut variables = self.session_variables.lock().ok()?;
        let index = variables.iter().position(|(n, _)| n == name)?;
        Some(variables.remove(index).1)
    }

    /// Sets `name` to `value`, or removes it for `None`.
    pub(crate) fn restore_variable(&self, name: &str, value: Option<ScalarValue>) {
        match value {
            Some(value) => self.set_variable(name, value),
            None => {
                self.take_variable(name);
            }
        }
    }

    /// The first value of `select`'s single row.
    pub(crate) async fn select_row_value(&self, select: &str) -> Result<Option<ScalarValue>, ConnectError> {
        Ok(self.select_row(select).await?.and_then(|row| row.into_iter().next()))
    }

    /// `query` with its session variable references replaced by values; a
    /// bare name that is a column of a relation the query reads stays the
    /// column, as Spark resolves it.
    pub(crate) async fn substitute_session_variables(&self, query: &str) -> Option<String> {
        let variables = self.variables();
        if variables.is_empty() {
            return None;
        }
        let lower = query.to_ascii_lowercase();
        let used: Vec<_> = variables
            .into_iter()
            .filter(|(name, _)| lower.contains(name.as_str()))
            .collect();
        if used.is_empty() {
            return None;
        }
        let mut columns = Vec::new();
        for relation in engine_sql::query_relations(query) {
            // A relation that itself needs a variable plans with none: no columns.
            if let Ok(planned) = self.sql.sql(&format!("SELECT * FROM {relation}")).await {
                columns.extend(planned.schema().fields().iter().map(|f| f.name().to_ascii_lowercase()));
            }
        }
        engine_sql::substitute_session_variables_over(
            query,
            &used,
            self.sql.session_time_zone().as_deref(),
            &columns,
        )
    }

    /// The single row of `select`'s values.
    async fn select_row(&self, select: &str) -> Result<Option<Vec<ScalarValue>>, ConnectError> {
        let batches = self.run_sql(select).await?.collect().await?;
        let mut row = None;
        for batch in batches {
            for index in 0..batch.num_rows() {
                if row.is_some() {
                    return Err(error(
                        "[ROW_SUBQUERY_TOO_MANY_ROWS] More than one row returned by a subquery used as a row. SQLSTATE: 21000".into(),
                    ));
                }
                row = Some(
                    batch
                        .columns()
                        .iter()
                        .map(|column| ScalarValue::try_from_array(column, index))
                        .collect::<Result<Vec<_>, _>>()?,
                );
            }
        }
        Ok(row)
    }

    /// `values` cast to the variables' types (Spark's store assignment).
    async fn assign(&self, names: &[String], values: Vec<ScalarValue>) -> Result<(), ConnectError> {
        let current = self.variables();
        let mut casts = Vec::new();
        for (name, value) in names.iter().zip(&values) {
            let (_, old) = current
                .iter()
                .find(|(n, _)| n == name)
                .ok_or_else(|| not_found(name))?;
            casts.push(format!(
                "CAST({} AS {})",
                engine_sql::spark_literal_sql(value),
                engine_sql::spark_type_sql(&old.data_type())
            ));
        }
        let row = self
            .select_row(&format!("SELECT {}", casts.join(", ")))
            .await?
            .unwrap_or_default();
        for (name, value) in names.iter().zip(row) {
            self.set_variable(name, value);
        }
        Ok(())
    }

    fn empty_result(&self) -> Result<NativeQuery, ConnectError> {
        Ok(self.sql.read_batches(
            std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            vec![Vec::new()],
        )?)
    }

    /// Runs `query` when it is a session-variable statement or `EXECUTE IMMEDIATE`.
    pub(crate) async fn run_session_variable_statement(
        &self,
        query: &str,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        let head = query.trim_start().get(..9).unwrap_or("").to_ascii_lowercase();
        if !(head.starts_with("declare") || head.starts_with("set var") || head.starts_with("drop")
            || head.starts_with("execute"))
        {
            return Ok(None);
        }
        let Some((tokens, spans)) = tokens(query) else {
            return Ok(None);
        };
        let src = Source { sql: query, tokens: &tokens, spans };
        let words: Vec<Option<String>> = tokens.iter().map(word).collect();
        let at = |i: usize| words.get(i).cloned().flatten().unwrap_or_default();
        match at(0).as_str() {
            "declare" => {
                let mut i = 1;
                let replace = at(1) == "or" && at(2) == "replace";
                if replace {
                    i = 3;
                }
                if matches!(at(i).as_str(), "variable" | "var") {
                    i += 1;
                }
                let rest = &tokens[i..];
                let name_end = rest
                    .iter()
                    .position(|t| !matches!(t, Token::Word(_) | Token::Period))
                    .unwrap_or(rest.len());
                // The name is the dotted run before the type (`v int` is two words).
                let mut name_len = 1;
                while name_len + 1 < name_end && matches!(rest[name_len], Token::Period) {
                    name_len += 2;
                }
                let Some(name) = variable_name(&rest[..name_len]) else {
                    return Ok(None);
                };
                let rest = &rest[name_len..];
                let split = find_top(rest, |t| {
                    matches!(t, Token::Eq) || word(t).as_deref() == Some("default")
                });
                let (type_tokens, expr_tokens) = match split {
                    Some(at) => (&rest[..at], Some(&rest[at + 1..])),
                    None => (rest, None),
                };
                if !replace && self.variables().iter().any(|(n, _)| *n == name) {
                    return Err(error(format!(
                        "[VARIABLE_ALREADY_EXISTS] Cannot create the variable `system`.`session`.`{name}` because it already exists.\nChoose a different name, or drop or replace the existing variable. SQLSTATE: 42723"
                    )));
                }
                let expr = expr_tokens.map_or_else(|| "NULL".to_owned(), |t| src.text(t));
                let select = if type_tokens.is_empty() {
                    format!("SELECT {expr}")
                } else {
                    format!("SELECT CAST({expr} AS {})", src.text(type_tokens))
                };
                let value = self
                    .select_row(&select)
                    .await?
                    .and_then(|row| row.into_iter().next())
                    .unwrap_or(ScalarValue::Null);
                self.set_variable(&name, value);
                Ok(Some(self.empty_result()?))
            }
            "set" if matches!(at(1).as_str(), "var" | "variable") => {
                let body = &tokens[2..];
                let mut names = Vec::new();
                let values;
                if matches!(body.first(), Some(Token::LParen)) {
                    let Some(eq) = find_top(body, |t| matches!(t, Token::Eq)) else {
                        return Ok(None);
                    };
                    let inner = &body[1..eq.saturating_sub(1)];
                    for part in split_commas(inner) {
                        names.push(variable_name(part).ok_or_else(|| error("bad SET VAR".into()))?);
                    }
                    let query = src.text(&body[eq + 1..]);
                    let query = query.trim();
                    let query = query
                        .strip_prefix('(')
                        .and_then(|q| q.strip_suffix(')'))
                        .unwrap_or(query);
                    values = self.select_row(query).await?.unwrap_or_else(|| {
                        vec![ScalarValue::Null; names.len()]
                    });
                } else {
                    let mut exprs = Vec::new();
                    for part in split_commas(body) {
                        let Some(eq) = find_top(part, |t| matches!(t, Token::Eq)) else {
                            return Ok(None);
                        };
                        let name = variable_name(&part[..eq]).ok_or_else(|| error("bad SET VAR".into()))?;
                        names.push(name);
                        exprs.push(src.text(&part[eq + 1..]));
                    }
                    let current = self.variables();
                    for name in &names {
                        if !current.iter().any(|(n, _)| n == name) {
                            let offset = query.to_ascii_lowercase().find(name.as_str()).unwrap_or(0);
                            return Err(error(format!(
                                "[UNRESOLVED_VARIABLE] Cannot resolve variable `{name}` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`{}`]. SQLSTATE: 42883; line 1 pos {offset}",
                                self.current_database()?
                            )));
                        }
                    }
                    values = self
                        .select_row(&format!("SELECT {}", exprs.join(", ")))
                        .await?
                        .unwrap_or_default();
                }
                self.assign(&names, values).await?;
                Ok(Some(self.empty_result()?))
            }
            "drop" if at(1) == "temporary" && matches!(at(2).as_str(), "variable" | "var") => {
                let if_exists = at(3) == "if" && at(4) == "exists";
                let Some(name) = variable_name(&tokens[if if_exists { 5 } else { 3 }..]) else {
                    return Ok(None);
                };
                let removed = self
                    .session_variables
                    .lock()
                    .map(|mut variables| {
                        let before = variables.len();
                        variables.retain(|(n, _)| *n != name);
                        before != variables.len()
                    })
                    .unwrap_or(false);
                if !removed && !if_exists {
                    return Err(not_found(&name));
                }
                Ok(Some(self.empty_result()?))
            }
            "execute" if at(1) == "immediate" => {
                let body = &tokens[2..];
                let into = find_top(body, |t| word(t).as_deref() == Some("into"));
                let using = find_top(body, |t| word(t).as_deref() == Some("using"));
                let source_end = into.or(using).unwrap_or(body.len());
                let source = &body[..source_end];
                let statement = match source {
                    _ => {
                        let value = self
                            .select_row(&format!("SELECT {}", src.text(source)))
                            .await?
                            .and_then(|row| row.into_iter().next());
                        match value {
                            Some(ScalarValue::Utf8(Some(s)))
                            | Some(ScalarValue::LargeUtf8(Some(s)))
                            | Some(ScalarValue::Utf8View(Some(s))) => s,
                            _ => {
                                return Err(error(
                                    "[INVALID_EXPR_TYPE_FOR_QUERY_EXECUTE_IMMEDIATE] Expression type must be string type but got NULL. SQLSTATE: 42K09".into(),
                                ));
                            }
                        }
                    }
                };
                let mut named = Vec::new();
                let mut positional = Vec::new();
                if let Some(using) = using {
                    for part in split_commas(&body[using + 1..]) {
                        let alias = part.len() >= 2
                            && word(&part[part.len() - 2]).as_deref() == Some("as");
                        let expr = if alias { &part[..part.len() - 2] } else { part };
                        let value = self
                            .select_row(&format!("SELECT {}", src.text(expr)))
                            .await?
                            .and_then(|row| row.into_iter().next())
                            .unwrap_or(ScalarValue::Null);
                        let literal = engine_sql::spark_literal_sql(&value);
                        match (alias, part.last()) {
                            (true, Some(Token::Word(name))) => named.push((name.value.clone(), literal)),
                            _ => positional.push(literal),
                        }
                    }
                }
                let bound = crate::sql_params::bind_parameters(&statement, &named, &positional)?;
                match into {
                    Some(into) => {
                        let targets = &body[into + 1..using.unwrap_or(body.len())];
                        let names = split_commas(targets)
                            .into_iter()
                            .map(|part| variable_name(part).ok_or_else(|| error("bad INTO".into())))
                            .collect::<Result<Vec<_>, _>>()?;
                        let values = self
                            .select_row(&bound)
                            .await?
                            .unwrap_or_else(|| vec![ScalarValue::Null; names.len()]);
                        self.assign(&names, values).await?;
                        Ok(Some(self.empty_result()?))
                    }
                    None => Ok(Some(Box::pin(self.run_sql(&bound)).await?)),
                }
            }
            _ => Ok(None),
        }
    }
}
