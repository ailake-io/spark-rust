//! Spark SQL functions: `CREATE [TEMPORARY] FUNCTION f(params) RETURNS type
//! | TABLE(cols) [characteristics] RETURN body`. Definitions live where JVM
//! functions do (session map or catalog), under a marker instead of a class
//! name; calls are expanded by `engine_sql::expand_sql_functions`.

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use serde_json::{Value, json};

use crate::sql_commands::offset_of;
use crate::{ConnectError, ConnectSession, catalog};

pub(crate) const SQL_FUNCTION_MARKER: &str = "__spark_rust.sql_function:";

pub(crate) struct CreateSqlFunction {
    replace: bool,
    temporary: bool,
    if_not_exists: bool,
    qualifier: Vec<String>,
    name: String,
    definition: Value,
}

fn word(token: &TokenWithSpan) -> String {
    match &token.token {
        Token::Word(w) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

fn depth_split(tokens: &[TokenWithSpan]) -> Vec<&[TokenWithSpan]> {
    let mut parts = Vec::new();
    let (mut depth, mut start) = (0i32, 0);
    for (i, t) in tokens.iter().enumerate() {
        match t.token {
            Token::LParen | Token::Lt => depth += 1,
            Token::RParen | Token::Gt => depth -= 1,
            Token::ShiftRight => depth -= 2,
            Token::Comma if depth == 0 => {
                parts.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&tokens[start..]);
    parts.retain(|p| !p.is_empty());
    parts
}

fn closing(tokens: &[TokenWithSpan], open: usize) -> Option<usize> {
    let mut depth = 0;
    (open..tokens.len()).find(|&j| {
        match tokens[j].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        depth == 0
    })
}

/// `CREATE ... FUNCTION ... RETURNS ... RETURN ...`; `None` for anything else.
pub(crate) fn parse_create_sql_function(sql: &str) -> Option<CreateSqlFunction> {
    let lower = sql.to_ascii_lowercase();
    if !lower.trim_start().starts_with("create") || !lower.contains("function") || !lower.contains("return") {
        return None;
    }
    let tokens: Vec<TokenWithSpan> = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::SemiColon | Token::EOF))
        .collect();
    let text = |part: &[TokenWithSpan]| -> String {
        match (part.first(), part.last()) {
            (Some(first), Some(last)) => {
                sql[offset_of(sql, first.span.start)..offset_of(sql, last.span.end)].to_owned()
            }
            _ => String::new(),
        }
    };
    let w = |i: usize| tokens.get(i).map(word).unwrap_or_default();
    let mut i = 1;
    let replace = w(1) == "or" && w(2) == "replace";
    if replace {
        i = 3;
    }
    let temporary = matches!(w(i).as_str(), "temporary" | "temp");
    if temporary {
        i += 1;
    }
    if w(i) != "function" {
        return None;
    }
    i += 1;
    let if_not_exists = w(i) == "if" && w(i + 1) == "not" && w(i + 2) == "exists";
    if if_not_exists {
        i += 3;
    }
    let mut parts = Vec::new();
    loop {
        match &tokens.get(i)?.token {
            Token::Word(word) => parts.push(word.value.clone()),
            _ => return None,
        }
        i += 1;
        if matches!(tokens.get(i).map(|t| &t.token), Some(Token::Period)) {
            i += 1;
        } else {
            break;
        }
    }
    if !matches!(tokens.get(i)?.token, Token::LParen) {
        return None;
    }
    let close = closing(&tokens, i)?;
    let mut params = Vec::new();
    for param in depth_split(&tokens[i + 1..close]) {
        let name = match &param[0].token {
            Token::Word(word) => word.value.to_ascii_lowercase(),
            _ => return None,
        };
        let keyword = |k: &str| param.iter().position(|t| word(t) == k);
        let (default_at, comment_at) = (keyword("default"), keyword("comment"));
        let type_end = [default_at, comment_at].into_iter().flatten().min().unwrap_or(param.len());
        let data_type = text(&param[1..type_end]).to_ascii_uppercase();
        let default = default_at.map(|d| text(&param[d + 1..comment_at.filter(|c| *c > d).unwrap_or(param.len())]));
        let comment = comment_at.and_then(|c| match param.get(c + 1).map(|t| &t.token) {
            Some(Token::SingleQuotedString(s) | Token::DoubleQuotedString(s)) => Some(s.clone()),
            _ => None,
        });
        params.push(json!([name, data_type, default, comment]));
    }
    i = close + 1;
    if w(i) != "returns" {
        return None;
    }
    i += 1;
    let characteristic = |t: &TokenWithSpan| {
        matches!(
            word(t).as_str(),
            "comment" | "deterministic" | "not" | "language" | "contains" | "reads" | "modifies" | "no" | "return" | "sql" | "security"
        )
    };
    let (returns, columns) = if w(i) == "table" && matches!(tokens.get(i + 1).map(|t| &t.token), Some(Token::LParen)) {
        let close = closing(&tokens, i + 1)?;
        let columns = depth_split(&tokens[i + 2..close])
            .into_iter()
            .map(|c| json!([word(&c[0]).to_owned(), text(&c[1..]).to_ascii_uppercase()]))
            .collect::<Vec<_>>();
        i = close + 1;
        (Value::Null, columns)
    } else {
        let start = i;
        let mut depth = 0;
        while let Some(t) = tokens.get(i) {
            match t.token {
                Token::LParen | Token::Lt => depth += 1,
                Token::RParen | Token::Gt => depth -= 1,
                Token::ShiftRight => depth -= 2,
                _ if depth == 0 && characteristic(t) => break,
                _ => {}
            }
            i += 1;
        }
        (Value::String(text(&tokens[start..i]).to_ascii_uppercase()), Vec::new())
    };
    let mut comment = Value::Null;
    let mut deterministic = true;
    let mut data_access = "CONTAINS SQL";
    while i < tokens.len() && w(i) != "return" {
        match w(i).as_str() {
            "comment" => {
                if let Some(Token::SingleQuotedString(s) | Token::DoubleQuotedString(s)) = tokens.get(i + 1).map(|t| &t.token) {
                    comment = Value::String(s.clone());
                }
                i += 1;
            }
            "not" if w(i + 1) == "deterministic" => {
                deterministic = false;
                i += 1;
            }
            "reads" => data_access = "READS SQL DATA",
            _ => {}
        }
        i += 1;
    }
    let body = text(tokens.get(i + 1..)?);
    if body.is_empty() {
        return None;
    }
    let name = parts.pop()?.to_ascii_lowercase();
    Some(CreateSqlFunction {
        replace,
        temporary,
        if_not_exists,
        qualifier: parts,
        name,
        definition: json!({
            "params": params,
            "returns": returns,
            "columns": columns,
            "body": body,
            "comment": comment,
            "deterministic": deterministic,
            "data_access": data_access,
        }),
    })
}

fn to_function(name: &str, display: &str, definition: &Value) -> Option<engine_sql::SqlFunction> {
    let params = definition
        .get("params")?
        .as_array()?
        .iter()
        .map(|p| {
            Some((
                p.get(0)?.as_str()?.to_owned(),
                p.get(1)?.as_str()?.to_owned(),
                p.get(2).and_then(Value::as_str).map(engine_sql::normalize_spark_literals),
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(engine_sql::SqlFunction {
        name: name.to_owned(),
        display: display.to_owned(),
        params,
        returns: definition.get("returns").and_then(Value::as_str).map(str::to_owned),
        table_columns: definition
            .get("columns")?
            .as_array()?
            .iter()
            .filter_map(|c| Some(c.get(0)?.as_str()?.to_owned()))
            .collect(),
        // Body and defaults are kept as written (DESCRIBE shows them) and
        // expanded with their literals final, as the query around them.
        body: engine_sql::normalize_spark_literals(definition.get("body")?.as_str()?),
    })
}

/// Whether a stored function class is a SQL function's definition (not a JVM class).
pub(crate) fn is_sql_function(class_name: &str) -> bool {
    class_name.starts_with(SQL_FUNCTION_MARKER)
}

fn definition(class_name: &str) -> Option<Value> {
    serde_json::from_str(class_name.strip_prefix(SQL_FUNCTION_MARKER)?).ok()
}

/// Spark analyzes a table function's body with its parameters unbound:
/// `range(n)` over a parameter is not foldable.
fn non_foldable_range(definition: &Value) -> Option<String> {
    if !definition.get("returns").is_none_or(Value::is_null) {
        return None;
    }
    let body = definition.get("body")?.as_str()?;
    let params: Vec<String> = definition["params"]
        .as_array()?
        .iter()
        .filter_map(|p| p[0].as_str().map(str::to_owned))
        .collect();
    let tokens: Vec<TokenWithSpan> = Tokenizer::new(&GenericDialect {}, body)
        .tokenize_with_location()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    for (i, t) in tokens.iter().enumerate() {
        if word(t) != "range" || !matches!(tokens.get(i + 1).map(|t| &t.token), Some(Token::LParen)) {
            continue;
        }
        let close = closing(&tokens, i + 1)?;
        let args = depth_split(&tokens[i + 2..close]);
        let names: &[&str] = if args.len() == 1 { &["end"] } else { &["start", "end", "step", "numSlices"] };
        for (index, arg) in args.iter().enumerate() {
            if arg.iter().any(|a| params.contains(&word(a))) {
                return Some(format!(
                    "[NON_FOLDABLE_ARGUMENT] The function `range` requires the parameter `{}` to be a foldable expression of the type \"{}\", but the actual argument is a non-foldable. SQLSTATE: 42K08; line {} pos {}",
                    names.get(index).copied().unwrap_or("end"),
                    if index == 3 { "INT" } else { "BIGINT" },
                    t.span.start.line,
                    t.span.start.column.saturating_sub(1)
                ));
            }
        }
    }
    None
}

impl ConnectSession {
    pub(crate) fn create_sql_function(
        &self,
        create: CreateSqlFunction,
    ) -> Result<(), ConnectError> {
        let poisoned = || ConnectError::UnsupportedPlan("function registry lock is poisoned".into());
        if let Some(error) = non_foldable_range(&create.definition) {
            return Err(ConnectError::UnsupportedPlan(error));
        }
        let mut stored = create.definition;
        stored["created"] = json!(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        );
        stored["configs"] = json!([
            format!(
                "spark.sql.ansi.enabled={}",
                self.sql.get_spark_config("spark.sql.ansi.enabled").unwrap_or_else(|| "true".into())
            ),
            "spark.sql.artifact.isolation.alwaysApplyClassloader=true",
            "spark.sql.artifact.isolation.enabled=true",
            format!("spark.sql.session.timeZone={}", self.sql.session_time_zone().unwrap_or_default()),
        ]);
        let class_name = format!("{SQL_FUNCTION_MARKER}{stored}");
        if create.temporary {
            let mut functions = self.temp_functions.lock().map_err(|_| poisoned())?;
            if functions.contains_key(&create.name) {
                if create.if_not_exists {
                    return Ok(());
                }
                if !create.replace {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `{}` because a routine of that name already exists.\nChoose a different name, drop or replace the existing routine, or add the IF NOT EXISTS clause to tolerate a pre-existing routine. SQLSTATE: 42723",
                        create.name
                    )));
                }
            }
            functions.insert(create.name, class_name);
            return Ok(());
        }
        let database = match create.qualifier.last() {
            Some(db) => db.to_ascii_lowercase(),
            None => self.current_database()?,
        };
        let exists = self.catalog.lock().map_err(|_| poisoned())?.function(&database, &create.name).is_some();
        if exists && create.if_not_exists {
            return Ok(());
        }
        if exists && !create.replace {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `{database}`.`{}` because a routine of that name already exists.\nChoose a different name, drop or replace the existing routine, or add the IF NOT EXISTS clause to tolerate a pre-existing routine. SQLSTATE: 42723",
                create.name
            )));
        }
        self.update_catalog(|catalog| {
            catalog.put_function(
                &database,
                &create.name,
                catalog::CatalogFunction { class_name, resources: Vec::new() },
            )
        })
    }

    /// The SQL functions a query can call: temporary ones, then those of
    /// the current database (also by qualified name).
    pub(crate) fn sql_functions(&self) -> Vec<engine_sql::SqlFunction> {
        let mut functions = Vec::new();
        if let Ok(temporary) = self.temp_functions.lock() {
            for (name, class_name) in temporary.iter() {
                if let Some(f) = definition(class_name).and_then(|d| to_function(name, name, &d)) {
                    functions.push(f);
                }
            }
        }
        let Ok(database) = self.current_database() else { return functions };
        if let Ok(catalog) = self.catalog.lock() {
            for name in catalog.functions_in(&database) {
                let Some(d) = catalog.function(&database, &name).and_then(|f| definition(&f.class_name)) else {
                    continue;
                };
                let display = format!("spark_catalog.{database}.{name}");
                let shadowed = functions.iter().any(|f| f.name == name);
                let mut names = vec![format!("{database}.{name}"), display.clone()];
                if !shadowed {
                    names.push(name.clone());
                }
                for called in names {
                    if let Some(f) = to_function(&called, &display, &d) {
                        functions.push(f);
                    }
                }
            }
        }
        functions
    }
}

/// DESCRIBE FUNCTION rows of a SQL function (`None`: not one).
pub(crate) fn describe_rows(shown: &str, class_name: &str, extended: bool) -> Option<Vec<String>> {
    let d = definition(class_name)?;
    let width = if extended { 15 } else { 10 };
    let line = |key: &str, value: &str| format!("{key:<width$}{value}");
    let mut rows = vec![line("Function:", shown)];
    let table = d.get("returns").is_none_or(Value::is_null);
    rows.push(line("Type:", if table { "TABLE" } else { "SCALAR" }));
    let pairs = |items: Vec<(String, String)>| -> Vec<String> {
        let pad = items.iter().map(|(n, _)| n.len()).max().unwrap_or(0);
        items.into_iter().map(|(n, t)| format!("{n:<pad$} {t}")).collect()
    };
    let params: Vec<(String, String)> = d["params"]
        .as_array()
        .map(|ps| {
            ps.iter()
                .map(|p| {
                    let mut t = p[1].as_str().unwrap_or_default().to_owned();
                    if extended {
                        if let Some(default) = p[2].as_str() {
                            t.push_str(&format!(" DEFAULT {default}"));
                        }
                        if let Some(comment) = p[3].as_str() {
                            t.push_str(&format!(" '{comment}'"));
                        }
                    }
                    (p[0].as_str().unwrap_or_default().to_owned(), t)
                })
                .collect()
        })
        .unwrap_or_default();
    for (index, text) in pairs(params).into_iter().enumerate() {
        rows.push(line(if index == 0 { "Input:" } else { "" }, &text));
    }
    let returns = if table {
        pairs(
            d["columns"]
                .as_array()
                .map(|cs| {
                    cs.iter()
                        .map(|c| (c[0].as_str().unwrap_or_default().to_owned(), c[1].as_str().unwrap_or_default().to_owned()))
                        .collect()
                })
                .unwrap_or_default(),
        )
    } else {
        vec![d["returns"].as_str().unwrap_or_default().to_owned()]
    };
    for (index, text) in returns.into_iter().enumerate() {
        rows.push(line(if index == 0 { "Returns:" } else { "" }, &text));
    }
    if extended {
        if let Some(comment) = d["comment"].as_str() {
            rows.push(line("Comment:", comment));
        }
        rows.push(line("Deterministic:", &d["deterministic"].as_bool().unwrap_or(true).to_string()));
        rows.push(line("Data Access:", d["data_access"].as_str().unwrap_or("CONTAINS SQL")));
        if let Some(configs) = d["configs"].as_array() {
            for (index, config) in configs.iter().enumerate() {
                rows.push(line(if index == 0 { "Configs:" } else { "" }, config.as_str().unwrap_or_default()));
            }
        }
        rows.push(line("Create Time:", &engine_sql::jvm_date_string(d["created"].as_i64().unwrap_or(0))));
        rows.push(line("Body:", d["body"].as_str().unwrap_or_default()));
    }
    Some(rows)
}

#[cfg(test)]
mod tests {
    #[test]
    fn parses_create_function() {
        let f = super::parse_create_sql_function(
            "create temporary function g(a int, b int default 10 comment 'bb') returns int comment 'cc' return a * b",
        )
        .unwrap();
        assert!(f.temporary && f.name == "g");
        assert_eq!(f.definition["params"][1], serde_json::json!(["b", "INT", "10", "bb"]));
        assert_eq!(f.definition["returns"], "INT");
        assert_eq!(f.definition["body"], "a * b");
        let t = super::parse_create_sql_function(
            "create function t(n int) returns table(i bigint, sq bigint) return select id, id*id from range(n)",
        )
        .unwrap();
        assert_eq!(t.definition["columns"][1], serde_json::json!(["sq", "BIGINT"]));
        assert!(super::non_foldable_range(&t.definition).unwrap().contains("`end`"));
        assert!(super::parse_create_sql_function("create function f as 'com.x.F'").is_none());
        let rows = super::describe_rows("g", &format!("{}{}", super::SQL_FUNCTION_MARKER, f.definition), false).unwrap();
        assert_eq!(rows, vec!["Function: g", "Type:     SCALAR", "Input:    a INT", "          b INT", "Returns:  INT"]);
    }
}
