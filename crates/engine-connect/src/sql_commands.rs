//! Spark SQL commands answered by the Connect session: `SHOW CURRENT
//! NAMESPACE`, `ADD`/`LIST` resources, `INSERT OVERWRITE DIRECTORY`.

use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use engine_sql::NativeQuery;

use crate::{ConnectError, ConnectSession, proto};

/// `ADD FILE|JAR|ARCHIVE` resources: (kind, uri). Spark keeps them in the
/// SparkContext, shared by every session.
static RESOURCES: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

fn error(message: String) -> ConnectError {
    ConnectError::UnsupportedPlan(message)
}

/// Internal view property with its `WITH SCHEMA` mode.
pub(crate) const VIEW_SCHEMA_MODE_PROPERTY: &str = "__spark_rust.view_schema_mode";

/// `CREATE [OR REPLACE] [TEMP] VIEW name ... WITH SCHEMA BINDING|COMPENSATION|
/// [TYPE] EVOLUTION AS ...`: (the statement without the clause, Spark's mode
/// name, the view name, whether it is temporary).
pub(crate) fn split_view_schema_mode(sql: &str) -> Option<(String, String, String, bool)> {
    let lower = sql.to_ascii_lowercase();
    let trimmed = lower.trim_start();
    if !trimmed.starts_with("create") || !trimmed.contains(" view ") {
        return None;
    }
    let at = lower.find(" with schema ")?;
    let body = lower.find(" as ")?;
    if at > body {
        return None;
    }
    let rest = &lower[at + " with schema ".len()..];
    let mode = ["type evolution", "evolution", "compensation", "binding"]
        .into_iter()
        .find(|mode| rest.trim_start().starts_with(mode))?;
    let skipped = rest.len() - rest.trim_start().len();
    let end = at + " with schema ".len() + skipped + mode.len();
    let words: Vec<&str> = sql[..at].split_whitespace().collect();
    let view = words.iter().position(|w| w.eq_ignore_ascii_case("view"))?;
    let temporary = words[..view]
        .iter()
        .any(|w| w.eq_ignore_ascii_case("temp") || w.eq_ignore_ascii_case("temporary"));
    let mut name_at = view + 1;
    if words.get(name_at).is_some_and(|w| w.eq_ignore_ascii_case("if")) {
        name_at += 3;
    }
    let name = words.get(name_at)?.split('(').next()?.to_owned();
    Some((
        format!("{} {}", &sql[..at], &sql[end..]),
        mode.to_ascii_uppercase(),
        name,
        temporary,
    ))
}

/// `CREATE [OR REPLACE] TABLE name ... CLUSTER BY (a, b) ...`: (the
/// statement without the clause, the table name, the columns).
pub(crate) fn split_table_cluster_by(sql: &str) -> Option<(String, String, Vec<String>)> {
    let lower = sql.to_ascii_lowercase();
    if !lower.trim_start().starts_with("create") || !lower.contains("cluster by") {
        return None;
    }
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location().ok()?;
    let tokens: Vec<_> = tokens
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let word = |i: usize| match tokens.get(i).map(|t| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    let mut i = 1;
    if word(1) == "or" && word(2) == "replace" {
        i = 3;
    }
    if word(i) == "external" {
        i += 1;
    }
    if word(i) != "table" {
        return None;
    }
    i += 1;
    if word(i) == "if" && word(i + 1) == "not" && word(i + 2) == "exists" {
        i += 3;
    }
    let name_start = i;
    while matches!(tokens.get(i + 1).map(|t| &t.token), Some(Token::Period)) {
        i += 2;
    }
    let name = tokens[name_start..=i].iter().map(|t| t.token.to_string()).collect::<String>();
    // `CLUSTER BY` at depth 0, before any `AS SELECT`.
    let mut depth = 0;
    let mut at = None;
    for j in i + 1..tokens.len() {
        match tokens[j].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ if depth == 0 && word(j) == "as" => return None,
            _ if depth == 0 && word(j) == "cluster" && word(j + 1) == "by" => {
                at = Some(j);
                break;
            }
            _ => {}
        }
    }
    let at = at?;
    if !matches!(tokens.get(at + 2).map(|t| &t.token), Some(Token::LParen)) {
        return None;
    }
    let close = (at + 3..tokens.len()).find(|&j| matches!(tokens[j].token, Token::RParen))?;
    let columns = tokens[at + 3..close]
        .split(|t| matches!(t.token, Token::Comma))
        .map(|part| part.iter().map(|t| t.token.to_string()).collect::<String>().replace('`', ""))
        .collect::<Vec<_>>();
    let offset = |t: &datafusion::sql::sqlparser::tokenizer::TokenWithSpan, end: bool| -> usize {
        let location = if end { t.span.end } else { t.span.start };
        let line_start: usize = sql
            .split_inclusive('\n')
            .take(location.line.saturating_sub(1) as usize)
            .map(str::len)
            .sum();
        line_start
            + sql[line_start..]
                .char_indices()
                .nth(location.column.saturating_sub(1) as usize)
                .map_or(sql.len() - line_start, |(c, _)| c)
    };
    let start = offset(&tokens[at], false);
    let end = offset(&tokens[close], true);
    Some((format!("{} {}", &sql[..start], &sql[end..]), name, columns))
}

/// Byte offset of a token's start (or end) in `sql`.
pub(crate) fn offset_of(sql: &str, location: datafusion::sql::sqlparser::tokenizer::Location) -> usize {
    let line_start: usize = sql
        .split_inclusive('\n')
        .take(location.line.saturating_sub(1) as usize)
        .map(str::len)
        .sum();
    line_start
        + sql[line_start..]
            .char_indices()
            .nth(location.column.saturating_sub(1) as usize)
            .map_or(sql.len() - line_start, |(c, _)| c)
}

/// `SELECT TRANSFORM(exprs) USING 'script' [AS (cols) | AS cols] rest`.
struct Transform {
    exprs: String,
    script: String,
    /// (name, Spark type text) of each output column; empty: `key`, `value`.
    columns: Vec<(String, Option<String>)>,
    rest: String,
    /// `ORDER BY` / `LIMIT` ... after the input clauses: they apply to the output.
    tail: String,
    /// `ROW FORMAT DELIMITED` of the script's input and output.
    input: Option<RowFormat>,
    output: Option<RowFormat>,
}

/// `ROW FORMAT DELIMITED [FIELDS TERMINATED BY f] [NULL DEFINED AS n]`
/// (collection and map delimiters are read but, as in Spark without Hive, unused).
#[derive(Default)]
struct RowFormat {
    field: Option<String>,
    null: Option<String>,
}

impl Transform {
    /// Spark's field delimiters: tab without any `ROW FORMAT`, else `\u0001`
    /// for a side that names none.
    fn delimiters(&self) -> (String, String) {
        let default = if self.input.is_none() && self.output.is_none() { "\t" } else { "\u{1}" };
        let side = |format: &Option<RowFormat>| {
            format.as_ref().and_then(|f| f.field.clone()).unwrap_or_else(|| default.to_owned())
        };
        (side(&self.input), side(&self.output))
    }

    fn nulls(&self) -> (String, String) {
        let side = |format: &Option<RowFormat>| {
            format.as_ref().and_then(|f| f.null.clone()).unwrap_or_else(|| "\\N".to_owned())
        };
        (side(&self.input), side(&self.output))
    }
}

/// `String.split(regex, limit)` of Java (`limit` 0: no limit, trailing
/// empty strings kept, as Spark's script output reader splits).
fn java_split(text: &str, pattern: &str, limit: usize) -> Vec<String> {
    let Ok(regex) = fancy_regex::Regex::new(pattern) else {
        return vec![text.to_owned()];
    };
    let mut parts = Vec::new();
    let mut last = 0;
    for found in regex.find_iter(text).flatten() {
        if limit > 0 && parts.len() + 1 >= limit {
            break;
        }
        // A zero-width match at the start gives no leading empty string.
        if found.end() == 0 {
            continue;
        }
        parts.push(text[last..found.start()].to_owned());
        last = found.end();
    }
    parts.push(text[last..].to_owned());
    parts
}

/// `PARSE_SYNTAX_ERROR` at `token` (end of input without one).
fn syntax_error_at(_sql: &str, token: Option<&datafusion::sql::sqlparser::tokenizer::TokenWithSpan>) -> ConnectError {
    let (text, line, column) = token.map_or(("end of input".to_owned(), 1, 1), |t| {
        (format!("'{}'", t.token), t.span.start.line, t.span.start.column)
    });
    error(format!(
        "[PARSE_SYNTAX_ERROR] Syntax error at or near {text}. SQLSTATE: 42601 (line {line}, pos {})",
        column.saturating_sub(1)
    ))
}

/// The parse error Spark raises for a whole TRANSFORM query.
fn transform_error(sql: &str, message: &str) -> ConnectError {
    let sql = sql.trim_end();
    error(format!(
        "\n{message}\n== SQL (line 1, position 1) ==\n{sql}\n{}\n",
        "^".repeat(sql.chars().count())
    ))
}

/// The value of a Spark string literal token (escapes applied).
fn literal_value(sql: &str, token: &datafusion::sql::sqlparser::tokenizer::TokenWithSpan) -> Option<String> {
    let raw = &sql[offset_of(sql, token.span.start)..offset_of(sql, token.span.end)];
    let normalized = engine_sql::normalize_spark_literals(raw);
    let tokens = Tokenizer::new(&GenericDialect {}, &normalized).tokenize().ok()?;
    tokens.into_iter().find_map(|t| match t {
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => Some(s),
        _ => None,
    })
}

/// `ROW FORMAT ...` at `i`: the format and the index after it.
fn parse_row_format(
    sql: &str,
    tokens: &[datafusion::sql::sqlparser::tokenizer::TokenWithSpan],
    mut i: usize,
) -> Result<(Option<RowFormat>, usize), ConnectError> {
    let word = |i: usize| match tokens.get(i).map(|t| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    if word(i) != "row" || word(i + 1) != "format" {
        return Ok((None, i));
    }
    if word(i + 2) == "serde" {
        return Err(transform_error(
            sql,
            "[UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE] The feature is not supported: TRANSFORM with SERDE is only supported in hive mode. SQLSTATE: 0A000",
        ));
    }
    if word(i + 2) != "delimited" {
        return Err(syntax_error_at(sql, tokens.get(i + 2)));
    }
    i += 3;
    let mut format = RowFormat::default();
    let mut literal = |at: usize| -> Result<String, ConnectError> {
        tokens
            .get(at)
            .filter(|t| matches!(t.token, Token::SingleQuotedString(_) | Token::DoubleQuotedString(_)))
            .and_then(|t| literal_value(sql, t))
            .ok_or_else(|| syntax_error_at(sql, tokens.get(at)))
    };
    // Spark's grammar order: FIELDS, COLLECTION ITEMS, MAP KEYS, LINES, NULL.
    let mut stage = 0;
    loop {
        let (step, at) = match (word(i).as_str(), word(i + 1).as_str(), word(i + 2).as_str()) {
            ("fields", "terminated", "by") if stage < 1 => (1, i + 3),
            ("collection", "items", "terminated") if stage < 2 && word(i + 3) == "by" => (2, i + 4),
            ("map", "keys", "terminated") if stage < 3 && word(i + 3) == "by" => (3, i + 4),
            ("lines", "terminated", "by") if stage < 4 => (4, i + 3),
            ("null", "defined", "as") if stage < 5 => (5, i + 3),
            _ => break,
        };
        let value = literal(at)?;
        i = at + 1;
        stage = step;
        match step {
            1 => {
                format.field = Some(value);
                if word(i) == "escaped" && word(i + 1) == "by" {
                    literal(i + 2)?;
                    i += 3;
                }
            }
            4 if value != "\n" => {
                return Err(transform_error(
                    sql,
                    &format!("[INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY] Invalid SQL syntax: LINES TERMINATED BY only supports newline '\\n' right now: {value}. SQLSTATE: 42000"),
                ));
            }
            5 => format.null = Some(value),
            _ => {}
        }
    }
    Ok((Some(format), i))
}

fn parse_transform(sql: &str) -> Option<Result<Transform, ConnectError>> {
    let tokens: Vec<_> = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let word = |i: usize| match tokens.get(i).map(|t| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    if word(0) != "select" || word(1) != "transform" || !matches!(tokens.get(2)?.token, Token::LParen) {
        return None;
    }
    let mut depth = 0;
    let close = (2..tokens.len()).find(|&j| {
        match tokens[j].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        depth == 0
    })?;
    let exprs = sql[offset_of(sql, tokens[2].span.end)..offset_of(sql, tokens[close].span.start)].to_owned();
    let (input, mut i) = match parse_row_format(sql, &tokens, close + 1) {
        Ok(parsed) => parsed,
        Err(e) => return Some(Err(e)),
    };
    if word(i) == "recordwriter" {
        i += 2;
    }
    if word(i) != "using" {
        return input.is_some().then(|| Err(syntax_error_at(sql, tokens.get(i))));
    }
    let script = match &tokens.get(i + 1)?.token {
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => s.clone(),
        _ => return None,
    };
    i += 2;
    let mut columns = Vec::new();
    if word(i) == "as" {
        i += 1;
        let (start, end) = if matches!(tokens.get(i)?.token, Token::LParen) {
            let mut depth = 0;
            let end = (i..tokens.len()).find(|&j| {
                match tokens[j].token {
                    Token::LParen => depth += 1,
                    Token::RParen => depth -= 1,
                    _ => {}
                }
                depth == 0
            })?;
            let range = (i + 1, end);
            i = end + 1;
            range
        } else {
            let start = i;
            while !matches!(word(i).as_str(), "from" | "where" | "row" | "recordreader" | "")
                || matches!(tokens.get(i).map(|t| &t.token), Some(Token::Comma))
            {
                i += 1;
            }
            (start, i)
        };
        let mut depth = 0;
        let mut part: Vec<String> = Vec::new();
        let mut flush = |part: &mut Vec<String>| {
            if let Some((name, rest)) = part.split_first() {
                let type_text = (!rest.is_empty()).then(|| rest.join(" "));
                columns.push((name.trim_matches('`').to_owned(), type_text));
            }
            part.clear();
        };
        for t in &tokens[start..end] {
            match t.token {
                Token::LParen | Token::Lt => depth += 1,
                Token::RParen | Token::Gt => depth -= 1,
                Token::Comma if depth == 0 => {
                    flush(&mut part);
                    continue;
                }
                _ => {}
            }
            part.push(t.token.to_string());
        }
        flush(&mut part);
    }
    let (output, mut i) = match parse_row_format(sql, &tokens, i) {
        Ok(parsed) => parsed,
        Err(e) => return Some(Err(e)),
    };
    if word(i) == "recordreader" {
        i += 2;
    }
    let rest_start = tokens.get(i).map_or(sql.len(), |t| offset_of(sql, t.span.start));
    let mut depth = 0;
    let tail_at = (i..tokens.len()).find(|&j| {
        match tokens[j].token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        depth == 0
            && (matches!(word(j).as_str(), "limit" | "offset")
                || (matches!(word(j).as_str(), "order" | "sort" | "cluster" | "distribute") && word(j + 1) == "by"))
    });
    let tail_start = tail_at.map_or(sql.len(), |j| offset_of(sql, tokens[j].span.start));
    Some(Ok(Transform {
        exprs,
        script,
        columns,
        rest: sql[rest_start..tail_start].to_owned(),
        tail: sql[tail_start..].to_owned(),
        input,
        output,
    }))
}

impl ConnectSession {
    /// Spark's script transformation: each input row goes to the script's
    /// stdin as tab-separated text (`\N` for NULL); each output line is a row.
    // ponytail: the script's whole output is buffered; stream it if scripts
    // produce more than memory holds.
    async fn run_transform(&self, query: &str) -> Result<Option<NativeQuery>, ConnectError> {
        let Some(transform) = parse_transform(query) else {
            return Ok(None);
        };
        let transform = transform?;
        let (field_in, field_out) = transform.delimiters();
        let (null_in, null_out) = transform.nulls();
        if self.restricted {
            return Err(crate::restricted_error("script transformation"));
        }
        let view = format!("__spark_rust_transform_{}", uuid::Uuid::new_v4().simple());
        let input = self.run_sql(&format!("SELECT {} {}", transform.exprs, transform.rest)).await?;
        self.sql.register_view(&view, &input, true)?;
        // Complex values go out as JSON (`[1,2]`, `{"k":1}`), as Spark writes them.
        let casts = input
            .arrow_schema()
            .fields()
            .iter()
            .map(|f| {
                let quoted = format!("`{}`", f.name().replace('`', "``"));
                match f.data_type() {
                    DataType::List(_) | DataType::LargeList(_) | DataType::Map(..) | DataType::Struct(_) => {
                        format!("to_json({quoted})")
                    }
                    _ => format!("CAST({quoted} AS STRING)"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let batches = async { self.sql.sql(&format!("SELECT {casts} FROM {view}")).await?.collect().await }.await;
        let _ = self.sql.deregister_table(&view);
        let mut stdin_text = String::new();
        for batch in batches? {
            let columns: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| datafusion::arrow::compute::cast(c, &DataType::Utf8))
                .collect::<Result<_, _>>()?;
            for row in 0..batch.num_rows() {
                let fields: Vec<&str> = columns
                    .iter()
                    .map(|c| {
                        let c = c.as_any().downcast_ref::<StringArray>().expect("cast to Utf8");
                        if c.is_null(row) { null_in.as_str() } else { c.value(row) }
                    })
                    .collect();
                stdin_text.push_str(&fields.join(&field_in));
                stdin_text.push('\n');
            }
        }
        let script = transform.script.clone();
        let output = tokio::task::spawn_blocking(move || -> std::io::Result<std::process::Output> {
            use std::io::Write;
            let mut child = std::process::Command::new("/bin/sh")
                .arg("-c")
                .arg(&script)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()?;
            let mut stdin = child.stdin.take().expect("piped stdin");
            let writer = std::thread::spawn(move || {
                let _ = stdin.write_all(stdin_text.as_bytes());
            });
            let output = child.wait_with_output()?;
            let _ = writer.join();
            Ok(output)
        })
        .await
        .map_err(|e| error(e.to_string()))?
        .map_err(|e| error(e.to_string()))?;
        if !output.status.success() {
            return Err(error(format!(
                "Subprocess exited with status {}. Error: {}.",
                output.status.code().unwrap_or(-1),
                String::from_utf8_lossy(&output.stderr).trim_end()
            )));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let columns = if transform.columns.is_empty() {
            vec![("key".to_owned(), None), ("value".to_owned(), None)]
        } else {
            transform.columns.clone()
        };
        let width = columns.len();
        let mut values: Vec<Vec<Option<String>>> = vec![Vec::new(); width];
        // Spark splits each line with Java's `String.split` (a regex).
        let pattern = field_out.clone();
        for line in text.lines() {
            let fields = java_split(line, &pattern, if transform.columns.is_empty() { 2 } else { 0 });
            for (index, column) in values.iter_mut().enumerate() {
                // Without `AS`, `value` is the rest of the line, as written.
                let keep = transform.columns.is_empty() && index == 1;
                column.push(fields.get(index).filter(|f| keep || **f != null_out).cloned());
            }
        }
        let schema = Arc::new(Schema::new(
            columns.iter().map(|(name, _)| Field::new(name, DataType::Utf8, true)).collect::<Vec<_>>(),
        ));
        let arrays = values
            .into_iter()
            .map(|column| Arc::new(StringArray::from(column)) as _)
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
        let result = self.sql.read_batches(schema, vec![vec![batch]])?;
        if columns.iter().all(|(_, t)| t.is_none()) && transform.tail.trim().is_empty() {
            return Ok(Some(result));
        }
        let out_view = format!("__spark_rust_transform_out_{}", uuid::Uuid::new_v4().simple());
        self.sql.register_view(&out_view, &result, true)?;
        let select = columns
            .iter()
            .map(|(name, t)| {
                let quoted = format!("`{}`", name.replace('`', "``"));
                match t {
                    // Spark gives NULL for a value that does not convert.
                    Some(t) => format!("TRY_CAST({quoted} AS {t}) AS {quoted}"),
                    None => quoted,
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let typed = self
            .run_sql(&format!("SELECT * FROM (SELECT {select} FROM {out_view}) AS __spark_transform {}", transform.tail))
            .await;
        let typed = match typed {
            Ok(query) => {
                let batches = query.collect().await;
                let schema = query.arrow_schema();
                batches.map(|b| (schema, b))
            }
            Err(e) => {
                let _ = self.sql.deregister_table(&out_view);
                return Err(e);
            }
        };
        let _ = self.sql.deregister_table(&out_view);
        let (schema, batches) = typed?;
        Ok(Some(self.sql.read_batches(schema, vec![batches])?))
    }

    fn string_rows(
        &self,
        columns: &[&str],
        rows: Vec<Vec<String>>,
    ) -> Result<NativeQuery, ConnectError> {
        if columns.is_empty() {
            return Ok(self.sql.read_batches(Arc::new(Schema::empty()), vec![Vec::new()])?);
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| Field::new(*name, DataType::Utf8, false))
                .collect::<Vec<_>>(),
        ));
        let arrays = (0..columns.len())
            .map(|i| {
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row[i].clone()).collect::<Vec<_>>(),
                )) as _
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
        Ok(self.sql.read_batches(schema, vec![vec![batch]])?)
    }

    /// Runs `query` when it is one of this module's commands.
    pub(crate) async fn run_sql_command(
        &self,
        query: &str,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        let head = query.trim_start().get(..4).unwrap_or("").to_ascii_lowercase();
        if head == "sele" && query.to_ascii_lowercase().contains("transform") {
            return Box::pin(self.run_transform(query)).await;
        }
        if !matches!(head.as_str(), "show" | "add " | "list" | "inse") {
            return Ok(None);
        }
        let Ok(located) = Tokenizer::new(&GenericDialect {}, query).tokenize_with_location() else {
            return Ok(None);
        };
        let located: Vec<_> = located
            .into_iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::SemiColon | Token::EOF))
            .collect();
        let word = |i: usize| match located.get(i).map(|t| &t.token) {
            Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
            _ => String::new(),
        };
        match (word(0).as_str(), word(1).as_str()) {
            // Before the ADD/LIST handlers: a restricted session never touches resources.
            ("add" | "list", _) if self.restricted => Err(crate::restricted_error("session resources")),
            ("show", "current") if word(2) == "namespace" && located.len() == 3 => Ok(Some(
                self.string_rows(
                    &["catalog", "namespace"],
                    vec![vec!["spark_catalog".into(), self.current_database()?]],
                )?,
            )),
            ("add", kind @ ("file" | "files" | "jar" | "jars" | "archive" | "archives")) => {
                let kind = kind.trim_end_matches('s').to_owned();
                let paths = query
                    .split_whitespace()
                    .skip(2)
                    .map(|p| p.trim_matches(['\'', '"', ';']).to_owned())
                    .filter(|p| !p.is_empty())
                    .collect::<Vec<_>>();
                for path in paths {
                    let local = path.strip_prefix("file:").unwrap_or(&path).to_owned();
                    let exists = std::path::Path::new(&local).exists();
                    if !exists {
                        // Spark logs a missing jar and skips it.
                        if kind == "jar" {
                            continue;
                        }
                        let message = if kind == "file" {
                            format!("File file:{local} does not exist")
                        } else {
                            local.clone()
                        };
                        let class = if kind == "file" {
                            "java.io.FileNotFoundException,java.io.IOException"
                        } else {
                            "java.nio.file.NoSuchFileException,java.nio.file.FileSystemException,java.io.IOException"
                        };
                        return Err(error(format!("{}{class}] {message}", crate::JVM_EXCEPTION_PREFIX)));
                    }
                    let absolute = std::fs::canonicalize(&local)
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or(local);
                    if kind == "jar" {
                        // The JVM bridge loads user classes from its jar directory.
                        crate::jvm_plugin::stage_jar(&absolute).map_err(error)?;
                    }
                    let uri = if kind == "jar" {
                        // Spark serves jars from the driver: spark://host:port/jars/name.
                        let name = absolute.rsplit('/').next().unwrap_or(&absolute);
                        let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
                            .map(|h| h.trim().to_owned())
                            .ok()
                            .filter(|h| !h.is_empty())
                            .unwrap_or_else(|| "localhost".to_owned());
                        let port = std::env::var("SPARK_RUST_CONNECT_ADDR")
                            .ok()
                            .and_then(|addr| addr.rsplit_once(':').map(|(_, port)| port.to_owned()))
                            .unwrap_or_else(|| "15002".to_owned());
                        format!("spark://{host}:{port}/jars/{name}")
                    } else {
                        format!("file:{absolute}")
                    };
                    if let Ok(mut resources) = RESOURCES.lock() {
                        if !resources.iter().any(|(k, u)| *k == kind && *u == uri) {
                            resources.push((kind.clone(), uri));
                        }
                    }
                }
                Ok(Some(self.string_rows(&[], Vec::new())?))
            }
            ("list", kind @ ("file" | "files" | "jar" | "jars" | "archive" | "archives")) => {
                let kind = kind.trim_end_matches('s');
                let wanted: Vec<String> = query
                    .split_whitespace()
                    .skip(2)
                    .map(|p| p.trim_matches(['\'', '"', ';']).to_owned())
                    .filter(|p| !p.is_empty())
                    .map(|p| if p.starts_with("file:") { p } else { format!("file:{p}") })
                    .collect();
                let rows = RESOURCES
                    .lock()
                    .map(|resources| {
                        resources
                            .iter()
                            .filter(|(k, uri)| {
                                // LIST JAR matches by file name, as Spark does.
                                let name = |u: &str| u.rsplit(['/', ':']).next().unwrap_or(u).to_owned();
                                k == kind
                                    && (wanted.is_empty()
                                        || wanted.contains(uri)
                                        || (kind == "jar" && wanted.iter().any(|w| name(w) == name(uri))))
                            })
                            .map(|(_, uri)| vec![uri.clone()])
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(Some(self.string_rows(&["Results"], rows)?))
            }
            ("insert", "overwrite") if self.restricted => {
                Err(crate::restricted_error("INSERT OVERWRITE DIRECTORY"))
            }
            ("insert", "overwrite") => {
                let mut i = 2;
                if word(i) == "local" {
                    i += 1;
                }
                if word(i) != "directory" {
                    return Ok(None);
                }
                i += 1;
                let mut path = None;
                if let Some(Token::SingleQuotedString(p) | Token::DoubleQuotedString(p)) =
                    located.get(i).map(|t| &t.token)
                {
                    path = Some(p.clone());
                    i += 1;
                }
                if word(i) != "using" {
                    if matches!(word(i).as_str(), "stored" | "row") {
                        return Err(error(
                            "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT] INSERT OVERWRITE DIRECTORY with the Hive format is not supported, if you want to enable it, please set \"spark.sql.catalogImplementation\" to \"hive\". SQLSTATE: 0A000".into(),
                        ));
                    }
                    return Ok(None);
                }
                let format = word(i + 1);
                i += 2;
                let mut options = Vec::new();
                if word(i) == "options" && matches!(located.get(i + 1).map(|t| &t.token), Some(Token::LParen)) {
                    i += 2;
                    let value = |t: Option<&Token>| match t {
                        Some(Token::SingleQuotedString(s) | Token::DoubleQuotedString(s)) => Some(s.clone()),
                        Some(Token::Word(w)) => Some(w.value.clone()),
                        Some(Token::Number(n, _)) => Some(n.clone()),
                        _ => None,
                    };
                    loop {
                        match located.get(i).map(|t| &t.token) {
                            Some(Token::RParen) => {
                                i += 1;
                                break;
                            }
                            Some(Token::Comma) => i += 1,
                            None => return Ok(None),
                            key => {
                                let Some(key) = value(key) else { return Ok(None) };
                                i += 1;
                                if matches!(located.get(i).map(|t| &t.token), Some(Token::Eq)) {
                                    i += 1;
                                }
                                let Some(v) = value(located.get(i).map(|t| &t.token)) else {
                                    return Ok(None);
                                };
                                i += 1;
                                options.push((key, v));
                            }
                        }
                    }
                }
                let path = match path.or_else(|| {
                    options.iter().find(|(k, _)| k.eq_ignore_ascii_case("path")).map(|(_, v)| v.clone())
                }) {
                    Some(path) => path,
                    None => return Ok(None),
                };
                let Some(start) = located.get(i) else {
                    return Ok(None);
                };
                // Byte offset of the query's first token.
                let line_start: usize = query
                    .split_inclusive('\n')
                    .take(start.span.start.line.saturating_sub(1) as usize)
                    .map(str::len)
                    .sum();
                let column = query[line_start..]
                    .char_indices()
                    .nth(start.span.start.column.saturating_sub(1) as usize)
                    .map(|(at, _)| at)
                    .unwrap_or(0);
                let select = query[line_start + column..].to_owned();
                self.execute_write_operation(&proto::WriteOperation {
                    input: Some(proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                            query: select,
                            ..Default::default()
                        })),
                    }),
                    source: Some(format),
                    save_type: Some(proto::write_operation::SaveType::Path(path)),
                    mode: proto::write_operation::SaveMode::Overwrite as i32,
                    options: options
                        .into_iter()
                        .filter(|(k, _)| !k.eq_ignore_ascii_case("path"))
                        .map(|(key, value)| proto::OrderedOption { key, value })
                        .collect(),
                    ..Default::default()
                })
                .await?;
                Ok(Some(self.string_rows(&[], Vec::new())?))
            }
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn parses_transform() {
        let t = super::parse_transform(
            "SELECT TRANSFORM(a) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS 'N' USING 'cat' AS (x) ROW FORMAT DELIMITED FIELDS TERMINATED BY '|' FROM t",
        )
        .unwrap()
        .unwrap();
        assert_eq!(t.delimiters(), (",".to_owned(), "|".to_owned()));
        assert_eq!(t.nulls(), ("N".to_owned(), "\\N".to_owned()));
        assert_eq!(t.rest, "FROM t");
        assert!(super::parse_transform("SELECT TRANSFORM(a) ROW FORMAT SERDE 'x' USING 'cat' FROM t").unwrap().is_err());
        assert_eq!(super::java_split("1|a", "|", 0), ["1", "|", "a", ""]);
        assert_eq!(super::java_split("1aa", "a", 0), ["1", "", ""]);
        assert_eq!(super::java_split("1\u{1}a\u{1}b", "\u{1}", 2), ["1", "a\u{1}b"]);
        let t = super::parse_transform("select transform(k, v) using 'cat' as (x int, y) from t where k > 1").unwrap().unwrap();
        assert_eq!(t.exprs, "k, v");
        assert_eq!(t.script, "cat");
        assert_eq!(t.columns, vec![("x".to_owned(), Some("int".to_owned())), ("y".to_owned(), None)]);
        assert_eq!(t.rest, "from t where k > 1");
        let t = super::parse_transform("select transform(k) using 'cat' as (x) from t order by x limit 2").unwrap().unwrap();
        assert_eq!((t.rest.as_str(), t.tail.as_str()), ("from t ", "order by x limit 2"));
        let t = super::parse_transform("SELECT TRANSFORM(*) USING 'cat' FROM t").unwrap().unwrap();
        assert!(t.columns.is_empty());
        let t = super::parse_transform("SELECT TRANSFORM(a) USING 'cat' AS p, q FROM t").unwrap().unwrap();
        assert_eq!(t.columns.len(), 2);
        assert!(super::parse_transform("select transform(array(1), x -> x)").is_none());
    }

    #[test]
    fn splits_view_schema_mode() {
        assert_eq!(
            super::split_view_schema_mode("create view v with schema type evolution as select 1").unwrap(),
            ("create view v  as select 1".to_owned(), "TYPE EVOLUTION".to_owned(), "v".to_owned(), false)
        );
        assert!(super::split_view_schema_mode("create view v as select 'with schema binding'").is_none());
        let (create, table, columns) =
            super::split_table_cluster_by("create table t (k int, v string) using parquet cluster by (k, v)").unwrap();
        assert_eq!(create.trim_end(), "create table t (k int, v string) using parquet");
        assert_eq!((table.as_str(), columns), ("t", vec!["k".to_owned(), "v".to_owned()]));
    }
}
