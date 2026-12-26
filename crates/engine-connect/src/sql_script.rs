//! Spark SQL scripting: `BEGIN ... END` compound statements with local
//! variables, IF / CASE / WHILE / REPEAT / LOOP / FOR, LEAVE / ITERATE and
//! EXIT handlers. The script's result is its last executed query's.

use std::future::Future;
use std::pin::Pin;

use datafusion::common::ScalarValue;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use engine_sql::NativeQuery;

use crate::sql_commands::offset_of;
use crate::{ConnectError, ConnectSession};

/// A statement's text and where it starts in the script.
#[derive(Debug, Clone)]
struct Text {
    sql: String,
    at: Location,
}

#[derive(Debug)]
enum Node {
    Statement(Text),
    Declare { name: String, text: Text },
    Block { label: Option<String>, body: Vec<Node>, handlers: Vec<Handler> },
    If { branches: Vec<(Text, Vec<Node>)>, otherwise: Vec<Node> },
    While { label: Option<String>, condition: Text, body: Vec<Node> },
    Repeat { label: Option<String>, body: Vec<Node>, until: Text },
    Loop { label: Option<String>, body: Vec<Node> },
    For { label: Option<String>, var: Option<String>, query: Text, body: Vec<Node> },
    Leave(String),
    Iterate(String),
}

#[derive(Debug)]
struct Handler {
    /// `sqlexception`, `not found`, `sqlstate:XXXXX` or an error condition.
    conditions: Vec<String>,
    body: Box<Node>,
}

fn scripting_error(line: u64, message: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "{}org.apache.spark.sql.exceptions.SqlScriptingException] {{LINE:{line}}} {message}",
        crate::JVM_EXCEPTION_PREFIX
    ))
}

struct Parser<'a> {
    sql: &'a str,
    tokens: Vec<TokenWithSpan>,
    labels: Vec<String>,
    depth: usize,
}

/// Nesting bound of compound statements (sqlparser's recursion limit is 50).
const MAX_DEPTH: usize = 50;

const LOOP_STARTS: [&str; 5] = ["begin", "while", "repeat", "loop", "for"];
const RESERVED_LABELS: [&str; 12] =
    ["inner", "join", "left", "right", "full", "cross", "natural", "anti", "semi", "on", "using", "lateral"];

impl Parser<'_> {
    fn word(&self, i: usize) -> String {
        match self.tokens.get(i).map(|t| &t.token) {
            Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
            _ => String::new(),
        }
    }

    fn text(&self, from: usize, to: usize) -> Text {
        let at = self.tokens.get(from).map_or(Location { line: 1, column: 1 }, |t| t.span.start);
        let sql = if from >= to {
            String::new()
        } else {
            self.sql[offset_of(self.sql, self.tokens[from].span.start)..offset_of(self.sql, self.tokens[to - 1].span.end)]
                .to_owned()
        };
        Text { sql, at }
    }

    fn syntax(&self, i: usize) -> ConnectError {
        let (token, at) = self.tokens.get(i).map_or(("end of input".to_owned(), Location { line: 1, column: 1 }), |t| {
            (t.token.to_string(), t.span.start)
        });
        ConnectError::UnsupportedPlan(format!(
            "[PARSE_SYNTAX_ERROR] Syntax error at or near '{token}'. SQLSTATE: 42601 (line {}, pos {})",
            at.line,
            at.column.saturating_sub(1)
        ))
    }

    fn expect(&self, i: usize, word: &str) -> Result<usize, ConnectError> {
        if self.word(i) == word { Ok(i + 1) } else { Err(self.syntax(i)) }
    }

    /// The first index from `i` whose word is in `stops`, outside
    /// parentheses and CASE ... END expressions.
    fn scan(&self, mut i: usize, stops: &[&str]) -> Result<usize, ConnectError> {
        let (mut parens, mut cases) = (0i32, 0i32);
        while i < self.tokens.len() {
            match &self.tokens[i].token {
                Token::LParen => parens += 1,
                Token::RParen => parens -= 1,
                Token::SemiColon if parens == 0 => return Err(self.syntax(i)),
                _ => {
                    let word = self.word(i);
                    if parens == 0 && cases == 0 && stops.contains(&word.as_str()) {
                        return Ok(i);
                    }
                    match word.as_str() {
                        "case" => cases += 1,
                        "end" if cases > 0 => cases -= 1,
                        _ => {}
                    }
                }
            }
            i += 1;
        }
        Err(self.syntax(i))
    }

    fn end_label(&self, i: usize, label: &Option<String>) -> usize {
        match label {
            Some(label) if self.word(i) == *label => i + 1,
            _ => i,
        }
    }

    /// Statements until one of `stops` (or the end of input).
    fn list(&mut self, mut i: usize, stops: &[&str]) -> Result<(Vec<Node>, usize), ConnectError> {
        let mut nodes = Vec::new();
        loop {
            while matches!(self.tokens.get(i).map(|t| &t.token), Some(Token::SemiColon)) {
                i += 1;
            }
            if i >= self.tokens.len() || stops.contains(&self.word(i).as_str()) {
                return Ok((nodes, i));
            }
            let (node, next) = self.statement(i)?;
            nodes.extend(node);
            i = next;
        }
    }

    fn block(&mut self, i: usize, label: Option<String>) -> Result<(Node, usize), ConnectError> {
        self.labels.push(label.clone().unwrap_or_default());
        let (nodes, i) = self.list(i, &["end"])?;
        self.labels.pop();
        let i = self.expect(i, "end")?;
        let mut body = Vec::new();
        let mut handlers = Vec::new();
        let mut declarations_done = false;
        for node in nodes {
            match node {
                Node::Block { label: None, body: inner, handlers: h } if inner.is_empty() && !h.is_empty() => {
                    handlers.extend(h);
                }
                Node::Declare { ref name, ref text } => {
                    if declarations_done {
                        return Err(scripting_error(
                            text.at.line,
                            &format!("[INVALID_VARIABLE_DECLARATION.ONLY_AT_BEGINNING] Invalid variable declaration. Variable `{name}` can only be declared at the beginning of the compound. SQLSTATE: 42K0M"),
                        ));
                    }
                    body.push(node);
                }
                other => {
                    declarations_done = true;
                    body.push(other);
                }
            }
        }
        Ok((Node::Block { label: label.clone(), body, handlers }, self.end_label(i, &label)))
    }

    fn statement(&mut self, i: usize) -> Result<(Option<Node>, usize), ConnectError> {
        if self.depth >= MAX_DEPTH {
            return Err(self.syntax(i));
        }
        self.depth += 1;
        let result = self.statement_at(i);
        self.depth -= 1;
        result
    }

    fn statement_at(&mut self, mut i: usize) -> Result<(Option<Node>, usize), ConnectError> {
        let mut label = None;
        if matches!(self.tokens.get(i + 1).map(|t| &t.token), Some(Token::Colon))
            && LOOP_STARTS.contains(&self.word(i + 2).as_str())
        {
            // ponytail: the join keywords Spark reserves; the full ANSI
            // reserved list would come from its grammar.
            if RESERVED_LABELS.contains(&self.word(i).as_str()) {
                return Err(self.syntax(i));
            }
            label = Some(self.word(i));
            i += 2;
        }
        let head = self.word(i);
        let with_label = |parser: &mut Self, label: &Option<String>| parser.labels.push(label.clone().unwrap_or_default());
        let node = match head.as_str() {
            "begin" => return self.block(i + 1, label).map(|(n, i)| (Some(n), i)),
            "declare" => {
                let w = self.word(i + 1);
                if w == "exit" || w == "continue" {
                    if w == "continue" {
                        return Err(scripting_error(
                            self.tokens[i].span.start.line,
                            "[UNSUPPORTED_FEATURE.CONTINUE_EXCEPTION_HANDLER] The feature is not supported: CONTINUE exception handler is not supported. Use EXIT handler. SQLSTATE: 0A000",
                        ));
                    }
                    let mut j = self.expect(i + 2, "handler")?;
                    j = self.expect(j, "for")?;
                    let mut conditions = Vec::new();
                    loop {
                        match self.word(j).as_str() {
                            "sqlexception" => {
                                conditions.push("sqlexception".to_owned());
                                j += 1;
                            }
                            "not" if self.word(j + 1) == "found" => {
                                conditions.push("not found".to_owned());
                                j += 2;
                            }
                            "sqlstate" => {
                                j += 1;
                                if self.word(j) == "value" {
                                    j += 1;
                                }
                                match self.tokens.get(j).map(|t| &t.token) {
                                    Some(Token::SingleQuotedString(s) | Token::DoubleQuotedString(s)) => {
                                        conditions.push(format!("sqlstate:{}", s.to_ascii_uppercase()));
                                        j += 1;
                                    }
                                    _ => return Err(self.syntax(j)),
                                }
                            }
                            _ => {
                                // An error condition such as DIVIDE_BY_ZERO (dotted for subclasses).
                                let start = j;
                                if !matches!(self.tokens.get(j).map(|t| &t.token), Some(Token::Word(_))) {
                                    return Err(self.syntax(j));
                                }
                                j += 1;
                                while matches!(self.tokens.get(j).map(|t| &t.token), Some(Token::Period))
                                    && matches!(self.tokens.get(j + 1).map(|t| &t.token), Some(Token::Word(_)))
                                {
                                    j += 2;
                                }
                                conditions.push(self.text(start, j).sql.to_ascii_uppercase());
                            }
                        }
                        if matches!(self.tokens.get(j).map(|t| &t.token), Some(Token::Comma)) {
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    let (body, j) = self.statement(j)?;
                    let body = body.ok_or_else(|| self.syntax(j))?;
                    let handler = Handler { conditions, body: Box::new(body) };
                    return Ok((Some(Node::Block { label: None, body: Vec::new(), handlers: vec![handler] }), j));
                }
                let end = self.end_of_statement(i);
                if self.word(i + 2) == "condition" {
                    // ponytail: a declared condition is accepted but never
                    // matches, as Spark 4.3 runs it (its handler does not fire).
                    return Ok((None, end));
                }
                let mut n = i + 1;
                if self.word(n) == "or" && self.word(n + 1) == "replace" {
                    n += 2;
                }
                if matches!(self.word(n).as_str(), "variable" | "var") {
                    n += 1;
                }
                Node::Declare { name: self.word(n), text: self.text(i, end) }
            }
            "if" => {
                let mut branches = Vec::new();
                let mut j = i;
                loop {
                    let then = self.scan(j + 1, &["then"])?;
                    let condition = self.text(j + 1, then);
                    let (body, next) = self.list(then + 1, &["elseif", "else", "end"])?;
                    branches.push((condition, body));
                    j = next;
                    if self.word(j) != "elseif" {
                        break;
                    }
                }
                let mut otherwise = Vec::new();
                if self.word(j) == "else" {
                    let (body, next) = self.list(j + 1, &["end"])?;
                    otherwise = body;
                    j = next;
                }
                j = self.expect(j, "end")?;
                return Ok((Some(Node::If { branches, otherwise }), self.expect(j, "if")?));
            }
            "case" => {
                let mut j = i + 1;
                let operand = if self.word(j) == "when" {
                    None
                } else {
                    let when = self.scan(j, &["when"])?;
                    let operand = self.text(j, when);
                    j = when;
                    Some(operand)
                };
                let mut branches = Vec::new();
                while self.word(j) == "when" {
                    let then = self.scan(j + 1, &["then"])?;
                    let mut condition = self.text(j + 1, then);
                    if let Some(operand) = &operand {
                        condition.sql = format!("({}) = ({})", operand.sql, condition.sql);
                    }
                    let (body, next) = self.list(then + 1, &["when", "else", "end"])?;
                    branches.push((condition, body));
                    j = next;
                }
                let mut otherwise = Vec::new();
                if self.word(j) == "else" {
                    let (body, next) = self.list(j + 1, &["end"])?;
                    otherwise = body;
                    j = next;
                }
                j = self.expect(j, "end")?;
                return Ok((Some(Node::If { branches, otherwise }), self.expect(j, "case")?));
            }
            "while" => {
                let open = self.scan(i + 1, &["do"])?;
                let condition = self.text(i + 1, open);
                with_label(self, &label);
                let (body, j) = self.list(open + 1, &["end"])?;
                self.labels.pop();
                let j = self.expect(self.expect(j, "end")?, "while")?;
                let j = self.end_label(j, &label);
                return Ok((Some(Node::While { label, condition, body }), j));
            }
            "repeat" => {
                with_label(self, &label);
                let (body, j) = self.list(i + 1, &["until"])?;
                self.labels.pop();
                let end = self.scan(j + 1, &["end"])?;
                let until = self.text(j + 1, end);
                let j = self.expect(end + 1, "repeat")?;
                let j = self.end_label(j, &label);
                return Ok((Some(Node::Repeat { label, body, until }), j));
            }
            "loop" => {
                with_label(self, &label);
                let (body, j) = self.list(i + 1, &["end"])?;
                self.labels.pop();
                let j = self.expect(self.expect(j, "end")?, "loop")?;
                let j = self.end_label(j, &label);
                return Ok((Some(Node::Loop { label, body }), j));
            }
            "for" => {
                let (var, start) = if self.word(i + 2) == "as" {
                    (Some(self.word(i + 1)), i + 3)
                } else {
                    (None, i + 1)
                };
                let open = self.scan(start, &["do"])?;
                let query = self.text(start, open);
                with_label(self, &label);
                let (body, j) = self.list(open + 1, &["end"])?;
                self.labels.pop();
                let j = self.expect(self.expect(j, "end")?, "for")?;
                let j = self.end_label(j, &label);
                return Ok((Some(Node::For { label, var, query, body }), j));
            }
            // Spark 4.3's script grammar has no SIGNAL / RESIGNAL.
            "signal" | "resignal" => return Err(self.syntax(i + 1)),
            "leave" | "iterate" => {
                let target = self.word(i + 1);
                if !self.labels.contains(&target) || target.is_empty() {
                    return Err(scripting_error(
                        self.tokens[i].span.start.line,
                        &format!(
                            "[INVALID_LABEL_USAGE.DOES_NOT_EXIST] The usage of the label {} is invalid. Label was used in the {} statement, but the label does not belong to any surrounding block. SQLSTATE: 42K0L",
                            target.to_ascii_uppercase(),
                            head.to_ascii_uppercase()
                        ),
                    ));
                }
                let node = if head == "leave" { Node::Leave(target) } else { Node::Iterate(target) };
                return Ok((Some(node), i + 2));
            }
            _ => {
                let end = self.end_of_statement(i);
                Node::Statement(self.text(i, end))
            }
        };
        Ok((Some(node), self.end_of_statement(i)))
    }

    fn end_of_statement(&self, i: usize) -> usize {
        (i..self.tokens.len())
            .find(|&j| matches!(self.tokens[j].token, Token::SemiColon))
            .unwrap_or(self.tokens.len())
    }
}

/// The script's top block; `None` when `sql` is not a script.
fn parse_script(sql: &str) -> Result<Option<Node>, ConnectError> {
    let head = sql.trim_start().get(..5).unwrap_or_default().to_ascii_lowercase();
    if head != "begin" && !sql.contains(':') {
        return Ok(None);
    }
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location() else {
        return Ok(None);
    };
    let tokens: Vec<TokenWithSpan> = tokens
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::EOF))
        .collect();
    let mut parser = Parser { sql, tokens, labels: Vec::new(), depth: 0 };
    let labelled = matches!(parser.tokens.get(1).map(|t| &t.token), Some(Token::Colon)) && parser.word(2) == "begin";
    if parser.word(0) != "begin" && !labelled {
        return Ok(None);
    }
    let (node, mut i) = parser.statement(0)?;
    while matches!(parser.tokens.get(i).map(|t| &t.token), Some(Token::SemiColon)) {
        i += 1;
    }
    if i < parser.tokens.len() {
        return Err(parser.syntax(i));
    }
    Ok(node)
}

enum Flow {
    Normal,
    Leave(String),
    Iterate(String),
}

#[derive(Default)]
struct Run {
    last: Option<NativeQuery>,
    /// Per open scope, the local variables and the values they shadow.
    frames: Vec<Vec<(String, Option<ScalarValue>)>>,
    /// FOR loop row names (`r` in `FOR r AS ...`).
    row_names: Vec<String>,
}

type Step<'a> = Pin<Box<dyn Future<Output = Result<Flow, ConnectError>> + Send + 'a>>;

/// `text` with the FOR row references `r.col` written as `col`.
fn without_row_names(text: &str, row_names: &[String]) -> String {
    if row_names.is_empty() {
        return text.to_owned();
    }
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, text).tokenize_with_location() else {
        return text.to_owned();
    };
    let mut out = String::new();
    let mut copied = 0;
    for window in tokens.windows(3) {
        let is_row = matches!(
            (&window[0].token, &window[1].token, &window[2].token),
            (Token::Word(row), Token::Period, Token::Word(_)) if row_names.contains(&row.value.to_ascii_lowercase())
        );
        if is_row {
            let start = offset_of(text, window[0].span.start);
            let column = offset_of(text, window[2].span.start);
            if start >= copied {
                out.push_str(&text[copied..start]);
                copied = column;
            }
        }
    }
    out.push_str(&text[copied..]);
    out
}

/// `error` with its `line L pos P` positions moved from the statement to the script.
fn in_script(error: ConnectError, at: Location) -> ConnectError {
    let message = match &error {
        ConnectError::Sql(e) => engine_sql::user_error_message(e),
        ConnectError::UnsupportedPlan(m) => m.clone(),
        ConnectError::Arrow(_) => return error,
    };
    let mut out = String::new();
    let mut rest = message.as_str();
    let mut changed = false;
    while let Some(found) = rest.find("line ") {
        out.push_str(&rest[..found]);
        let after = &rest[found + 5..];
        let digits = after.chars().take_while(char::is_ascii_digit).count();
        let line: Option<u64> = after[..digits].parse().ok();
        let separator = [" pos ", ", pos "].into_iter().find(|s| after[digits..].starts_with(s));
        match (line, separator) {
            (Some(line), Some(separator)) => {
                let tail = &after[digits + separator.len()..];
                let pos_digits = tail.chars().take_while(char::is_ascii_digit).count();
                let pos: u64 = tail[..pos_digits].parse().unwrap_or(0);
                let (line, pos) = if line == 1 {
                    (at.line, at.column.saturating_sub(1) + pos)
                } else {
                    (at.line + line - 1, pos)
                };
                out.push_str(&format!("line {line}{separator}{pos}"));
                rest = &tail[pos_digits..];
                changed = true;
            }
            _ => {
                out.push_str("line ");
                rest = after;
            }
        }
    }
    out.push_str(rest);
    if changed { ConnectError::UnsupportedPlan(out) } else { error }
}

fn sql_state(message: &str) -> Option<String> {
    let at = message.rfind("SQLSTATE: ")?;
    message.get(at + 10..at + 15).map(str::to_owned)
}

fn handles(handler: &Handler, error: &ConnectError) -> bool {
    let message = error.to_string();
    let state = sql_state(&message);
    let class = message
        .split_once('[')
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(class, _)| class.to_ascii_uppercase());
    handler.conditions.iter().any(|condition| match condition.as_str() {
        "sqlexception" => !state.as_deref().is_some_and(|s| s.starts_with("01") || s.starts_with("02")),
        "not found" => state.as_deref().is_some_and(|s| s.starts_with("02")),
        other => match other.strip_prefix("sqlstate:") {
            Some(expected) => state.as_deref() == Some(expected),
            None => class.as_deref().is_some_and(|c| c == other || c.starts_with(&format!("{other}."))),
        },
    })
}

fn is_query(sql: &str) -> bool {
    let head: String = sql
        .trim_start()
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '(')
        .collect::<String>()
        .to_ascii_lowercase();
    matches!(head.as_str(), "select" | "with" | "values" | "table" | "from") || head.starts_with('(')
}

/// Every statement and condition text of a script (`true`: a condition).
fn script_texts<'a>(node: &'a Node, out: &mut Vec<(&'a Text, bool)>) {
    let list = |nodes: &'a [Node], out: &mut Vec<(&'a Text, bool)>| {
        for node in nodes {
            script_texts(node, out);
        }
    };
    match node {
        Node::Statement(text) => out.push((text, false)),
        Node::Declare { .. } | Node::Leave(_) | Node::Iterate(_) => {}
        Node::Block { body, handlers, .. } => {
            list(body, out);
            for handler in handlers {
                script_texts(&handler.body, out);
            }
        }
        Node::If { branches, otherwise } => {
            for (condition, body) in branches {
                out.push((condition, true));
                list(body, out);
            }
            list(otherwise, out);
        }
        Node::While { condition, body, .. } => {
            out.push((condition, true));
            list(body, out);
        }
        Node::Repeat { body, until, .. } => {
            list(body, out);
            out.push((until, true));
        }
        Node::Loop { body, .. } => list(body, out),
        Node::For { query, body, .. } => {
            out.push((query, false));
            list(body, out);
        }
    }
}

/// A statement cut short: Spark, parsing the whole script, stops at the
/// token after it (the `;`).
fn after_statement_error(script: &str, text: &Text) -> Option<ConnectError> {
    let end = offset_of(script, text.at) + text.sql.len();
    let rest = script.get(end..)?;
    let start = end + rest.len() - rest.trim_start().len();
    let first = script[start..].chars().next()?;
    let token: String = if first.is_alphanumeric() || first == '_' {
        script[start..].chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect()
    } else {
        first.to_string()
    };
    let before = &script[..start];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or_default().chars().count();
    Some(ConnectError::UnsupportedPlan(format!(
        "[PARSE_SYNTAX_ERROR] Syntax error at or near '{token}'. SQLSTATE: 42601 (line {line}, pos {pos})"
    )))
}

/// Spark's script grammar has no `SET VAR`: its syntax error.
fn set_var_error(text: &Text) -> Option<ConnectError> {
    let sql = &text.sql;
    let lower = sql.to_ascii_lowercase();
    let words: Vec<&str> = lower.split_whitespace().take(2).collect();
    if words.first() != Some(&"set") || !matches!(words.get(1), Some(&"var") | Some(&"variable")) {
        return None;
    }
    let name_at = lower.find(words[1]).unwrap_or(0) + words[1].len();
    let offset = name_at + sql[name_at..].len() - sql[name_at..].trim_start().len();
    let token = sql[offset..].split(|c: char| !c.is_alphanumeric() && c != '_').next().unwrap_or_default();
    Some(ConnectError::UnsupportedPlan(format!(
        "[PARSE_SYNTAX_ERROR] Syntax error at or near '{token}': extra input '{token}'. SQLSTATE: 42601 (line {}, pos {})",
        text.at.line,
        text.at.column.saturating_sub(1) as usize + sql[..offset].chars().count()
    )))
}

impl ConnectSession {
    /// Runs `query` when it is a SQL script.
    pub(crate) async fn run_sql_script(&self, query: &str) -> Result<Option<NativeQuery>, ConnectError> {
        let Some(script) = parse_script(query)? else {
            return Ok(None);
        };
        // Spark refuses a script with a syntax error before running any of it.
        let mut texts = Vec::new();
        script_texts(&script, &mut texts);
        for (text, condition) in texts {
            if let Some(error) = set_var_error(text) {
                return Err(error);
            }
            let sql = without_row_names(&text.sql, &[]);
            let sql = if condition { format!("SELECT {sql}") } else { sql };
            if !condition && !is_query(&sql) {
                continue;
            }
            if let Err(error) = self.sql.sql(&sql).await {
                let message = engine_sql::user_error_message(&error);
                if message.starts_with("[PARSE_SYNTAX_ERROR]") {
                    if message.contains("at or near end of input") {
                        if let Some(error) = after_statement_error(query, text) {
                            return Err(error);
                        }
                    }
                    return Err(in_script(ConnectError::Sql(error), text.at));
                }
            }
        }
        let mut run = Run::default();
        let result = self.exec(&script, &mut run).await;
        // Locals never outlive the script, even when it fails.
        while let Some(frame) = run.frames.pop() {
            self.restore_frame(frame);
        }
        result?;
        match run.last {
            Some(last) => Ok(Some(last)),
            None => Ok(Some(self.sql.read_batches(
                std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                vec![Vec::new()],
            )?)),
        }
    }

    fn restore_frame(&self, frame: Vec<(String, Option<ScalarValue>)>) {
        for (name, shadowed) in frame.into_iter().rev() {
            self.restore_variable(&name, shadowed);
        }
    }

    async fn condition(&self, text: &Text, run: &Run) -> Result<bool, ConnectError> {
        let sql = without_row_names(&text.sql, &run.row_names);
        let value = self
            .select_row_value(&format!("SELECT {sql}"))
            .await
            .map_err(|e| in_script(e, text.at))?;
        match value {
            Some(ScalarValue::Boolean(value)) => Ok(value.unwrap_or(false)),
            None | Some(ScalarValue::Null) => Ok(false),
            Some(_) => Err(scripting_error(
                text.at.line,
                &format!(
                    "[INVALID_BOOLEAN_STATEMENT] Boolean statement is expected in the condition, but {} was found. SQLSTATE: 22546",
                    text.sql.to_ascii_uppercase()
                ),
            )),
        }
    }

    async fn statement(&self, text: &Text, run: &mut Run) -> Result<(), ConnectError> {
        // Tables an earlier statement created are visible to the next.
        self.sync_catalog_tables().await?;
        let mut sql = without_row_names(&text.sql, &run.row_names);
        let lower = sql.to_ascii_lowercase();
        let words: Vec<&str> = lower.split_whitespace().take(3).collect();
        if words.first() == Some(&"set") {
            if let Some(error) = set_var_error(text) {
                return Err(error);
            }
            if lower.contains('=') {
                sql = format!("SET VAR {}", sql.trim_start()[3..].trim_start());
            }
        }
        let result = Box::pin(self.run_sql(&sql)).await.map_err(|e| in_script(e, text.at))?;
        let batches = result.collect().await.map_err(|e| in_script(e.into(), text.at))?;
        if is_query(&sql) {
            let schema = std::sync::Arc::new(result.schema().as_arrow().clone());
            run.last = Some(self.sql.read_batches(schema, vec![batches])?);
        }
        Ok(())
    }

    fn exec<'a>(&'a self, node: &'a Node, run: &'a mut Run) -> Step<'a> {
        Box::pin(async move {
            match node {
                Node::Statement(text) => {
                    self.statement(text, run).await?;
                    Ok(Flow::Normal)
                }
                Node::Declare { name, text } => {
                    let shadowed = self.take_variable(name);
                    if let Some(frame) = run.frames.last_mut() {
                        frame.push((name.clone(), shadowed));
                    }
                    let sql = without_row_names(&text.sql, &run.row_names);
                    Box::pin(self.run_sql(&sql)).await.map_err(|e| in_script(e, text.at))?;
                    Ok(Flow::Normal)
                }
                Node::Block { label, body, handlers } => {
                    run.frames.push(Vec::new());
                    let mut flow = Ok(Flow::Normal);
                    for node in body {
                        match self.exec(node, run).await {
                            Ok(Flow::Normal) => {}
                            Ok(other) => {
                                flow = Ok(other);
                                break;
                            }
                            Err(error) => {
                                flow = match handlers.iter().find(|h| handles(h, &error)) {
                                    Some(handler) => self.exec(&handler.body, run).await,
                                    None => Err(error),
                                };
                                break;
                            }
                        }
                    }
                    if let Some(frame) = run.frames.pop() {
                        self.restore_frame(frame);
                    }
                    match flow? {
                        Flow::Leave(target) if Some(&target) == label.as_ref() => Ok(Flow::Normal),
                        other => Ok(other),
                    }
                }
                Node::If { branches, otherwise } => {
                    for (condition, body) in branches {
                        if self.condition(condition, run).await? {
                            return self.exec_list(body, run).await;
                        }
                    }
                    self.exec_list(otherwise, run).await
                }
                Node::While { label, condition, body } => {
                    while self.condition(condition, run).await? {
                        // Each iteration lets a cancelled operation stop the script.
                        tokio::task::yield_now().await;
                        if let Some(flow) = loop_flow(self.exec_list(body, run).await?, label) {
                            return Ok(flow);
                        }
                    }
                    Ok(Flow::Normal)
                }
                Node::Repeat { label, body, until } => loop {
                    tokio::task::yield_now().await;
                    if let Some(flow) = loop_flow(self.exec_list(body, run).await?, label) {
                        return Ok(flow);
                    }
                    if self.condition(until, run).await? {
                        return Ok(Flow::Normal);
                    }
                },
                Node::Loop { label, body } => loop {
                    tokio::task::yield_now().await;
                    if let Some(flow) = loop_flow(self.exec_list(body, run).await?, label) {
                        return Ok(flow);
                    }
                },
                Node::For { label, var, query, body } => {
                    let sql = without_row_names(&query.sql, &run.row_names);
                    let result = Box::pin(self.run_sql(&sql)).await.map_err(|e| in_script(e, query.at))?;
                    let batches = result.collect().await.map_err(|e| in_script(e.into(), query.at))?;
                    run.frames.push(Vec::new());
                    if let Some(var) = var {
                        run.row_names.push(var.clone());
                    }
                    let mut flow = Ok(Flow::Normal);
                    'rows: for batch in &batches {
                        for row in 0..batch.num_rows() {
                            tokio::task::yield_now().await;
                            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                                let name = field.name().to_ascii_lowercase();
                                let value = match ScalarValue::try_from_array(column, row) {
                                    Ok(value) => value,
                                    Err(error) => {
                                        flow = Err(error.into());
                                        break 'rows;
                                    }
                                };
                                let fresh = run.frames.last().is_some_and(|f| !f.iter().any(|(n, _)| *n == name));
                                if fresh {
                                    let shadowed = self.take_variable(&name);
                                    if let Some(frame) = run.frames.last_mut() {
                                        frame.push((name.clone(), shadowed));
                                    }
                                }
                                self.restore_variable(&name, Some(value));
                            }
                            match self.exec_list(body, run).await {
                                Ok(step) => {
                                    if let Some(step) = loop_flow(step, label) {
                                        flow = Ok(step);
                                        break 'rows;
                                    }
                                }
                                Err(error) => {
                                    flow = Err(error);
                                    break 'rows;
                                }
                            }
                        }
                    }
                    if var.is_some() {
                        run.row_names.pop();
                    }
                    if let Some(frame) = run.frames.pop() {
                        self.restore_frame(frame);
                    }
                    flow
                }
                Node::Leave(label) => Ok(Flow::Leave(label.clone())),
                Node::Iterate(label) => Ok(Flow::Iterate(label.clone())),
            }
        })
    }

    async fn exec_list(&self, nodes: &[Node], run: &mut Run) -> Result<Flow, ConnectError> {
        for node in nodes {
            match self.exec(node, run).await? {
                Flow::Normal => {}
                other => return Ok(other),
            }
        }
        Ok(Flow::Normal)
    }
}

/// A loop body's flow: `None` to run the next iteration, or the flow that
/// ends the loop (`Normal` for a LEAVE of this loop).
fn loop_flow(flow: Flow, label: &Option<String>) -> Option<Flow> {
    match flow {
        Flow::Normal => None,
        Flow::Iterate(target) if Some(&target) == label.as_ref() => None,
        Flow::Leave(target) if Some(&target) == label.as_ref() => Some(Flow::Normal),
        other => Some(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_scripts() {
        let script = parse_script(
            "BEGIN DECLARE n INT DEFAULT 0; w: WHILE n < 6 DO SET n = n + 1; IF n % 2 = 0 THEN ITERATE w; END IF; END WHILE; SELECT CASE WHEN n > 1 THEN 1 END; END",
        )
        .unwrap()
        .unwrap();
        let Node::Block { body, .. } = script else { panic!() };
        assert!(matches!(&body[0], Node::Declare { name, .. } if name == "n"));
        assert!(matches!(&body[1], Node::While { label: Some(l), body, .. } if l == "w" && body.len() == 2));
        assert!(matches!(&body[2], Node::Statement(t) if t.sql == "SELECT CASE WHEN n > 1 THEN 1 END"));
        assert!(parse_script("SELECT 1").unwrap().is_none());
        let error = parse_script("BEGIN SELECT 1; DECLARE y INT; END").unwrap_err().to_string();
        assert!(error.contains("ONLY_AT_BEGINNING"), "{error}");
        let error = parse_script("BEGIN LEAVE nolabel; END").unwrap_err().to_string();
        assert!(error.contains("label NOLABEL is invalid. Label was used in the LEAVE"), "{error}");
        assert_eq!(without_row_names("SET x = x + r.d", &["r".into()]), "SET x = x + d");
    }
}
