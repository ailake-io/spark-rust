//! Spark 4.3.0's function registry as Spark shows it, and the SQL function
//! commands (`CREATE/DROP FUNCTION`, `SHOW FUNCTIONS`, `DESCRIBE FUNCTION`).
//!
//! `spark_functions_4_3_0.json` was generated from a Spark 4.3.0 server:
//! `SHOW SYSTEM FUNCTIONS`, then `DESCRIBE FUNCTION EXTENDED` and
//! `Catalog.listFunctions()` for each name.

use std::collections::HashMap;
use std::sync::OnceLock;

/// One builtin function: `DESCRIBE FUNCTION EXTENDED` rows and the
/// `listFunctions` class and description.
pub(crate) struct BuiltinFunction {
    pub name: String,
    pub describe: Vec<String>,
    pub class_name: Option<String>,
    pub description: Option<String>,
}

struct Registry {
    functions: Vec<BuiltinFunction>,
    by_name: HashMap<String, usize>,
}

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let entries: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("spark_functions_4_3_0.json"))
                .expect("embedded Spark function registry is valid JSON");
        let text = |entry: &serde_json::Value, key: &str| {
            entry.get(key).and_then(|v| v.as_str()).map(str::to_owned)
        };
        let functions = entries
            .iter()
            .map(|entry| BuiltinFunction {
                name: text(entry, "name").unwrap_or_default(),
                describe: entry
                    .get("describe")
                    .and_then(|v| v.as_array())
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect(),
                class_name: text(entry, "class"),
                description: text(entry, "description"),
            })
            .collect::<Vec<_>>();
        let by_name = functions
            .iter()
            .enumerate()
            .map(|(index, function)| (function.name.to_ascii_lowercase(), index))
            .collect();
        Registry { functions, by_name }
    })
}

/// Builtin functions in `SHOW SYSTEM FUNCTIONS` order.
pub(crate) fn builtins() -> &'static [BuiltinFunction] {
    &registry().functions
}

pub(crate) fn builtin(name: &str) -> Option<&'static BuiltinFunction> {
    let registry = registry();
    registry
        .by_name
        .get(&name.to_ascii_lowercase())
        .map(|index| &registry.functions[*index])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShowScope {
    User,
    System,
    All,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FunctionStatement {
    Create {
        replace: bool,
        temporary: bool,
        if_not_exists: bool,
        /// Qualifier parts before the name (`db.f` → `["db"]`).
        qualifier: Vec<String>,
        name: String,
        class_name: String,
        resources: Vec<(String, String)>,
    },
    Drop {
        temporary: bool,
        if_exists: bool,
        qualifier: Vec<String>,
        name: String,
    },
    Show {
        scope: ShowScope,
        database: Option<String>,
        pattern: Option<String>,
    },
    Describe {
        extended: bool,
        qualifier: Vec<String>,
        name: String,
        /// Character offset of the name in the statement (error position).
        position: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    /// Backquoted identifier.
    Quoted(String),
    Str(String),
    Symbol(String),
}

/// Tokens with their character offsets.
fn tokenize(sql: &str) -> Option<Vec<(Token, usize)>> {
    let chars = sql.chars().collect::<Vec<_>>();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let start = i;
        if c.is_whitespace() {
            i += 1;
        } else if c == '`' || c == '\'' || c == '"' {
            let mut text = String::new();
            i += 1;
            loop {
                let next = *chars.get(i)?;
                if next == c {
                    if chars.get(i + 1) == Some(&c) {
                        text.push(c);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                if next == '\\' && c != '`' {
                    text.push(*chars.get(i + 1)?);
                    i += 2;
                    continue;
                }
                text.push(next);
                i += 1;
            }
            tokens.push((
                if c == '`' {
                    Token::Quoted(text)
                } else {
                    Token::Str(text)
                },
                start,
            ));
        } else if c.is_alphanumeric() || c == '_' {
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            tokens.push((Token::Word(chars[start..i].iter().collect()), start));
        } else if c == '.' || c == ',' || c == ';' {
            tokens.push((Token::Symbol(c.to_string()), start));
            i += 1;
        } else {
            // Operator names (`!=`, `<=>`, `+`) for DESCRIBE FUNCTION.
            while i < chars.len()
                && !chars[i].is_whitespace()
                && !chars[i].is_alphanumeric()
                && !matches!(chars[i], '`' | '\'' | '"' | '.' | ',' | ';' | '_')
            {
                i += 1;
            }
            tokens.push((Token::Symbol(chars[start..i].iter().collect()), start));
        }
    }
    Some(tokens)
}

struct Cursor {
    tokens: Vec<(Token, usize)>,
    at: usize,
}

impl Cursor {
    fn keyword(&mut self, word: &str) -> bool {
        match self.tokens.get(self.at) {
            Some((Token::Word(w), _)) if w.eq_ignore_ascii_case(word) => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    fn keywords(&mut self, words: &[&str]) -> bool {
        let saved = self.at;
        if words.iter().all(|word| self.keyword(word)) {
            return true;
        }
        self.at = saved;
        false
    }

    fn symbol(&mut self, symbol: &str) -> bool {
        match self.tokens.get(self.at) {
            Some((Token::Symbol(s), _)) if s == symbol => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    fn string(&mut self) -> Option<String> {
        match self.tokens.get(self.at) {
            Some((Token::Str(s), _)) => {
                self.at += 1;
                Some(s.clone())
            }
            _ => None,
        }
    }

    fn identifier(&mut self) -> Option<(String, usize)> {
        match self.tokens.get(self.at) {
            Some((Token::Word(w), position)) | Some((Token::Quoted(w), position)) => {
                self.at += 1;
                Some((w.clone(), *position))
            }
            _ => None,
        }
    }

    /// `a.b.c` → (["a", "b"], "c", offset of `a`).
    fn qualified(&mut self) -> Option<(Vec<String>, String, usize)> {
        let (first, position) = self.identifier()?;
        let mut parts = vec![first];
        while self.symbol(".") {
            parts.push(self.identifier()?.0);
        }
        let name = parts.pop()?;
        Some((parts, name, position))
    }

    fn done(&mut self) -> bool {
        self.symbol(";");
        self.at == self.tokens.len()
    }
}

/// Parse a function command; `None` when `sql` is not one. `Err` carries
/// Spark's parse-time errors.
pub(crate) fn parse(sql: &str) -> Option<Result<FunctionStatement, String>> {
    let tokens = tokenize(sql)?;
    let mut c = Cursor { tokens, at: 0 };
    if c.keyword("CREATE") {
        let replace = c.keywords(&["OR", "REPLACE"]);
        let temporary = c.keyword("TEMPORARY");
        if !c.keyword("FUNCTION") {
            return None;
        }
        let if_not_exists = c.keywords(&["IF", "NOT", "EXISTS"]);
        let (qualifier, name, _) = c.qualified()?;
        if !c.keyword("AS") {
            return None;
        }
        let class_name = c.string()?;
        let mut resources = Vec::new();
        if c.keyword("USING") {
            loop {
                let kind = ["JAR", "FILE", "ARCHIVE"]
                    .into_iter()
                    .find(|kind| c.keyword(kind))?;
                resources.push((kind.to_ascii_lowercase(), c.string()?));
                if !c.symbol(",") {
                    break;
                }
            }
        }
        if !c.done() {
            return None;
        }
        if replace && if_not_exists {
            return Some(Err("[INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE] Invalid SQL syntax: Cannot create a routine with both IF NOT EXISTS and REPLACE specified. SQLSTATE: 42000".into()));
        }
        if temporary && if_not_exists {
            return Some(Err("[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS] Invalid SQL syntax: CREATE TEMPORARY FUNCTION with IF NOT EXISTS is not allowed. SQLSTATE: 42000".into()));
        }
        if temporary {
            if let Some(error) = temp_qualifier_error(&qualifier, &name) {
                return Some(Err(error));
            }
        }
        return Some(Ok(FunctionStatement::Create {
            replace,
            temporary,
            if_not_exists,
            qualifier: session_stripped(temporary, qualifier),
            name,
            class_name,
            resources,
        }));
    }
    if c.keyword("DROP") {
        let temporary = c.keyword("TEMPORARY");
        if !c.keyword("FUNCTION") {
            return None;
        }
        let if_exists = c.keywords(&["IF", "EXISTS"]);
        let (qualifier, name, _) = c.qualified()?;
        if !c.done() {
            return None;
        }
        if temporary {
            if let Some(error) = temp_qualifier_error(&qualifier, &name) {
                return Some(Err(error));
            }
        }
        return Some(Ok(FunctionStatement::Drop {
            temporary,
            if_exists,
            qualifier: session_stripped(temporary, qualifier),
            name,
        }));
    }
    if c.keyword("SHOW") {
        let scope = if c.keyword("USER") {
            ShowScope::User
        } else if c.keyword("SYSTEM") {
            ShowScope::System
        } else {
            c.keyword("ALL");
            ShowScope::All
        };
        if !c.keyword("FUNCTIONS") {
            return None;
        }
        let database = if c.keyword("FROM") || c.keyword("IN") {
            let (mut qualifier, name, _) = c.qualified()?;
            qualifier.push(name);
            Some(qualifier.pop()?)
        } else {
            None
        };
        let like = c.keyword("LIKE");
        let pattern = match c.string() {
            Some(pattern) => Some(pattern),
            None if like => return None,
            None => c.qualified().map(|(mut parts, name, _)| {
                parts.push(name);
                parts.join(".")
            }),
        };
        if !c.done() {
            return None;
        }
        return Some(Ok(FunctionStatement::Show {
            scope,
            database,
            pattern,
        }));
    }
    if c.keyword("DESCRIBE") || c.keyword("DESC") {
        if !c.keyword("FUNCTION") {
            return None;
        }
        let extended = c.keyword("EXTENDED");
        let (qualifier, name, position) = match c.tokens.get(c.at).cloned() {
            Some((Token::Str(text), position)) | Some((Token::Symbol(text), position))
                if text != "." && text != "," && text != ";" =>
            {
                c.at += 1;
                (Vec::new(), text, position)
            }
            _ => c.qualified()?,
        };
        if !c.done() {
            return None;
        }
        return Some(Ok(FunctionStatement::Describe {
            extended,
            qualifier,
            name,
            position,
        }));
    }
    None
}

/// Temporary objects may only be qualified with SESSION or SYSTEM.SESSION.
fn temp_qualifier_error(qualifier: &[String], name: &str) -> Option<String> {
    let lower = qualifier
        .iter()
        .map(|part| part.to_ascii_lowercase())
        .collect::<Vec<_>>();
    let allowed = lower.is_empty() || lower == ["session"] || lower == ["system", "session"];
    (!allowed).then(|| {
        format!(
            "[INVALID_TEMP_OBJ_QUALIFIER] Temporary FUNCTION `{name}` cannot be qualified with {}. Temporary objects can only be qualified with SESSION or SYSTEM.SESSION. SQLSTATE: 42602",
            qualifier
                .iter()
                .map(|part| format!("`{part}`"))
                .collect::<Vec<_>>()
                .join(".")
        )
    })
}

fn session_stripped(temporary: bool, qualifier: Vec<String>) -> Vec<String> {
    if temporary { Vec::new() } else { qualifier }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_function_commands() {
        assert_eq!(
            parse("create or replace function db.f as 'a.B' using jar '/x.jar', file 'y'"),
            Some(Ok(FunctionStatement::Create {
                replace: true,
                temporary: false,
                if_not_exists: false,
                qualifier: vec!["db".into()],
                name: "f".into(),
                class_name: "a.B".into(),
                resources: vec![("jar".into(), "/x.jar".into()), ("file".into(), "y".into())],
            }))
        );
        assert!(matches!(
            parse("create temporary function if not exists f as 'x'"),
            Some(Err(e)) if e.contains("CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS")
        ));
        assert!(matches!(
            parse("create temporary function default.t as 'x'"),
            Some(Err(e)) if e.contains("`t` cannot be qualified with `default`")
        ));
        assert_eq!(
            parse("SHOW USER FUNCTIONS IN db LIKE 'f*'"),
            Some(Ok(FunctionStatement::Show {
                scope: ShowScope::User,
                database: Some("db".into()),
                pattern: Some("f*".into()),
            }))
        );
        assert!(matches!(
            parse("describe function extended `!=`"),
            Some(Ok(FunctionStatement::Describe { extended: true, ref name, .. })) if name == "!="
        ));
        assert!(matches!(
            parse("desc function +"),
            Some(Ok(FunctionStatement::Describe { ref name, position: 14, .. })) if name == "+"
        ));
        assert_eq!(parse("select 1"), None);
        assert_eq!(parse("drop table t"), None);
        assert!(builtin("UPPER").is_some_and(|f| f.describe.len() == 4));
    }
}
