//! Local Rust core for Spark ML's RegexTokenizer.

use fancy_regex::Regex;
use std::fmt;

use crate::locale::lowercase;

/// Errors returned by the local RegexTokenizer configuration and transform.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegexTokenizerError {
    InvalidMinTokenLength(i32),
    InvalidColumnName(&'static str),
    InvalidPattern(String),
    RegexExecution(String),
    Persistence(String),
}

impl fmt::Display for RegexTokenizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMinTokenLength(value) => write!(
                f,
                "RegexTokenizer minTokenLength must be greater than or equal to zero, received {value}"
            ),
            Self::InvalidColumnName(param) => {
                write!(f, "RegexTokenizer {param} must be a non-empty column name")
            }
            Self::InvalidPattern(pattern) => {
                write!(f, "RegexTokenizer pattern is invalid: {pattern}")
            }
            Self::RegexExecution(error) => {
                write!(f, "RegexTokenizer pattern execution failed: {error}")
            }
            Self::Persistence(detail) => {
                write!(f, "RegexTokenizer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for RegexTokenizerError {}

/// Local string core for Spark ML RegexTokenizer.
///
/// Defaults match Spark 4.3.0: split on `\\s+`, discard tokens shorter than
/// one UTF-16 code unit, and lowercase before processing. Spark's DataFrame
/// schema, metadata, Params persistence, JVM regex details and non-Turkic
/// locale-specific lowercasing remain outside this local core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegexTokenizer {
    uid: String,
    pattern: String,
    gaps: bool,
    min_token_length: usize,
    to_lowercase: bool,
    input_col: String,
    output_col: String,
    locale: Option<String>,
}

impl Default for RegexTokenizer {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("RegexTokenizer"),
            pattern: r"\s+".to_owned(),
            gaps: true,
            min_token_length: 1,
            to_lowercase: true,
            input_col: String::new(),
            output_col: String::new(),
            locale: None,
        }
    }
}

impl RegexTokenizer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_pattern(mut self, pattern: impl Into<String>) -> Self {
        self.pattern = pattern.into();
        self
    }

    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    pub fn with_gaps(mut self, gaps: bool) -> Self {
        self.gaps = gaps;
        self
    }

    pub fn gaps(&self) -> bool {
        self.gaps
    }

    pub fn with_min_token_length(
        mut self,
        min_token_length: i32,
    ) -> Result<Self, RegexTokenizerError> {
        self.min_token_length = usize::try_from(min_token_length)
            .map_err(|_| RegexTokenizerError::InvalidMinTokenLength(min_token_length))?;
        Ok(self)
    }

    pub fn with_to_lowercase(mut self, to_lowercase: bool) -> Self {
        self.to_lowercase = to_lowercase;
        self
    }

    /// Set the locale used when `toLowercase` is enabled. Turkish and
    /// Azerbaijani `I` rules are supported; other JVM locale mappings are not.
    pub fn with_locale(mut self, locale: impl Into<String>) -> Self {
        self.locale = Some(locale.into());
        self
    }

    pub fn locale(&self) -> Option<&str> {
        self.locale.as_deref()
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn min_token_length(&self) -> usize {
        self.min_token_length
    }

    pub fn to_lowercase(&self) -> bool {
        self.to_lowercase
    }

    /// Write in Spark 4.3.0's `RegexTokenizer` layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RegexTokenizerError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if !self.gaps {
            param_map.insert("gaps".to_string(), serde_json::Value::Bool(false));
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.min_token_length != 1 {
            param_map.insert(
                "minTokenLength".to_string(),
                serde_json::json!(self.min_token_length as i64),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        param_map.insert(
            "pattern".to_string(),
            serde_json::Value::String(self.pattern.clone()),
        );
        if !self.to_lowercase {
            param_map.insert("toLowercase".to_string(), serde_json::Value::Bool(false));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("gaps".to_string(), serde_json::Value::Bool(true));
        default_map.insert("minTokenLength".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert(
            "pattern".to_string(),
            serde_json::Value::String("\\s+".to_string()),
        );
        default_map.insert("toLowercase".to_string(), serde_json::Value::Bool(true));
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.RegexTokenizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(RegexTokenizerError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RegexTokenizerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.RegexTokenizer",
        )
        .map_err(RegexTokenizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RegexTokenizer")
            } else {
                uid
            },
            pattern: text("pattern").unwrap_or_else(|| r"\s+".to_string()),
            gaps: params.get("gaps").and_then(|v| v.as_bool()).unwrap_or(true),
            min_token_length: params
                .get("minTokenLength")
                .and_then(|v| v.as_i64())
                .map(|v| v.max(0) as usize)
                .unwrap_or(1),
            to_lowercase: params
                .get("toLowercase")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
            input_col: text("inputCol").unwrap_or_else(|| "sentence".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "words".to_string()),
            locale: None,
        })
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Tokenize one string, returning a plan/execution error for invalid regexes.
    pub fn transform(&self, input: &str) -> Result<Vec<String>, RegexTokenizerError> {
        let regex = self.compile_pattern()?;
        self.transform_with_compiled_regex(input, &regex)
    }

    /// Compile this pattern with Java `Pattern`'s default ASCII semantics for
    /// `\s`, which Spark uses unless Unicode character classes are enabled.
    pub fn compile_pattern(&self) -> Result<Regex, RegexTokenizerError> {
        Regex::new(&java_regex_compat_pattern(&self.pattern))
            .map_err(|error| RegexTokenizerError::InvalidPattern(error.to_string()))
    }

    /// Tokenize using a precompiled pattern. Batch execution paths can compile
    /// once per configured pattern instead of once for every input row.
    pub fn transform_with_compiled_regex(
        &self,
        input: &str,
        regex: &Regex,
    ) -> Result<Vec<String>, RegexTokenizerError> {
        let lowered;
        let input = if self.to_lowercase {
            lowered = lowercase(input, self.locale.as_deref());
            lowered.as_str()
        } else {
            input
        };
        let tokens = if self.gaps {
            split_on_matches(input, regex)?
        } else {
            regex
                .find_iter(input)
                .map(|matched| {
                    matched
                        .map(|matched| matched.as_str().to_owned())
                        .map_err(|error| RegexTokenizerError::RegexExecution(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        Ok(tokens
            .into_iter()
            .filter(|token| token.encode_utf16().count() >= self.min_token_length)
            .collect())
    }

    pub fn validate_columns(
        &self,
        string_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), RegexTokenizerError> {
        if self.input_col.is_empty() || !string_columns.contains(&self.input_col.as_str()) {
            return Err(RegexTokenizerError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(RegexTokenizerError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }
}

fn split_on_matches(input: &str, regex: &Regex) -> Result<Vec<String>, RegexTokenizerError> {
    let mut tokens = Vec::new();
    let mut start = 0;
    let mut split = false;
    for result in regex.find_iter(input) {
        let matched =
            result.map_err(|error| RegexTokenizerError::RegexExecution(error.to_string()))?;
        // Match Java Pattern.split's rule: ignore a zero-width match at the
        // beginning of the input.
        if !split && start == 0 && matched.start() == 0 && matched.end() == 0 {
            continue;
        }
        tokens.push(input[start..matched.start()].to_owned());
        start = matched.end();
        split = true;
    }
    if !split {
        return Ok(vec![input.to_owned()]);
    }
    tokens.push(input[start..].to_owned());
    // Pattern.split with its default zero limit discards trailing empty tokens.
    while tokens.last().is_some_and(String::is_empty) {
        tokens.pop();
    }
    Ok(tokens)
}

fn java_regex_compat_pattern(pattern: &str) -> String {
    const JAVA_ASCII_SPACE_CLASS: &str = r"[\x20\t\n\x0B\x0C\r]";
    const JAVA_ASCII_SPACE_CLASS_CONTENT: &str = r"\x20\t\n\x0B\x0C\r";

    let mut converted = String::with_capacity(pattern.len());
    let mut in_character_class = false;
    let mut escaped = false;
    for character in pattern.chars() {
        if escaped {
            if character == 's' {
                converted.push_str(if in_character_class {
                    JAVA_ASCII_SPACE_CLASS_CONTENT
                } else {
                    JAVA_ASCII_SPACE_CLASS
                });
            } else {
                converted.push('\\');
                converted.push(character);
            }
            escaped = false;
            continue;
        }
        match character {
            '\\' => escaped = true,
            '[' => {
                in_character_class = true;
                converted.push(character);
            }
            ']' => {
                in_character_class = false;
                converted.push(character);
            }
            _ => converted.push(character),
        }
    }
    if escaped {
        converted.push('\\');
    }
    converted
}
