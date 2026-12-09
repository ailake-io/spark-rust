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

    pub fn min_token_length(&self) -> usize {
        self.min_token_length
    }

    pub fn with_to_lowercase(mut self, to_lowercase: bool) -> Self {
        self.to_lowercase = to_lowercase;
        self
    }

    pub fn to_lowercase(&self) -> bool {
        self.to_lowercase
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

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Tokenize one string, returning a plan/execution error for invalid regexes.
    pub fn transform(&self, input: &str) -> Result<Vec<String>, RegexTokenizerError> {
        let lowered;
        let input = if self.to_lowercase {
            lowered = lowercase(input, self.locale.as_deref());
            lowered.as_str()
        } else {
            input
        };
        let regex = Regex::new(&self.pattern)
            .map_err(|error| RegexTokenizerError::InvalidPattern(error.to_string()))?;
        let tokens = if self.gaps {
            split_on_matches(input, &regex)?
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
