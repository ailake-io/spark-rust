//! Local Rust cores for Spark's basic text feature transformers.

use std::fmt;

use crate::locale::lowercase;

/// Configuration errors for the local Tokenizer and NGram cores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextFeatureError {
    InvalidN(usize),
    InvalidColumnName(&'static str),
    Persistence(String),
}

impl fmt::Display for TextFeatureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidN(n) => write!(f, "NGram n must be at least 1, received {n}"),
            Self::InvalidColumnName(param) => {
                write!(f, "text feature {param} must be a non-empty column name")
            }
            Self::Persistence(detail) => {
                write!(f, "text feature persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for TextFeatureError {}

/// Local string tokenizer matching Spark ML's default whitespace split.
///
/// Spark's DataFrame schema, `UnaryTransformer`, metadata, Params persistence,
/// and non-Turkic JDK locale-specific lowercasing are outside this local string core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tokenizer {
    uid: String,
    input_col: String,
    output_col: String,
    locale: Option<String>,
}

impl Default for Tokenizer {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("Tokenizer"),
            input_col: String::new(),
            output_col: String::new(),
            locale: None,
        }
    }
}

impl Tokenizer {
    pub fn new() -> Self {
        Self::default()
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

    /// Write in Spark 4.3.0's `Tokenizer` transformer layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), TextFeatureError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Tokenizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(TextFeatureError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, TextFeatureError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Tokenizer",
        )
        .map_err(TextFeatureError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("Tokenizer")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "sentence".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "words".to_string()),
            locale: None,
        })
    }

    /// Set the locale used for lowercase conversion. Turkish and Azerbaijani
    /// `I` rules are supported; other locale-specific JVM mappings are not.
    pub fn with_locale(mut self, locale: impl Into<String>) -> Self {
        self.locale = Some(locale.into());
        self
    }

    pub fn locale(&self) -> Option<&str> {
        self.locale.as_deref()
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Split on each Java-regex `\\s` character (Spark does not group adjacent
    /// whitespace), retaining leading/interior empties and dropping trailing
    /// empties like `String.split`.
    pub fn transform(&self, input: &str) -> Vec<String> {
        split_spark_whitespace(&lowercase(input, self.locale.as_deref()))
    }

    /// Validate names and the caller-provided string/existing-column sets.
    pub fn validate_columns(
        &self,
        string_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), TextFeatureError> {
        validate_columns(
            &self.input_col,
            &self.output_col,
            string_columns,
            existing_columns,
        )
    }
}

/// Local sliding-window N-gram transformer over a sequence of strings.
///
/// Spark's default is a bigram. Windows shorter than `n` produce no output;
/// each output joins exactly `n` adjacent tokens with one ASCII space. Null
/// string entries become the literal `null`, matching Scala's `mkString`.
/// The DataFrame transformer and output metadata remain outside this core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NGram {
    uid: String,
    n: usize,
    input_col: String,
    output_col: String,
}

impl Default for NGram {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("NGram"),
            n: 2,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl NGram {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_n(mut self, n: usize) -> Result<Self, TextFeatureError> {
        if n == 0 {
            return Err(TextFeatureError::InvalidN(n));
        }
        self.n = n;
        Ok(self)
    }

    pub fn n(&self) -> usize {
        self.n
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

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `NGram` transformer layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), TextFeatureError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if self.n != 2 {
            param_map.insert("n".to_string(), serde_json::json!(self.n as i64));
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("n".to_string(), serde_json::json!(2_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.NGram",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(TextFeatureError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, TextFeatureError> {
        let (uid, params) =
            crate::spark_ml_load_metadata_only(path.as_ref(), "org.apache.spark.ml.feature.NGram")
                .map_err(TextFeatureError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("NGram")
            } else {
                uid
            },
            n: params.get("n").and_then(|v| v.as_i64()).unwrap_or(2).max(1) as usize,
            input_col: text("inputCol").unwrap_or_else(|| "words".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "ngrams".to_string()),
        })
    }

    /// Produce all complete adjacent windows of `n` tokens.
    pub fn transform(&self, input: &[String]) -> Vec<String> {
        input
            .windows(self.n)
            .map(|window| window.join(" "))
            .collect()
    }

    /// Transform a nullable array, propagating a null array and stringifying
    /// null entries as Spark's NGram does.
    pub fn transform_nullable(&self, input: Option<&[Option<String>]>) -> Option<Vec<String>> {
        input.map(|input| {
            let tokens = input
                .iter()
                .map(|token| token.clone().unwrap_or_else(|| "null".to_owned()))
                .collect::<Vec<_>>();
            self.transform(&tokens)
        })
    }

    pub fn validate_columns(
        &self,
        string_array_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), TextFeatureError> {
        validate_columns(
            &self.input_col,
            &self.output_col,
            string_array_columns,
            existing_columns,
        )
    }
}

fn validate_columns(
    input_col: &str,
    output_col: &str,
    valid_input_columns: &[&str],
    existing_columns: &[&str],
) -> Result<(), TextFeatureError> {
    if input_col.is_empty() || !valid_input_columns.contains(&input_col) {
        return Err(TextFeatureError::InvalidColumnName("inputCol"));
    }
    if output_col.is_empty() || existing_columns.contains(&output_col) {
        return Err(TextFeatureError::InvalidColumnName("outputCol"));
    }
    Ok(())
}

fn split_spark_whitespace(input: &str) -> Vec<String> {
    if input.is_empty() {
        return vec![String::new()];
    }

    let mut tokens = Vec::new();
    let mut start = 0;
    for (index, character) in input.char_indices() {
        if is_java_regex_whitespace(character) {
            tokens.push(input[start..index].to_owned());
            start = index + character.len_utf8();
        }
    }
    tokens.push(input[start..].to_owned());
    while tokens.last().is_some_and(String::is_empty) {
        tokens.pop();
    }
    tokens
}

fn is_java_regex_whitespace(character: char) -> bool {
    matches!(
        character,
        ' ' | '\t' | '\n' | '\u{000B}' | '\u{000C}' | '\r'
    )
}
