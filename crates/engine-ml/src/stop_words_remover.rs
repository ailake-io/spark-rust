//! Local Rust core for Spark ML's StopWordsRemover.

use std::collections::HashSet;
use std::fmt;

use crate::locale::lowercase;

const SUPPORTED_LANGUAGES: &[&str] = &[
    "danish",
    "dutch",
    "english",
    "finnish",
    "french",
    "german",
    "hungarian",
    "italian",
    "norwegian",
    "portuguese",
    "russian",
    "spanish",
    "swedish",
    "turkish",
];
const ENGLISH_STOP_WORDS: &str = include_str!("resources/stopwords_english.txt");

fn normalize(word: &str, case_sensitive: bool, locale: Option<&str>) -> String {
    if case_sensitive {
        return word.to_owned();
    }
    lowercase(word, locale)
}

/// Errors from configuring the local StopWordsRemover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopWordsRemoverError {
    InvalidColumnName(&'static str),
    UnsupportedLanguage(String),
    Persistence(String),
}

impl fmt::Display for StopWordsRemoverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidColumnName(param) => {
                write!(
                    f,
                    "StopWordsRemover {param} must be a non-empty column name"
                )
            }
            Self::Persistence(detail) => {
                write!(f, "StopWordsRemover persistence failed: {detail}")
            }
            Self::UnsupportedLanguage(language) => write!(
                f,
                "{language} is not in the supported language list: {}.",
                SUPPORTED_LANGUAGES.join(", ")
            ),
        }
    }
}

impl std::error::Error for StopWordsRemoverError {}

/// Local array-of-strings transformer matching Spark's 14 built-in lists.
///
/// The built-in lists are the UTF-8 resources shipped by Spark 4.3.0.
/// Case-insensitive matching uses Unicode lowercase mapping, with explicit
/// Turkish/Azerbaijani `I` rules when configured. Other JVM locale behavior is
/// not modeled. DataFrame
/// schema/metadata, multi-column params, nullable stop-word entries, and
/// Spark persistence remain outside this local core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopWordsRemover {
    uid: String,
    stop_words: Vec<String>,
    case_sensitive: bool,
    locale: Option<String>,
    input_col: String,
    output_col: String,
}

impl Default for StopWordsRemover {
    fn default() -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("StopWordsRemover"),
            stop_words: ENGLISH_STOP_WORDS.lines().map(str::to_owned).collect(),
            case_sensitive: false,
            locale: None,
            input_col: String::new(),
            output_col: String::new(),
        }
    }
}

impl StopWordsRemover {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_stop_words(mut self, stop_words: Vec<String>) -> Self {
        self.stop_words = stop_words;
        self
    }

    /// Languages with built-in lists in Spark 4.3.0, in Spark's error-message order.
    pub fn supported_languages() -> &'static [&'static str] {
        SUPPORTED_LANGUAGES
    }

    /// Load a built-in stop-word list by its Spark language name.
    ///
    /// Names are case-sensitive, as in Spark's `loadDefaultStopWords` API.
    pub fn load_default_stop_words(language: &str) -> Result<Vec<String>, StopWordsRemoverError> {
        let words = match language {
            "danish" => include_str!("resources/stopwords_danish.txt"),
            "dutch" => include_str!("resources/stopwords_dutch.txt"),
            "english" => include_str!("resources/stopwords_english.txt"),
            "finnish" => include_str!("resources/stopwords_finnish.txt"),
            "french" => include_str!("resources/stopwords_french.txt"),
            "german" => include_str!("resources/stopwords_german.txt"),
            "hungarian" => include_str!("resources/stopwords_hungarian.txt"),
            "italian" => include_str!("resources/stopwords_italian.txt"),
            "norwegian" => include_str!("resources/stopwords_norwegian.txt"),
            "portuguese" => include_str!("resources/stopwords_portuguese.txt"),
            "russian" => include_str!("resources/stopwords_russian.txt"),
            "spanish" => include_str!("resources/stopwords_spanish.txt"),
            "swedish" => include_str!("resources/stopwords_swedish.txt"),
            "turkish" => include_str!("resources/stopwords_turkish.txt"),
            other => {
                return Err(StopWordsRemoverError::UnsupportedLanguage(other.to_owned()));
            }
        };
        Ok(words.lines().map(str::to_owned).collect())
    }

    /// Return a remover configured with a Spark built-in language list.
    pub fn with_language(mut self, language: &str) -> Result<Self, StopWordsRemoverError> {
        self.stop_words = Self::load_default_stop_words(language)?;
        Ok(self)
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `StopWordsRemover` layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), StopWordsRemoverError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        if self.case_sensitive {
            param_map.insert("caseSensitive".to_string(), serde_json::Value::Bool(true));
        }
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        if let Some(locale) = &self.locale {
            param_map.insert(
                "locale".to_string(),
                serde_json::Value::String(locale.clone()),
            );
        }
        if self.output_col != default_output {
            param_map.insert(
                "outputCol".to_string(),
                serde_json::Value::String(self.output_col.clone()),
            );
        }
        param_map.insert(
            "stopWords".to_string(),
            serde_json::Value::Array(
                self.stop_words
                    .iter()
                    .map(|word| serde_json::Value::String(word.clone()))
                    .collect(),
            ),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("caseSensitive".to_string(), serde_json::Value::Bool(false));
        default_map.insert(
            "locale".to_string(),
            serde_json::Value::String("en_US".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        default_map.insert(
            "stopWords".to_string(),
            serde_json::Value::Array(
                ENGLISH_STOP_WORDS
                    .lines()
                    .map(|word| serde_json::Value::String(word.to_string()))
                    .collect(),
            ),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.StopWordsRemover",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(StopWordsRemoverError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, StopWordsRemoverError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.StopWordsRemover",
        )
        .map_err(StopWordsRemoverError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let stop_words = params
            .get("stopWords")
            .and_then(|v| v.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| {
                ENGLISH_STOP_WORDS
                    .lines()
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            });
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("StopWordsRemover")
            } else {
                uid
            },
            stop_words,
            case_sensitive: params
                .get("caseSensitive")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            locale: text("locale"),
            input_col: text("inputCol").unwrap_or_else(|| "words".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "filteredWords".to_string()),
        })
    }

    pub fn stop_words(&self) -> &[String] {
        &self.stop_words
    }

    pub fn with_case_sensitive(mut self, case_sensitive: bool) -> Self {
        self.case_sensitive = case_sensitive;
        self
    }

    pub fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    /// Set the locale used for case-insensitive matching.
    ///
    /// Rust uses Unicode lowercase mapping. Turkish and Azerbaijani `I`/`İ`
    /// mappings are handled specially; other locale-specific JVM behavior is
    /// not available without a JVM locale database.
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

    /// Remove configured words, preserving null tokens and propagating a null
    /// input array through the nullable local core.
    pub fn transform(&self, input: Option<&[Option<String>]>) -> Option<Vec<Option<String>>> {
        let stop_words = self.normalized_stop_words();
        input.map(|tokens| self.filter_tokens(tokens, &stop_words))
    }

    /// Transform a batch while normalizing the stop-word set once. DataFrame
    /// executors use this to avoid rebuilding the set for every row.
    pub fn transform_batch(
        &self,
        inputs: &[Option<Vec<Option<String>>>],
    ) -> Vec<Option<Vec<Option<String>>>> {
        let stop_words = self.normalized_stop_words();
        inputs
            .iter()
            .map(|input| {
                input
                    .as_deref()
                    .map(|tokens| self.filter_tokens(tokens, &stop_words))
            })
            .collect()
    }

    fn normalized_stop_words(&self) -> HashSet<String> {
        self.stop_words
            .iter()
            .map(|word| normalize(word, self.case_sensitive, self.locale.as_deref()))
            .collect()
    }

    fn filter_tokens(
        &self,
        tokens: &[Option<String>],
        stop_words: &HashSet<String>,
    ) -> Vec<Option<String>> {
        tokens
            .iter()
            .filter(|token| match token {
                Some(token) => !stop_words.contains(&normalize(
                    token,
                    self.case_sensitive,
                    self.locale.as_deref(),
                )),
                None => true,
            })
            .cloned()
            .collect()
    }

    /// Validate the caller's knowledge of array-of-string input columns and
    /// Spark's rule that output columns cannot overwrite existing columns.
    pub fn validate_columns(
        &self,
        string_array_columns: &[&str],
        existing_columns: &[&str],
    ) -> Result<(), StopWordsRemoverError> {
        if self.input_col.is_empty() || !string_array_columns.contains(&self.input_col.as_str()) {
            return Err(StopWordsRemoverError::InvalidColumnName("inputCol"));
        }
        if self.output_col.is_empty() || existing_columns.contains(&self.output_col.as_str()) {
            return Err(StopWordsRemoverError::InvalidColumnName("outputCol"));
        }
        Ok(())
    }
}
