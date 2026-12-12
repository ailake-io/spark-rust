//! Local Rust core for Spark ML's `SQLTransformer`.
//!
//! Spark's transformer rewrites its input relation by substituting
//! `__THIS__` in the statement with the input. This local core keeps
//! the statement and performs the same substitution on SQL text;
//! executing the resulting SQL is the caller's engine concern.

use std::fmt;

/// Errors from configuring or persisting the local SQLTransformer.
#[derive(Clone, Debug, PartialEq)]
pub enum SqlTransformerError {
    EmptyStatement,
    Persistence(String),
}

impl fmt::Display for SqlTransformerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyStatement => write!(f, "SQLTransformer statement must not be empty"),
            Self::Persistence(detail) => {
                write!(f, "SQLTransformer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for SqlTransformerError {}

/// Local SQLTransformer: holds the statement Spark applies to its input.
#[derive(Clone, Debug, PartialEq)]
pub struct SQLTransformer {
    uid: String,
    statement: String,
}

impl SQLTransformer {
    pub fn new(statement: impl Into<String>) -> Result<Self, SqlTransformerError> {
        let statement = statement.into();
        if statement.trim().is_empty() {
            return Err(SqlTransformerError::EmptyStatement);
        }
        Ok(Self {
            uid: crate::string_indexer::generate_ml_uid("SQLTransformer"),
            statement,
        })
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn statement(&self) -> &str {
        &self.statement
    }

    pub fn with_uid(mut self, uid: impl Into<String>) -> Self {
        self.uid = uid.into();
        self
    }

    /// Substitute `__THIS__` with the input relation SQL, as Spark does.
    pub fn transform_sql(&self, input_sql: &str) -> String {
        self.statement.replace("__THIS__", input_sql)
    }

    /// Write in Spark 4.3.0's `SQLTransformer` layout (metadata only).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), SqlTransformerError> {
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "statement".to_string(),
            serde_json::Value::String(self.statement.clone()),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.SQLTransformer",
            &self.uid,
            param_map,
            serde_json::Map::new(),
        )
        .map_err(SqlTransformerError::Persistence)
    }

    /// Load a transformer written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, SqlTransformerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.SQLTransformer",
        )
        .map_err(SqlTransformerError::Persistence)?;
        let statement = params
            .get("statement")
            .and_then(|v| v.as_str())
            .ok_or_else(|| SqlTransformerError::Persistence("missing statement param".to_string()))?
            .to_string();
        let mut transformer = Self::new(statement)?;
        if !uid.is_empty() {
            transformer.uid = uid;
        }
        Ok(transformer)
    }
}
