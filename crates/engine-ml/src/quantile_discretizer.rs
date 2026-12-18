//! Local Rust core for Spark ML `QuantileDiscretizer` and its fitted model.
//!
//! Fitting sorts one in-memory column and selects exact empirical quantiles.
//! Spark uses distributed Greenwald-Khanna summaries, so this implementation
//! is deterministic locally but can select different split values when a
//! quantile falls inside Spark's configured rank-error window.

use std::fmt;

use crate::{Bucketizer, BucketizerError, BucketizerHandleInvalid};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QuantileDiscretizerHandleInvalid {
    #[default]
    Error,
    Skip,
    Keep,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuantileDiscretizer {
    input_col: String,
    output_col: String,
    num_buckets: usize,
    relative_error: f64,
    handle_invalid: QuantileDiscretizerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuantileDiscretizerModel {
    uid: String,
    input_col: String,
    output_col: String,
    splits: Vec<f64>,
    handle_invalid: QuantileDiscretizerHandleInvalid,
}

#[derive(Clone, Debug, PartialEq)]
pub enum QuantileDiscretizerError {
    InvalidNumBuckets(usize),
    InvalidRelativeError(f64),
    EmptyInput,
    TooFewDistinctValues(usize),
    EmptyColumnName(&'static str),
    NaNInput,
    Bucketizer(BucketizerError),
    Persistence(String),
}

impl fmt::Display for QuantileDiscretizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNumBuckets(n) => write!(f, "numBuckets must be at least 2, got {n}"),
            Self::InvalidRelativeError(e) => {
                write!(f, "relativeError must be finite and non-negative, got {e}")
            }
            Self::EmptyInput => write!(
                f,
                "QuantileDiscretizer requires at least one valid input value"
            ),
            Self::TooFewDistinctValues(n) => write!(
                f,
                "QuantileDiscretizer requires at least two distinct values, got {n}"
            ),
            Self::EmptyColumnName(p) => write!(f, "QuantileDiscretizer {p} must not be empty"),
            Self::NaNInput => write!(
                f,
                "QuantileDiscretizer encountered NaN with handleInvalid=error"
            ),
            Self::Bucketizer(e) => write!(f, "QuantileDiscretizer bucket mapping failed: {e}"),
            Self::Persistence(detail) => {
                write!(f, "QuantileDiscretizer persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for QuantileDiscretizerError {}

impl From<BucketizerError> for QuantileDiscretizerError {
    fn from(value: BucketizerError) -> Self {
        Self::Bucketizer(value)
    }
}

impl Default for QuantileDiscretizer {
    fn default() -> Self {
        Self {
            input_col: String::new(),
            output_col: String::new(),
            num_buckets: 2,
            relative_error: 0.001,
            handle_invalid: QuantileDiscretizerHandleInvalid::Error,
        }
    }
}

impl QuantileDiscretizer {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_input_col(mut self, value: impl Into<String>) -> Self {
        self.input_col = value.into();
        self
    }
    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }
    pub fn with_num_buckets(mut self, value: usize) -> Result<Self, QuantileDiscretizerError> {
        if !(2..=i32::MAX as usize).contains(&value) {
            return Err(QuantileDiscretizerError::InvalidNumBuckets(value));
        }
        self.num_buckets = value;
        Ok(self)
    }
    pub fn with_relative_error(mut self, value: f64) -> Result<Self, QuantileDiscretizerError> {
        if !value.is_finite() || value < 0.0 {
            return Err(QuantileDiscretizerError::InvalidRelativeError(value));
        }
        self.relative_error = value;
        Ok(self)
    }
    pub fn with_handle_invalid(mut self, value: QuantileDiscretizerHandleInvalid) -> Self {
        self.handle_invalid = value;
        self
    }
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn num_buckets(&self) -> usize {
        self.num_buckets
    }
    pub fn relative_error(&self) -> f64 {
        self.relative_error
    }
    pub fn handle_invalid(&self) -> QuantileDiscretizerHandleInvalid {
        self.handle_invalid
    }

    pub fn validate_columns(&self) -> Result<(), QuantileDiscretizerError> {
        if self.input_col.is_empty() {
            return Err(QuantileDiscretizerError::EmptyColumnName("inputCol"));
        }
        if self.output_col.is_empty() {
            return Err(QuantileDiscretizerError::EmptyColumnName("outputCol"));
        }
        Ok(())
    }

    /// Fits exact local quantiles. Spark omits nulls and NaNs while fitting;
    /// `handleInvalid` applies when the fitted model transforms values.
    pub fn fit(
        &self,
        values: &[Option<f64>],
    ) -> Result<QuantileDiscretizerModel, QuantileDiscretizerError> {
        let mut sorted = Vec::with_capacity(values.len());
        for value in values.iter().flatten().copied() {
            if value.is_nan() {
                continue;
            }
            // Spark's quantile splitter normalizes signed zero before removing
            // duplicate split points.
            sorted.push(if value == 0.0 { 0.0 } else { value });
        }
        if sorted.is_empty() {
            return Err(QuantileDiscretizerError::EmptyInput);
        }
        sorted.sort_by(f64::total_cmp);
        let internal_rank_count = self.num_buckets.saturating_sub(1).min(sorted.len() - 1);
        let mut quantiles = Vec::with_capacity(internal_rank_count + 2);
        quantiles.push(f64::NEG_INFINITY);
        // When there are at least as many requested buckets as observations,
        // every possible internal split rank is already represented. This
        // keeps work and allocation bounded by the data size even if the
        // Spark IntParam is set close to INT_MAX.
        let requested_buckets_cover_all_ranks = self.num_buckets >= sorted.len();
        for i in 1..=internal_rank_count {
            let rank = if requested_buckets_cover_all_ranks {
                i
            } else {
                ((i as f64 / self.num_buckets as f64 * sorted.len() as f64).ceil() as usize)
                    .saturating_sub(1)
                    .min(sorted.len() - 1)
            };
            let q = sorted[rank];
            if q > *quantiles.last().unwrap() {
                quantiles.push(q);
            }
        }
        if f64::INFINITY > *quantiles.last().unwrap() {
            quantiles.push(f64::INFINITY);
        }
        if quantiles.len() < 3 {
            let distinct = sorted.windows(2).filter(|pair| pair[0] != pair[1]).count() + 1;
            return Err(QuantileDiscretizerError::TooFewDistinctValues(distinct));
        }
        Ok(self.model_from_splits(quantiles))
    }

    /// Builds the fitted model from Spark-compatible distributed quantiles.
    /// Quantiles are ordered by probability and may contain duplicate values;
    /// duplicate split points are removed exactly as in the local fit path.
    pub fn fit_from_quantiles(
        &self,
        quantiles: &[f64],
    ) -> Result<QuantileDiscretizerModel, QuantileDiscretizerError> {
        if !(2..=i32::MAX as usize).contains(&self.num_buckets) {
            return Err(QuantileDiscretizerError::InvalidNumBuckets(
                self.num_buckets,
            ));
        }
        if !self.relative_error.is_finite() || self.relative_error < 0.0 {
            return Err(QuantileDiscretizerError::InvalidRelativeError(
                self.relative_error,
            ));
        }
        if quantiles.is_empty() {
            return Err(QuantileDiscretizerError::EmptyInput);
        }

        let mut splits = Vec::with_capacity(quantiles.len() + 2);
        splits.push(f64::NEG_INFINITY);
        for &quantile in quantiles {
            if quantile.is_nan() {
                return Err(QuantileDiscretizerError::NaNInput);
            }
            let normalized = if quantile == 0.0 { 0.0 } else { quantile };
            if normalized.is_finite() && normalized > *splits.last().expect("start split exists") {
                splits.push(normalized);
            }
        }
        if *splits.last().expect("start split exists") < f64::INFINITY {
            splits.push(f64::INFINITY);
        }
        if splits.len() < 3 {
            return Err(QuantileDiscretizerError::TooFewDistinctValues(
                splits.len().saturating_sub(1),
            ));
        }
        Ok(self.model_from_splits(splits))
    }

    fn model_from_splits(&self, splits: Vec<f64>) -> QuantileDiscretizerModel {
        QuantileDiscretizerModel {
            uid: crate::string_indexer::generate_ml_uid("QuantileDiscretizer"),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            splits,
            handle_invalid: self.handle_invalid,
        }
    }
}

impl QuantileDiscretizerModel {
    pub fn input_col(&self) -> &str {
        &self.input_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn splits(&self) -> &[f64] {
        &self.splits
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `Bucketizer` layout (QuantileDiscretizer
    /// fits return Bucketizer models in Spark; metadata only, splits
    /// in the param map with "-Inf"/"Inf" sentinels).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), QuantileDiscretizerError> {
        let default_output = format!("{}__output", self.uid);
        let mut param_map = serde_json::Map::new();
        let handle_name = match self.handle_invalid {
            QuantileDiscretizerHandleInvalid::Error => "error",
            QuantileDiscretizerHandleInvalid::Skip => "skip",
            QuantileDiscretizerHandleInvalid::Keep => "keep",
        };
        if self.handle_invalid != QuantileDiscretizerHandleInvalid::Error {
            param_map.insert(
                "handleInvalid".to_string(),
                serde_json::Value::String(handle_name.to_string()),
            );
        }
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
        param_map.insert(
            "splits".to_string(),
            serde_json::Value::Array(crate::spark_splits_to_json(&self.splits)),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "handleInvalid".to_string(),
            serde_json::Value::String("error".to_string()),
        );
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(default_output),
        );
        crate::spark_ml_write_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Bucketizer",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(QuantileDiscretizerError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, QuantileDiscretizerError> {
        let (uid, params) = crate::spark_ml_load_metadata_only(
            path.as_ref(),
            "org.apache.spark.ml.feature.Bucketizer",
        )
        .map_err(QuantileDiscretizerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let splits_json = params
            .get("splits")
            .and_then(|v| v.as_array())
            .ok_or_else(|| {
                QuantileDiscretizerError::Persistence("missing splits param".to_string())
            })?;
        let splits = crate::spark_splits_from_json(splits_json)
            .map_err(QuantileDiscretizerError::Persistence)?;
        let handle_invalid = match text("handleInvalid").as_deref() {
            Some("skip") => QuantileDiscretizerHandleInvalid::Skip,
            Some("keep") => QuantileDiscretizerHandleInvalid::Keep,
            _ => QuantileDiscretizerHandleInvalid::Error,
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("QuantileDiscretizer")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "input".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "bucket".to_string()),
            splits,
            handle_invalid,
        })
    }

    pub fn num_buckets(&self) -> usize {
        self.splits.len() - 1
    }
    pub fn transform(&self, value: Option<f64>) -> Result<Option<f64>, QuantileDiscretizerError> {
        let invalid = match self.handle_invalid {
            QuantileDiscretizerHandleInvalid::Error => BucketizerHandleInvalid::Error,
            QuantileDiscretizerHandleInvalid::Skip => BucketizerHandleInvalid::Skip,
            QuantileDiscretizerHandleInvalid::Keep => BucketizerHandleInvalid::Keep,
        };
        Ok(Bucketizer::new(self.splits.clone())?
            .with_handle_invalid(invalid)
            .transform_nullable(value)?)
    }
    /// Maps a column locally. `None` outputs identify nulls and rows skipped for NaN.
    pub fn transform_column(
        &self,
        values: &[Option<f64>],
    ) -> Result<Vec<Option<f64>>, QuantileDiscretizerError> {
        values.iter().map(|v| self.transform(*v)).collect()
    }
}
