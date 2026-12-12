//! Local Rust core for Spark ML `OneVsRest` classification.
//!
//! Trains one binary logistic-regression model per class. Prediction
//! picks the class whose model has the largest margin, matching
//! Spark's `OneVsRestModel` raw-prediction semantics.

use std::fmt;

use crate::{
    LogisticRegression, LogisticRegressionConfig, LogisticRegressionError, LogisticRegressionModel,
    MlVector,
};

/// Errors from OneVsRest configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum OneVsRestError {
    EmptyInput,
    LabelCountMismatch { samples: usize, labels: usize },
    InvalidLabel { sample: usize, label: f64 },
    LogisticRegression(LogisticRegressionError),
    Persistence(String),
}

impl fmt::Display for OneVsRestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "OneVsRest requires at least one sample"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(
                    f,
                    "OneVsRest received {samples} samples but {labels} labels"
                )
            }
            Self::InvalidLabel { sample, label } => {
                write!(f, "OneVsRest label at sample {sample} is invalid: {label}")
            }
            Self::LogisticRegression(error) => {
                write!(f, "OneVsRest submodel training failed: {error}")
            }
            Self::Persistence(detail) => {
                write!(f, "OneVsRest persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for OneVsRestError {}

impl From<LogisticRegressionError> for OneVsRestError {
    fn from(value: LogisticRegressionError) -> Self {
        Self::LogisticRegression(value)
    }
}

/// Local OneVsRest estimator wrapping logistic-regression submodels.
#[derive(Clone, Debug, PartialEq)]
pub struct OneVsRest {
    features_col: String,
    label_col: String,
    prediction_col: String,
    raw_prediction_col: String,
    classifier_config: LogisticRegressionConfig,
}

impl Default for OneVsRest {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            raw_prediction_col: "rawPrediction".to_string(),
            classifier_config: LogisticRegressionConfig::default(),
        }
    }
}

impl OneVsRest {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }

    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }

    pub fn with_raw_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.raw_prediction_col = col.into();
        self
    }

    pub fn with_classifier_config(mut self, config: LogisticRegressionConfig) -> Self {
        self.classifier_config = config;
        self
    }

    pub fn fit(
        &self,
        samples: &[MlVector],
        labels: &[f64],
    ) -> Result<OneVsRestModel, OneVsRestError> {
        if samples.is_empty() {
            return Err(OneVsRestError::EmptyInput);
        }
        if samples.len() != labels.len() {
            return Err(OneVsRestError::LabelCountMismatch {
                samples: samples.len(),
                labels: labels.len(),
            });
        }
        let mut classes: Vec<f64> = Vec::new();
        for (index, label) in labels.iter().enumerate() {
            if !label.is_finite() || label.fract() != 0.0 || *label < 0.0 {
                return Err(OneVsRestError::InvalidLabel {
                    sample: index,
                    label: *label,
                });
            }
            if !classes.contains(label) {
                classes.push(*label);
            }
        }
        classes.sort_by(|a, b| a.total_cmp(b));
        let mut models = Vec::with_capacity(classes.len());
        for class in &classes {
            let binary: Vec<f64> = labels
                .iter()
                .map(|label| if label == class { 1.0 } else { 0.0 })
                .collect();
            let model =
                LogisticRegression::fit(samples, &binary, None, self.classifier_config.clone())?;
            models.push(model);
        }
        Ok(OneVsRestModel {
            uid: crate::string_indexer::generate_ml_uid("OneVsRestModel"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            raw_prediction_col: self.raw_prediction_col.clone(),
            classifier_config: self.classifier_config.clone(),
            models,
            classes,
        })
    }
}

/// Fitted OneVsRest model: one logistic-regression submodel per class.
#[derive(Clone, Debug, PartialEq)]
pub struct OneVsRestModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    raw_prediction_col: String,
    classifier_config: LogisticRegressionConfig,
    models: Vec<LogisticRegressionModel>,
    classes: Vec<f64>,
}

impl OneVsRestModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }
    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }
    pub fn raw_prediction_col(&self) -> &str {
        &self.raw_prediction_col
    }
    pub fn models(&self) -> &[LogisticRegressionModel] {
        &self.models
    }
    pub fn classes(&self) -> &[f64] {
        &self.classes
    }
    pub fn num_classes(&self) -> usize {
        self.models.len()
    }

    pub fn with_columns(
        mut self,
        features_col: impl Into<String>,
        label_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        self.features_col = features_col.into();
        self.label_col = label_col.into();
        self.prediction_col = prediction_col.into();
        self
    }

    /// Per-class margins (decision values) in class order.
    pub fn raw_predictions(&self, vector: &MlVector) -> Result<Vec<f64>, OneVsRestError> {
        let mut margins = Vec::with_capacity(self.models.len());
        for model in &self.models {
            let dense = vector.to_dense();
            let margin: f64 = dense
                .iter()
                .zip(model.coefficients())
                .map(|(x, w)| x * w)
                .sum::<f64>()
                + model.intercept();
            margins.push(margin);
        }
        Ok(margins)
    }

    pub fn predict(&self, vector: &MlVector) -> Result<f64, OneVsRestError> {
        let margins = self.raw_predictions(vector)?;
        let best = margins
            .iter()
            .enumerate()
            .max_by(|(ai, a), (bi, b)| a.total_cmp(b).then_with(|| bi.cmp(ai)))
            .map(|(index, _)| index)
            .unwrap_or(0);
        Ok(self.classes.get(best).copied().unwrap_or(best as f64))
    }

    /// Write in Spark 4.3.0's `OneVsRestModel` layout: root metadata
    /// (with `labelMetadata` and `numClasses` extras), a `classifier/`
    /// estimator template dir, and one `model_<i>/` dir per submodel.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), OneVsRestError> {
        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        param_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String(self.raw_prediction_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        let mut extra = serde_json::Map::new();
        extra.insert(
            "labelMetadata".to_string(),
            serde_json::Value::String("{}".to_string()),
        );
        extra.insert(
            "numClasses".to_string(),
            serde_json::json!(self.models.len() as i64),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.classification.OneVsRestModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(OneVsRestError::Persistence)?;

        // Base-classifier estimator template (metadata only).
        {
            let classifier_root = root.join("classifier");
            let mut c_defaults = serde_json::Map::new();
            c_defaults.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
            c_defaults.insert("elasticNetParam".to_string(), serde_json::json!(0.0_f64));
            c_defaults.insert(
                "family".to_string(),
                serde_json::Value::String("auto".to_string()),
            );
            c_defaults.insert(
                "featuresCol".to_string(),
                serde_json::Value::String("features".to_string()),
            );
            c_defaults.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
            c_defaults.insert(
                "labelCol".to_string(),
                serde_json::Value::String("label".to_string()),
            );
            c_defaults.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
            c_defaults.insert("maxIter".to_string(), serde_json::json!(100_i64));
            c_defaults.insert(
                "predictionCol".to_string(),
                serde_json::Value::String("prediction".to_string()),
            );
            c_defaults.insert(
                "probabilityCol".to_string(),
                serde_json::Value::String("probability".to_string()),
            );
            c_defaults.insert(
                "rawPredictionCol".to_string(),
                serde_json::Value::String("rawPrediction".to_string()),
            );
            c_defaults.insert("regParam".to_string(), serde_json::json!(0.0_f64));
            c_defaults.insert("standardization".to_string(), serde_json::Value::Bool(true));
            c_defaults.insert("threshold".to_string(), serde_json::json!(0.5_f64));
            c_defaults.insert("tol".to_string(), serde_json::json!(0.000001_f64));
            crate::spark_ml_write_metadata(
                &classifier_root,
                "org.apache.spark.ml.classification.LogisticRegression",
                &crate::string_indexer::generate_ml_uid("LogisticRegression"),
                serde_json::Map::new(),
                c_defaults,
            )
            .map_err(OneVsRestError::Persistence)?;
        }

        for (index, model) in self.models.iter().enumerate() {
            let subdir = root.join(format!("model_{index}"));
            model
                .save(&subdir)
                .map_err(|e| OneVsRestError::Persistence(e.to_string()))?;
        }
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, OneVsRestError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.classification.OneVsRestModel",
        )
        .map_err(OneVsRestError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let num_classes = raw
            .get("numClasses")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .unwrap_or(0);
        let mut models = Vec::new();
        for index in 0..num_classes {
            let subdir = root.join(format!("model_{index}"));
            let model = LogisticRegressionModel::load(&subdir)
                .map_err(|e| OneVsRestError::Persistence(e.to_string()))?;
            models.push(model);
        }
        if models.is_empty() {
            return Err(OneVsRestError::Persistence(
                "OneVsRest model has no submodels".to_string(),
            ));
        }
        let classes: Vec<f64> = (0..models.len()).map(|i| i as f64).collect();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("OneVsRestModel")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            raw_prediction_col: text("rawPredictionCol")
                .unwrap_or_else(|| "rawPrediction".to_string()),
            classifier_config: LogisticRegressionConfig::default(),
            models,
            classes,
        })
    }
}
