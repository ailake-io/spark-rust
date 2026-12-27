//! Local Rust core for Spark ML `OneVsRest` classification.
//!
//! Trains one binary classifier submodel per class (`LogisticRegression`,
//! `LinearSVC`, `DecisionTreeClassifier`, `RandomForestClassifier`,
//! `GBTClassifier`, or `NaiveBayes`). Prediction picks the class whose
//! submodel has the largest positive margin/score, matching Spark's
//! `OneVsRestModel` raw-prediction semantics.

use std::fmt;

use crate::{
    DecisionTreeClassificationModel, DecisionTreeClassifier, GBTClassificationModel, GBTClassifier,
    LinearSVC, LinearSVCModel, LogisticRegression, LogisticRegressionConfig,
    LogisticRegressionError, LogisticRegressionModel, MlVector, NaiveBayes, NaiveBayesConfig,
    NaiveBayesModel, RandomForestClassificationModel, RandomForestClassifier,
};

/// Errors from OneVsRest configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum OneVsRestError {
    EmptyInput,
    LabelCountMismatch { samples: usize, labels: usize },
    InvalidLabel { sample: usize, label: f64 },
    LogisticRegression(LogisticRegressionError),
    Submodel(String),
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
            Self::Submodel(detail) => {
                write!(f, "OneVsRest submodel training/prediction failed: {detail}")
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

/// Supported binary base classifiers for `OneVsRest`.
#[derive(Clone, Debug, PartialEq)]
pub enum OneVsRestBaseClassifier {
    LogisticRegression(LogisticRegressionConfig),
    LinearSVC(LinearSVC),
    DecisionTreeClassifier(DecisionTreeClassifier),
    RandomForestClassifier(RandomForestClassifier),
    GBTClassifier(GBTClassifier),
    NaiveBayes(NaiveBayesConfig),
}

impl Default for OneVsRestBaseClassifier {
    fn default() -> Self {
        Self::LogisticRegression(LogisticRegressionConfig::default())
    }
}

impl OneVsRestBaseClassifier {
    fn spark_class_name(&self) -> &'static str {
        match self {
            Self::LogisticRegression(_) => "org.apache.spark.ml.classification.LogisticRegression",
            Self::LinearSVC(_) => "org.apache.spark.ml.classification.LinearSVC",
            Self::DecisionTreeClassifier(_) => {
                "org.apache.spark.ml.classification.DecisionTreeClassifier"
            }
            Self::RandomForestClassifier(_) => {
                "org.apache.spark.ml.classification.RandomForestClassifier"
            }
            Self::GBTClassifier(_) => "org.apache.spark.ml.classification.GBTClassifier",
            Self::NaiveBayes(_) => "org.apache.spark.ml.classification.NaiveBayes",
        }
    }
}

/// Fitted binary submodel held by `OneVsRestModel`.
#[derive(Clone, Debug, PartialEq)]
pub enum OneVsRestSubModel {
    LogisticRegression(LogisticRegressionModel),
    LinearSVC(LinearSVCModel),
    DecisionTreeClassifier(DecisionTreeClassificationModel),
    RandomForestClassifier(RandomForestClassificationModel),
    GBTClassifier(GBTClassificationModel),
    NaiveBayes(NaiveBayesModel),
}

impl OneVsRestSubModel {
    pub fn positive_score(&self, vector: &MlVector) -> Result<f64, OneVsRestError> {
        match self {
            Self::LogisticRegression(model) => {
                let dense = vector.to_dense();
                Ok(dense
                    .iter()
                    .zip(model.coefficients())
                    .map(|(x, w)| x * w)
                    .sum::<f64>()
                    + model.intercept())
            }
            Self::LinearSVC(model) => model
                .decision_function(vector)
                .map_err(|e| OneVsRestError::Submodel(e.to_string())),
            Self::DecisionTreeClassifier(model) => {
                let raw = model
                    .predict_raw(vector)
                    .map_err(|e| OneVsRestError::Submodel(e.to_string()))?;
                Ok(raw.get(1).copied().unwrap_or(0.0) - raw.first().copied().unwrap_or(0.0))
            }
            Self::RandomForestClassifier(model) => {
                let raw = model
                    .predict_raw(vector)
                    .map_err(|e| OneVsRestError::Submodel(e.to_string()))?;
                Ok(raw.get(1).copied().unwrap_or(0.0) - raw.first().copied().unwrap_or(0.0))
            }
            Self::GBTClassifier(model) => {
                let raw = model
                    .predict_raw(vector)
                    .map_err(|e| OneVsRestError::Submodel(e.to_string()))?;
                Ok(raw.get(1).copied().unwrap_or(0.0))
            }
            Self::NaiveBayes(model) => {
                let scores = model
                    .predict_log_scores(vector)
                    .map_err(|e| OneVsRestError::Submodel(e.to_string()))?;
                Ok(scores.get(1).copied().unwrap_or(f64::NEG_INFINITY))
            }
        }
    }

    pub fn num_features(&self) -> usize {
        match self {
            Self::LogisticRegression(m) => m.coefficients().len(),
            Self::LinearSVC(m) => m.coefficients().len(),
            Self::DecisionTreeClassifier(m) => m.num_features(),
            Self::RandomForestClassifier(m) => m.num_features(),
            Self::GBTClassifier(m) => m.num_features(),
            Self::NaiveBayes(m) => m.feature_count(),
        }
    }

    pub fn save(&self, path: &std::path::Path) -> Result<(), OneVsRestError> {
        match self {
            Self::LogisticRegression(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            Self::LinearSVC(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            Self::DecisionTreeClassifier(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            Self::RandomForestClassifier(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            Self::GBTClassifier(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            Self::NaiveBayes(m) => m
                .save(path)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
        }
    }

    pub fn load(path: &std::path::Path) -> Result<Self, OneVsRestError> {
        let meta_dir = path.join("metadata");
        let meta_file = std::fs::read_dir(&meta_dir)
            .map_err(|e| OneVsRestError::Persistence(format!("read submodel metadata dir: {e}")))?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with("part-"))
            })
            .ok_or_else(|| {
                OneVsRestError::Persistence("submodel metadata part file missing".to_string())
            })?;
        let text = std::fs::read_to_string(&meta_file)
            .map_err(|e| OneVsRestError::Persistence(format!("read submodel metadata: {e}")))?;
        let parsed: serde_json::Value = serde_json::from_str(text.trim())
            .map_err(|e| OneVsRestError::Persistence(format!("parse submodel metadata: {e}")))?;
        let class_name = parsed
            .get("class")
            .and_then(|v| v.as_str())
            .unwrap_or("org.apache.spark.ml.classification.LogisticRegressionModel");
        match class_name {
            "org.apache.spark.ml.classification.LinearSVCModel" => {
                LinearSVCModel::load(path)
                    .map(Self::LinearSVC)
                    .map_err(|e| OneVsRestError::Persistence(e.to_string()))
            }
            "org.apache.spark.ml.classification.DecisionTreeClassificationModel" => {
                DecisionTreeClassificationModel::load(path)
                    .map(Self::DecisionTreeClassifier)
                    .map_err(|e| OneVsRestError::Persistence(e.to_string()))
            }
            "org.apache.spark.ml.classification.RandomForestClassificationModel" => {
                RandomForestClassificationModel::load(path)
                    .map(Self::RandomForestClassifier)
                    .map_err(|e| OneVsRestError::Persistence(e.to_string()))
            }
            "org.apache.spark.ml.classification.GBTClassificationModel" => {
                GBTClassificationModel::load(path)
                    .map(Self::GBTClassifier)
                    .map_err(|e| OneVsRestError::Persistence(e.to_string()))
            }
            "org.apache.spark.ml.classification.NaiveBayesModel" => NaiveBayesModel::load(path)
                .map(Self::NaiveBayes)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
            _ => LogisticRegressionModel::load(path)
                .map(Self::LogisticRegression)
                .map_err(|e| OneVsRestError::Persistence(e.to_string())),
        }
    }
}

/// Local OneVsRest estimator wrapping binary classifier submodels.
#[derive(Clone, Debug, PartialEq)]
pub struct OneVsRest {
    features_col: String,
    label_col: String,
    prediction_col: String,
    raw_prediction_col: String,
    classifier: OneVsRestBaseClassifier,
}

impl Default for OneVsRest {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            raw_prediction_col: "rawPrediction".to_string(),
            classifier: OneVsRestBaseClassifier::default(),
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
        self.classifier = OneVsRestBaseClassifier::LogisticRegression(config);
        self
    }

    pub fn with_base_classifier(mut self, classifier: OneVsRestBaseClassifier) -> Self {
        self.classifier = classifier;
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
            let submodel = match &self.classifier {
                OneVsRestBaseClassifier::LogisticRegression(config) => {
                    OneVsRestSubModel::LogisticRegression(LogisticRegression::fit(
                        samples,
                        &binary,
                        None,
                        config.clone(),
                    )?)
                }
                OneVsRestBaseClassifier::LinearSVC(est) => OneVsRestSubModel::LinearSVC(
                    est.fit(samples, &binary)
                        .map_err(|e| OneVsRestError::Submodel(e.to_string()))?,
                ),
                OneVsRestBaseClassifier::DecisionTreeClassifier(est) => {
                    OneVsRestSubModel::DecisionTreeClassifier(
                        est.fit(samples, &binary)
                            .map_err(|e| OneVsRestError::Submodel(e.to_string()))?,
                    )
                }
                OneVsRestBaseClassifier::RandomForestClassifier(est) => {
                    OneVsRestSubModel::RandomForestClassifier(
                        est.fit(samples, &binary)
                            .map_err(|e| OneVsRestError::Submodel(e.to_string()))?,
                    )
                }
                OneVsRestBaseClassifier::GBTClassifier(est) => OneVsRestSubModel::GBTClassifier(
                    est.fit(samples, &binary)
                        .map_err(|e| OneVsRestError::Submodel(e.to_string()))?,
                ),
                OneVsRestBaseClassifier::NaiveBayes(config) => OneVsRestSubModel::NaiveBayes(
                    NaiveBayes::fit(samples, &binary, config.clone())
                        .map_err(|e| OneVsRestError::Submodel(e.to_string()))?,
                ),
            };
            models.push(submodel);
        }
        Ok(OneVsRestModel {
            uid: crate::string_indexer::generate_ml_uid("OneVsRestModel"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            raw_prediction_col: self.raw_prediction_col.clone(),
            classifier: self.classifier.clone(),
            models,
            classes,
        })
    }
}

/// Fitted OneVsRest model: one binary classifier submodel per class.
#[derive(Clone, Debug, PartialEq)]
pub struct OneVsRestModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    raw_prediction_col: String,
    classifier: OneVsRestBaseClassifier,
    models: Vec<OneVsRestSubModel>,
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
    pub fn models(&self) -> &[OneVsRestSubModel] {
        &self.models
    }
    pub fn classes(&self) -> &[f64] {
        &self.classes
    }
    pub fn num_classes(&self) -> usize {
        self.models.len()
    }
    pub fn num_features(&self) -> usize {
        self.models
            .first()
            .map(OneVsRestSubModel::num_features)
            .unwrap_or(0)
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
            margins.push(model.positive_score(vector)?);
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
            c_defaults.insert(
                "featuresCol".to_string(),
                serde_json::Value::String("features".to_string()),
            );
            c_defaults.insert(
                "labelCol".to_string(),
                serde_json::Value::String("label".to_string()),
            );
            c_defaults.insert(
                "predictionCol".to_string(),
                serde_json::Value::String("prediction".to_string()),
            );
            c_defaults.insert(
                "rawPredictionCol".to_string(),
                serde_json::Value::String("rawPrediction".to_string()),
            );
            let cls_name = self.classifier.spark_class_name();
            let short = cls_name.rsplit('.').next().unwrap_or("Classifier");
            crate::spark_ml_write_metadata(
                &classifier_root,
                cls_name,
                &crate::string_indexer::generate_ml_uid(short),
                serde_json::Map::new(),
                c_defaults,
            )
            .map_err(OneVsRestError::Persistence)?;
        }

        for (index, model) in self.models.iter().enumerate() {
            let subdir = root.join(format!("model_{index}"));
            model.save(&subdir)?;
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
            models.push(OneVsRestSubModel::load(&subdir)?);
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
            classifier: OneVsRestBaseClassifier::default(),
            models,
            classes,
        })
    }
}
