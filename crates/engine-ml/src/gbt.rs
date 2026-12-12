//! Bounded local Spark-style gradient-boosted trees (`GBTRegressor` /
//! `GBTClassifier`, binary logistic loss).
//!
//! Spark's GBT models are an initial regression tree fit on the labels
//! (weight 1.0) followed by `maxIter - 1` residual trees weighted by the
//! learning rate (`stepSize`). Persisted in Spark 4.3.0's multipart
//! layout (`data` node rows + `treesMetadata` with per-tree weights),
//! interoperable both ways. Internal training uses the local
//! decision-tree core on residuals (squared loss for regression,
//! logistic-gradient residuals for classification); row subsampling is
//! a simple seeded shuffle-take and validation-based early stopping
//! (`validationTol`) is not applied.

use crate::MlVector;
use crate::decision_tree::{DecisionTreeError, DecisionTreeRegressionModel, DecisionTreeRegressor};
use crate::random_forest::LocalRng;
use std::fmt;

const MAX_GBT_ROWS: usize = 100_000;
const MAX_GBT_ITER: usize = 512;
const MAX_GBT_CELLS: u64 = 100_000_000;

#[derive(Clone, Debug, PartialEq)]
pub enum GbtError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    InvalidLabel {
        sample: usize,
        label: f64,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteFeature {
        sample: usize,
        feature: usize,
    },
    PredictionDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    NonFinitePredictionFeature(usize),
    InvalidParameter(String),
    DecisionTree(DecisionTreeError),
    Persistence(String),
}

impl fmt::Display for GbtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "GBT received no training rows"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "GBT label count {labels} does not match {samples} rows")
            }
            Self::InvalidLabel { sample, label } => {
                write!(f, "label at row {sample} is not usable: {label}")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "training row {sample} has {actual} features, expected {expected}"
                )
            }
            Self::NonFiniteFeature { sample, feature } => {
                write!(
                    f,
                    "feature {feature} in training row {sample} is not finite"
                )
            }
            Self::PredictionDimensionMismatch { expected, actual } => {
                write!(
                    f,
                    "prediction vector has {actual} dimensions, expected {expected}"
                )
            }
            Self::NonFinitePredictionFeature(feature) => {
                write!(f, "prediction feature {feature} is not finite")
            }
            Self::InvalidParameter(detail) => write!(f, "invalid GBT parameter: {detail}"),
            Self::DecisionTree(error) => write!(f, "decision tree training failed: {error}"),
            Self::Persistence(detail) => write!(f, "GBT persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for GbtError {}

impl From<DecisionTreeError> for GbtError {
    fn from(value: DecisionTreeError) -> Self {
        Self::DecisionTree(value)
    }
}

#[derive(Clone, Debug, PartialEq)]
struct GbtParams {
    max_iter: usize,
    max_depth: usize,
    max_bins: usize,
    learning_rate: f64,
    subsampling_rate: f64,
    min_instances_per_node: usize,
    min_info_gain: f64,
    seed: i64,
}

impl Default for GbtParams {
    fn default() -> Self {
        Self {
            max_iter: 20,
            max_depth: 5,
            max_bins: 32,
            learning_rate: 0.1,
            subsampling_rate: 1.0,
            min_instances_per_node: 1,
            min_info_gain: 0.0,
            seed: 0,
        }
    }
}

macro_rules! gbt_builder {
    ($name:ident, $model:ident) => {
        impl $name {
            pub fn new() -> Self {
                Self {
                    params: GbtParams::default(),
                }
            }
            pub fn with_max_iter(mut self, value: usize) -> Result<Self, GbtError> {
                if value == 0 || value > MAX_GBT_ITER {
                    return Err(GbtError::InvalidParameter(format!(
                        "maxIter must be in 1..={MAX_GBT_ITER}, got {value}"
                    )));
                }
                self.params.max_iter = value;
                Ok(self)
            }
            pub fn with_max_depth(mut self, value: usize) -> Self {
                self.params.max_depth = value;
                self
            }
            pub fn with_max_bins(mut self, value: usize) -> Self {
                self.params.max_bins = value;
                self
            }
            pub fn with_learning_rate(mut self, value: f64) -> Result<Self, GbtError> {
                if !(value > 0.0 && value <= 1.0) {
                    return Err(GbtError::InvalidParameter(format!(
                        "stepSize must be in (0, 1], got {value}"
                    )));
                }
                self.params.learning_rate = value;
                Ok(self)
            }
            pub fn with_subsampling_rate(mut self, value: f64) -> Result<Self, GbtError> {
                if !(value > 0.0 && value <= 1.0) {
                    return Err(GbtError::InvalidParameter(format!(
                        "subsamplingRate must be in (0, 1], got {value}"
                    )));
                }
                self.params.subsampling_rate = value;
                Ok(self)
            }
            pub fn with_min_instances_per_node(mut self, value: usize) -> Self {
                self.params.min_instances_per_node = value;
                self
            }
            pub fn with_min_info_gain(mut self, value: f64) -> Self {
                self.params.min_info_gain = value;
                self
            }
            pub fn with_seed(mut self, value: i64) -> Self {
                self.params.seed = value;
                self
            }
        }
    };
}

fn vector_size(vector: &MlVector) -> usize {
    match vector {
        MlVector::Dense(values) => values.len(),
        MlVector::Sparse(values) => values.size(),
    }
}

fn non_finite_feature(vector: &MlVector) -> Option<usize> {
    match vector {
        MlVector::Dense(values) => values.iter().position(|v| !v.is_finite()),
        MlVector::Sparse(values) => values
            .indices()
            .iter()
            .zip(values.values())
            .find(|(_, v)| !v.is_finite())
            .map(|(i, _)| *i),
    }
}

fn validate_training(
    features: &[MlVector],
    labels: &[f64],
    binary: bool,
) -> Result<usize, GbtError> {
    if features.is_empty() {
        return Err(GbtError::EmptyInput);
    }
    if labels.len() != features.len() {
        return Err(GbtError::LabelCountMismatch {
            samples: features.len(),
            labels: labels.len(),
        });
    }
    if features.len() > MAX_GBT_ROWS {
        return Err(GbtError::InvalidParameter(format!(
            "GBT supports at most {MAX_GBT_ROWS} training rows locally"
        )));
    }
    let feature_count = vector_size(&features[0]);
    if feature_count == 0 {
        return Err(GbtError::InvalidParameter(
            "GBT requires at least one feature".to_string(),
        ));
    }
    for (sample, label) in labels.iter().copied().enumerate() {
        if !label.is_finite() || (binary && label != 0.0 && label != 1.0) {
            return Err(GbtError::InvalidLabel { sample, label });
        }
    }
    for (sample, vector) in features.iter().enumerate() {
        let actual = vector_size(vector);
        if actual != feature_count {
            return Err(GbtError::DimensionMismatch {
                sample,
                expected: feature_count,
                actual,
            });
        }
        if let Some(feature) = non_finite_feature(vector) {
            return Err(GbtError::NonFiniteFeature { sample, feature });
        }
    }
    Ok(feature_count)
}

fn tree_config(params: &GbtParams) -> Result<DecisionTreeRegressor, GbtError> {
    Ok(DecisionTreeRegressor::new()
        .with_max_depth(params.max_depth)?
        .with_max_bins(params.max_bins)?
        .with_min_instances_per_node(params.min_instances_per_node)?
        .with_min_info_gain(params.min_info_gain)?)
}

fn subsample_indices(n: usize, rate: f64, rng: &mut LocalRng) -> Vec<usize> {
    if rate >= 1.0 {
        return (0..n).collect();
    }
    let take = ((n as f64 * rate).ceil() as usize).clamp(1, n);
    let mut idx: Vec<usize> = (0..n).collect();
    for i in (1..idx.len()).rev() {
        let j = rng.index(i + 1);
        idx.swap(i, j);
    }
    idx.truncate(take);
    idx.sort_unstable();
    idx
}

fn sigmoid(x: f64) -> f64 {
    if x >= 0.0 {
        1.0 / (1.0 + (-x).exp())
    } else {
        let e = x.exp();
        e / (1.0 + e)
    }
}

/// Shared boosting loop. `residual` maps current scores to per-row targets.
fn boost(
    params: &GbtParams,
    features: &[MlVector],
    initial_targets: &[f64],
    residual: &dyn Fn(&[f64], &[f64]) -> Vec<f64>,
) -> Result<(Vec<DecisionTreeRegressionModel>, Vec<f64>), GbtError> {
    let cells = (features.len() as u64).saturating_mul(params.max_iter as u64);
    if cells > MAX_GBT_CELLS {
        return Err(GbtError::InvalidParameter(
            "GBT training exceeds local cell limit".to_string(),
        ));
    }
    let config = tree_config(params)?;
    let first = config.fit(features, initial_targets)?;
    let mut scores: Vec<f64> = features
        .iter()
        .map(|row| first.predict(row).unwrap_or(0.0))
        .collect();
    let mut trees = vec![first];
    let mut weights = vec![1.0_f64];
    let mut rng = LocalRng::new(params.seed as u64);
    for _ in 1..params.max_iter {
        let targets = residual(&scores, initial_targets);
        let rows = subsample_indices(features.len(), params.subsampling_rate, &mut rng);
        let sub_features: Vec<MlVector> = rows.iter().map(|&i| features[i].clone()).collect();
        let sub_targets: Vec<f64> = rows.iter().map(|&i| targets[i]).collect();
        let tree = config.fit(&sub_features, &sub_targets)?;
        for (score, row) in scores.iter_mut().zip(features.iter()) {
            if let Ok(prediction) = tree.predict(row) {
                *score += params.learning_rate * prediction;
            }
        }
        trees.push(tree);
        weights.push(params.learning_rate);
    }
    Ok((trees, weights))
}

fn margin_of(
    trees: &[DecisionTreeRegressionModel],
    weights: &[f64],
    features: &MlVector,
    feature_count: usize,
) -> Result<f64, GbtError> {
    let actual = vector_size(features);
    if actual != feature_count {
        return Err(GbtError::PredictionDimensionMismatch {
            expected: feature_count,
            actual,
        });
    }
    if let Some(feature) = non_finite_feature(features) {
        return Err(GbtError::NonFinitePredictionFeature(feature));
    }
    let mut margin = 0.0;
    for (tree, weight) in trees.iter().zip(weights) {
        margin += weight * tree.predict(features)?;
    }
    Ok(margin)
}

fn save_forest(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    features_col: &str,
    label_col: &str,
    prediction_col: &str,
    extra_params: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
    trees: &[DecisionTreeRegressionModel],
    weights: &[f64],
    feature_count: usize,
    prob_cols: bool,
) -> Result<(), GbtError> {
    let mut param_map = serde_json::Map::new();
    param_map.insert(
        "featuresCol".to_string(),
        serde_json::Value::String(features_col.to_string()),
    );
    param_map.insert(
        "labelCol".to_string(),
        serde_json::Value::String(label_col.to_string()),
    );
    param_map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String(prediction_col.to_string()),
    );
    for (key, value) in extra_params {
        param_map.insert(key, value);
    }
    let mut extra = serde_json::Map::new();
    extra.insert(
        "numFeatures".to_string(),
        serde_json::json!(feature_count as i64),
    );
    extra.insert(
        "numTrees".to_string(),
        serde_json::json!(trees.len() as i64),
    );
    crate::spark_ml_write_metadata_with_extra(
        root,
        class,
        uid,
        param_map,
        default_map,
        Some(extra),
    )
    .map_err(GbtError::Persistence)?;
    let _ = prob_cols;
    let trees_rows: Vec<(i32, Vec<crate::decision_tree::SparkTreeNodeRow>)> = trees
        .iter()
        .enumerate()
        .map(|(index, tree)| (index as i32, tree.spark_flatten(None)))
        .collect();
    crate::decision_tree::spark_write_forest_parquet(&root.join("data"), &trees_rows)
        .map_err(|e| GbtError::Persistence(e.to_string()))?;
    let entries: Vec<crate::decision_tree::SparkTreeMetadataEntry> = trees
        .iter()
        .enumerate()
        .map(|(index, tree)| {
            (
                tree.uid().to_string(),
                "org.apache.spark.ml.regression.DecisionTreeRegressionModel",
                "variance",
                weights.get(index).copied().unwrap_or(1.0),
                features_col.to_string(),
                label_col.to_string(),
                prediction_col.to_string(),
            )
        })
        .collect();
    crate::decision_tree::spark_write_trees_metadata(root, &entries)
        .map_err(|e| GbtError::Persistence(e.to_string()))?;
    Ok(())
}

fn load_forest(
    root: &std::path::Path,
    class: &str,
) -> Result<
    (
        String,
        serde_json::Map<String, serde_json::Value>,
        Vec<DecisionTreeRegressionModel>,
        Vec<f64>,
        usize,
    ),
    GbtError,
> {
    let (uid, params, raw) =
        crate::spark_ml_read_metadata_value(root, class).map_err(GbtError::Persistence)?;
    let grouped = crate::decision_tree::spark_read_forest_parquet(&root.join("data"))
        .map_err(|e| GbtError::Persistence(e.to_string()))?;
    let max_feature = grouped
        .values()
        .flat_map(|rows| rows.iter().map(|r| r.feature_index.max(-1) as i64))
        .max()
        .unwrap_or(-1);
    let num_features = raw
        .get("numFeatures")
        .and_then(|v| v.as_i64())
        .map(|v| v.max(0) as usize)
        .filter(|v| *v > 0)
        .unwrap_or((max_feature + 1).max(1) as usize);
    let weights_by_id: std::collections::BTreeMap<i32, f64> =
        crate::decision_tree::spark_read_trees_weights(root)
            .map_err(|e| GbtError::Persistence(e.to_string()))?
            .into_iter()
            .collect();
    let mut trees = Vec::new();
    let mut weights = Vec::new();
    for (tree_id, rows) in &grouped {
        let (tree_root, importances) =
            crate::decision_tree::spark_build_regression_tree(rows, num_features)
                .map_err(|e| GbtError::Persistence(e.to_string()))?;
        trees.push(DecisionTreeRegressionModel::spark_from_nodes(
            tree_root,
            num_features,
            importances,
        ));
        weights.push(weights_by_id.get(tree_id).copied().unwrap_or(1.0));
    }
    Ok((uid, params, trees, weights, num_features))
}

fn text_param(
    params: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    default: &str,
) -> String {
    params
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| default.to_string())
}

/// Spark `GBTRegressor` estimator (squared loss).
#[derive(Clone, Debug, PartialEq)]
pub struct GBTRegressor {
    params: GbtParams,
}

gbt_builder!(GBTRegressor, GBTRegressionModel);

impl GBTRegressor {
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<GBTRegressionModel, GbtError> {
        let feature_count = validate_training(features, labels, false)?;
        let (trees, weights) = boost(&self.params, features, labels, &|scores, targets| {
            targets
                .iter()
                .zip(scores.iter())
                .map(|(y, s)| y - s)
                .collect()
        })?;
        Ok(GBTRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("GBTRegressor"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            trees,
            weights,
            feature_count,
            learning_rate: self.params.learning_rate,
        })
    }
}

/// Fitted Spark `GBTRegressionModel`.
#[derive(Clone, Debug, PartialEq)]
pub struct GBTRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    trees: Vec<DecisionTreeRegressionModel>,
    weights: Vec<f64>,
    feature_count: usize,
    learning_rate: f64,
}

impl GBTRegressionModel {
    pub fn trees(&self) -> &[DecisionTreeRegressionModel] {
        &self.trees
    }
    pub fn tree_weights(&self) -> &[f64] {
        &self.weights
    }
    pub fn learning_rate(&self) -> f64 {
        self.learning_rate
    }
    pub fn num_features(&self) -> usize {
        self.feature_count
    }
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

    pub fn predict(&self, features: &MlVector) -> Result<f64, GbtError> {
        margin_of(&self.trees, &self.weights, features, self.feature_count)
    }

    pub fn feature_importances(&self) -> Vec<f64> {
        let mut totals = vec![0.0; self.feature_count];
        for tree in &self.trees {
            for (index, value) in tree.feature_importances().iter().enumerate() {
                if index < totals.len() {
                    totals[index] += value;
                }
            }
        }
        totals
    }

    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), GbtError> {
        let mut extra_params = serde_json::Map::new();
        extra_params.insert(
            "maxIter".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        extra_params.insert(
            "stepSize".to_string(),
            serde_json::json!(self.learning_rate),
        );
        save_forest(
            path.as_ref(),
            "org.apache.spark.ml.regression.GBTRegressionModel",
            &self.uid,
            &self.features_col,
            &self.label_col,
            &self.prediction_col,
            extra_params,
            gbt_default_map("squared", false),
            &self.trees,
            &self.weights,
            self.feature_count,
            false,
        )
    }

    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, GbtError> {
        let (uid, params, trees, weights, num_features) = load_forest(
            path.as_ref(),
            "org.apache.spark.ml.regression.GBTRegressionModel",
        )?;
        let learning_rate = weights.get(1).copied().unwrap_or(0.1);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("GBTRegressor")
            } else {
                uid
            },
            features_col: text_param(&params, "featuresCol", "features"),
            label_col: text_param(&params, "labelCol", "label"),
            prediction_col: text_param(&params, "predictionCol", "prediction"),
            trees,
            weights,
            feature_count: num_features,
            learning_rate,
        })
    }
}

/// Spark `GBTClassifier` estimator (binary, logistic loss).
#[derive(Clone, Debug, PartialEq)]
pub struct GBTClassifier {
    params: GbtParams,
}

gbt_builder!(GBTClassifier, GBTClassificationModel);

impl GBTClassifier {
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<GBTClassificationModel, GbtError> {
        let feature_count = validate_training(features, labels, true)?;
        let (trees, weights) = boost(&self.params, features, labels, &|scores, targets| {
            targets
                .iter()
                .zip(scores.iter())
                .map(|(y, s)| y - sigmoid(*s))
                .collect()
        })?;
        Ok(GBTClassificationModel {
            uid: crate::string_indexer::generate_ml_uid("GBTClassifier"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            trees,
            weights,
            feature_count,
            learning_rate: self.params.learning_rate,
        })
    }
}

/// Fitted Spark `GBTClassificationModel` (binary).
#[derive(Clone, Debug, PartialEq)]
pub struct GBTClassificationModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    trees: Vec<DecisionTreeRegressionModel>,
    weights: Vec<f64>,
    feature_count: usize,
    learning_rate: f64,
}

impl GBTClassificationModel {
    pub fn trees(&self) -> &[DecisionTreeRegressionModel] {
        &self.trees
    }
    pub fn tree_weights(&self) -> &[f64] {
        &self.weights
    }
    pub fn learning_rate(&self) -> f64 {
        self.learning_rate
    }
    pub fn num_features(&self) -> usize {
        self.feature_count
    }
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

    /// Boosted margin `sum_i w_i * T_i(x)`.
    pub fn margin(&self, features: &MlVector) -> Result<f64, GbtError> {
        margin_of(&self.trees, &self.weights, features, self.feature_count)
    }

    pub fn predict_probability(&self, features: &MlVector) -> Result<f64, GbtError> {
        Ok(sigmoid(self.margin(features)?))
    }

    /// Spark binary convention: raw predictions `[-margin, margin]`.
    pub fn predict_raw(&self, features: &MlVector) -> Result<Vec<f64>, GbtError> {
        let margin = self.margin(features)?;
        Ok(vec![-margin, margin])
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, GbtError> {
        Ok(if self.margin(features)? > 0.0 {
            1.0
        } else {
            0.0
        })
    }

    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), GbtError> {
        let mut extra_params = serde_json::Map::new();
        extra_params.insert(
            "maxIter".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        extra_params.insert(
            "stepSize".to_string(),
            serde_json::json!(self.learning_rate),
        );
        save_forest(
            path.as_ref(),
            "org.apache.spark.ml.classification.GBTClassificationModel",
            &self.uid,
            &self.features_col,
            &self.label_col,
            &self.prediction_col,
            extra_params,
            gbt_default_map("logistic", true),
            &self.trees,
            &self.weights,
            self.feature_count,
            true,
        )
    }

    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, GbtError> {
        let (uid, params, trees, weights, num_features) = load_forest(
            path.as_ref(),
            "org.apache.spark.ml.classification.GBTClassificationModel",
        )?;
        let learning_rate = weights.get(1).copied().unwrap_or(0.1);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("GBTClassifier")
            } else {
                uid
            },
            features_col: text_param(&params, "featuresCol", "features"),
            label_col: text_param(&params, "labelCol", "label"),
            prediction_col: text_param(&params, "predictionCol", "prediction"),
            trees,
            weights,
            feature_count: num_features,
            learning_rate,
        })
    }
}

fn gbt_default_map(
    loss_type: &str,
    classification: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let mut map = serde_json::Map::new();
    map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
    map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
    map.insert(
        "featureSubsetStrategy".to_string(),
        serde_json::Value::String("all".to_string()),
    );
    map.insert(
        "featuresCol".to_string(),
        serde_json::Value::String("features".to_string()),
    );
    map.insert(
        "impurity".to_string(),
        serde_json::Value::String("variance".to_string()),
    );
    map.insert(
        "labelCol".to_string(),
        serde_json::Value::String("label".to_string()),
    );
    map.insert(
        "leafCol".to_string(),
        serde_json::Value::String(String::new()),
    );
    map.insert(
        "lossType".to_string(),
        serde_json::Value::String(loss_type.to_string()),
    );
    map.insert("maxBins".to_string(), serde_json::json!(32_i64));
    map.insert("maxDepth".to_string(), serde_json::json!(5_i64));
    map.insert("maxIter".to_string(), serde_json::json!(20_i64));
    map.insert("maxMemoryInMB".to_string(), serde_json::json!(256_i64));
    map.insert("minInfoGain".to_string(), serde_json::json!(0.0_f64));
    map.insert("minInstancesPerNode".to_string(), serde_json::json!(1_i64));
    map.insert(
        "minWeightFractionPerNode".to_string(),
        serde_json::json!(0.0_f64),
    );
    map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String("prediction".to_string()),
    );
    if classification {
        map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
    }
    map.insert("seed".to_string(), serde_json::json!(0_i64));
    map.insert("stepSize".to_string(), serde_json::json!(0.1_f64));
    map.insert("subsamplingRate".to_string(), serde_json::json!(1.0_f64));
    map.insert("validationTol".to_string(), serde_json::json!(0.01_f64));
    map
}
