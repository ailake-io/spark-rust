//! Bounded local Spark-style random-forest classification.
//!
//! This composes the native local decision-tree core. To keep memory bounded,
//! rows are bootstrapped one tree at a time. Feature subsampling is performed
//! once per tree rather than once per node as Spark does, so the API is useful
//! locally but remains partial compatibility.

use crate::{
    DecisionTreeClassificationModel, DecisionTreeClassifier, DecisionTreeError,
    DecisionTreeImpurity, DecisionTreeRegressionModel, DecisionTreeRegressor, MlVector,
};
use std::fmt;

/// Upper bound on trees in one local forest fit.
pub const MAX_LOCAL_FOREST_TREES: usize = 128;
/// Upper bound on sample rows times selected features for one tree.
pub const MAX_LOCAL_FOREST_TREE_CELLS: usize = 5_000_000;
/// Upper bound on the cumulative sample cells trained across the forest.
pub const MAX_LOCAL_FOREST_TOTAL_CELLS: usize = 100_000_000;

/// Configuration for a local random-forest classifier.
#[derive(Clone, Debug, PartialEq)]
pub struct RandomForestClassifier {
    num_trees: usize,
    max_depth: usize,
    max_bins: usize,
    min_instances_per_node: usize,
    min_info_gain: f64,
    impurity: DecisionTreeImpurity,
    feature_subset_strategy: String,
    bootstrap: bool,
    subsampling_rate: f64,
    seed: i64,
}

impl Default for RandomForestClassifier {
    fn default() -> Self {
        Self {
            num_trees: 20,
            max_depth: 5,
            max_bins: 32,
            min_instances_per_node: 1,
            min_info_gain: 0.0,
            impurity: DecisionTreeImpurity::Gini,
            feature_subset_strategy: "auto".into(),
            bootstrap: true,
            subsampling_rate: 1.0,
            seed: 0,
        }
    }
}

/// Errors from local random-forest configuration, training, or prediction.
#[derive(Clone, Debug, PartialEq)]
pub enum RandomForestError {
    InvalidNumTrees(usize),
    InvalidFeatureSubsetStrategy(String),
    InvalidSubsamplingRate(f64),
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
    LocalInputTooLarge,
    NoClasses,
    TooManyClasses(usize),
    PredictionDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    NonFinitePredictionFeature(usize),
    DecisionTree(DecisionTreeError),
    Persistence(String),
}

impl fmt::Display for RandomForestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNumTrees(value) => write!(
                f,
                "numTrees must be between 1 and {MAX_LOCAL_FOREST_TREES}, got {value}"
            ),
            Self::InvalidFeatureSubsetStrategy(value) => write!(
                f,
                "unsupported featureSubsetStrategy {value:?}; use auto, all, onethird, sqrt, log2, or a fraction in (0, 1]"
            ),
            Self::InvalidSubsamplingRate(value) => write!(
                f,
                "subsamplingRate must be finite and in (0, 1], got {value}"
            ),
            Self::EmptyInput => write!(f, "RandomForestClassifier requires at least one row"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "received {samples} feature rows but {labels} labels")
            }
            Self::InvalidLabel { sample, label } => {
                write!(f, "label in row {sample} must be finite, got {label}")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "feature vector {sample} has {actual} dimensions, expected {expected}"
            ),
            Self::NonFiniteFeature { sample, feature } => write!(
                f,
                "feature {feature} in training row {sample} is not finite"
            ),
            Self::LocalInputTooLarge => write!(
                f,
                "local random-forest training exceeds configured row/cell limits"
            ),
            Self::NoClasses => write!(f, "RandomForestClassifier received no label classes"),
            Self::TooManyClasses(value) => write!(
                f,
                "local RandomForestClassifier supports at most 1024 classes, got {value}"
            ),
            Self::PredictionDimensionMismatch { expected, actual } => write!(
                f,
                "prediction vector has {actual} dimensions, expected {expected}"
            ),
            Self::NonFinitePredictionFeature(feature) => {
                write!(f, "prediction feature {feature} is not finite")
            }
            Self::DecisionTree(error) => write!(f, "decision tree training failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "random forest persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for RandomForestError {}

impl From<DecisionTreeError> for RandomForestError {
    fn from(value: DecisionTreeError) -> Self {
        Self::DecisionTree(value)
    }
}

impl RandomForestClassifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_num_trees(mut self, value: usize) -> Result<Self, RandomForestError> {
        if !(1..=MAX_LOCAL_FOREST_TREES).contains(&value) {
            return Err(RandomForestError::InvalidNumTrees(value));
        }
        self.num_trees = value;
        Ok(self)
    }

    pub fn with_max_depth(mut self, value: usize) -> Result<Self, RandomForestError> {
        DecisionTreeClassifier::new().with_max_depth(value)?;
        self.max_depth = value;
        Ok(self)
    }

    pub fn with_max_bins(mut self, value: usize) -> Result<Self, RandomForestError> {
        DecisionTreeClassifier::new().with_max_bins(value)?;
        self.max_bins = value;
        Ok(self)
    }

    pub fn with_min_instances_per_node(mut self, value: usize) -> Result<Self, RandomForestError> {
        DecisionTreeClassifier::new().with_min_instances_per_node(value)?;
        self.min_instances_per_node = value;
        Ok(self)
    }

    pub fn with_min_info_gain(mut self, value: f64) -> Result<Self, RandomForestError> {
        DecisionTreeClassifier::new().with_min_info_gain(value)?;
        self.min_info_gain = value;
        Ok(self)
    }

    pub fn with_impurity(mut self, value: DecisionTreeImpurity) -> Self {
        self.impurity = value;
        self
    }

    pub fn with_feature_subset_strategy(
        mut self,
        value: impl Into<String>,
    ) -> Result<Self, RandomForestError> {
        let value = value.into().to_ascii_lowercase();
        if !valid_feature_subset_strategy(&value) {
            return Err(RandomForestError::InvalidFeatureSubsetStrategy(value));
        }
        self.feature_subset_strategy = value;
        Ok(self)
    }

    pub fn with_bootstrap(mut self, value: bool) -> Self {
        self.bootstrap = value;
        self
    }

    pub fn with_subsampling_rate(mut self, value: f64) -> Result<Self, RandomForestError> {
        if !value.is_finite() || !(0.0 < value && value <= 1.0) {
            return Err(RandomForestError::InvalidSubsamplingRate(value));
        }
        self.subsampling_rate = value;
        Ok(self)
    }

    pub fn with_seed(mut self, value: i64) -> Self {
        self.seed = value;
        self
    }

    pub fn num_trees(&self) -> usize {
        self.num_trees
    }
    pub fn max_depth(&self) -> usize {
        self.max_depth
    }
    pub fn feature_subset_strategy(&self) -> &str {
        &self.feature_subset_strategy
    }
    pub fn bootstrap(&self) -> bool {
        self.bootstrap
    }
    pub fn subsampling_rate(&self) -> f64 {
        self.subsampling_rate
    }
    pub fn seed(&self) -> i64 {
        self.seed
    }

    /// Fits a local ensemble from numeric dense/sparse feature vectors and
    /// zero-based integer class labels.
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<RandomForestClassificationModel, RandomForestError> {
        if features.is_empty() {
            return Err(RandomForestError::EmptyInput);
        }
        if labels.len() != features.len() {
            return Err(RandomForestError::LabelCountMismatch {
                samples: features.len(),
                labels: labels.len(),
            });
        }
        if features.len() > 100_000 {
            return Err(RandomForestError::LocalInputTooLarge);
        }
        let feature_count = vector_size(&features[0]);
        for (sample, label) in labels.iter().copied().enumerate() {
            if !label.is_finite() {
                return Err(RandomForestError::InvalidLabel { sample, label });
            }
        }
        if feature_count == 0 {
            return Err(RandomForestError::LocalInputTooLarge);
        }
        for (sample, vector) in features.iter().enumerate() {
            let actual = vector_size(vector);
            if actual != feature_count {
                return Err(RandomForestError::DimensionMismatch {
                    sample,
                    expected: feature_count,
                    actual,
                });
            }
            if let Some(feature) = non_finite_feature(vector) {
                return Err(RandomForestError::NonFiniteFeature { sample, feature });
            }
        }
        let mut class_labels = labels.to_vec();
        class_labels.sort_by(f64::total_cmp);
        class_labels.dedup_by(|left, right| *left == *right);
        if class_labels.len() > 1_024 {
            return Err(RandomForestError::TooManyClasses(class_labels.len()));
        }
        let selected_count =
            feature_subset_count(&self.feature_subset_strategy, feature_count, self.num_trees)?;
        let sample_count = ((features.len() as f64) * self.subsampling_rate)
            .ceil()
            .max(1.0) as usize;
        if sample_count
            .checked_mul(selected_count)
            .filter(|cells| *cells <= MAX_LOCAL_FOREST_TREE_CELLS)
            .is_none()
            || sample_count
                .checked_mul(selected_count)
                .and_then(|cells| cells.checked_mul(self.num_trees))
                .filter(|cells| *cells <= MAX_LOCAL_FOREST_TOTAL_CELLS)
                .is_none()
        {
            return Err(RandomForestError::LocalInputTooLarge);
        }

        let mut trees = Vec::with_capacity(self.num_trees);
        let mut features_by_tree = Vec::with_capacity(self.num_trees);
        let mut rng = LocalRng::new(self.seed as u64);
        for tree_index in 0..self.num_trees {
            let mut tree_rng = LocalRng::new(
                rng.next_u64() ^ (tree_index as u64).wrapping_mul(0x9E3779B97F4A7C15),
            );
            let selected_features = select_features(feature_count, selected_count, &mut tree_rng);
            let sample_indices =
                sample_indices(features.len(), sample_count, self.bootstrap, &mut tree_rng);
            let projected_features = sample_indices
                .iter()
                .map(|&row| project(&features[row], &selected_features))
                .collect::<Vec<_>>();
            let projected_labels = sample_indices
                .iter()
                .map(|&row| labels[row])
                .collect::<Vec<_>>();
            let config = DecisionTreeClassifier::new()
                .with_max_depth(self.max_depth)?
                .with_max_bins(self.max_bins)?
                .with_min_instances_per_node(self.min_instances_per_node)?
                .with_min_info_gain(self.min_info_gain)?
                .with_impurity(self.impurity);
            trees.push(config.fit(&projected_features, &projected_labels)?);
            features_by_tree.push(selected_features);
        }

        Ok(RandomForestClassificationModel {
            uid: crate::string_indexer::generate_ml_uid("RandomForestClassifier"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            trees,
            features_by_tree,
            feature_count,
            class_labels,
        })
    }
}

/// Fitted local random forest. Each tree has equal weight, as in Spark.
#[derive(Clone, Debug, PartialEq)]
pub struct RandomForestClassificationModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    trees: Vec<DecisionTreeClassificationModel>,
    features_by_tree: Vec<Vec<usize>>,
    feature_count: usize,
    class_labels: Vec<f64>,
}

impl RandomForestClassificationModel {
    pub fn trees(&self) -> &[DecisionTreeClassificationModel] {
        &self.trees
    }
    pub fn num_features(&self) -> usize {
        self.feature_count
    }
    pub fn num_classes(&self) -> usize {
        self.class_labels.len()
    }
    pub fn class_labels(&self) -> &[f64] {
        &self.class_labels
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

    /// Write in Spark 4.3.0's `RandomForestClassificationModel` layout:
    /// `(treeID, nodeData)` node rows plus `numFeatures`/`numClasses`/
    /// `numTrees` extra metadata fields. Per-tree projected feature
    /// indices are remapped to the original feature indices.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RandomForestError> {
        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "numTrees".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("bootstrap".to_string(), serde_json::Value::Bool(true));
        default_map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
        default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
        default_map.insert(
            "featureSubsetStrategy".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "impurity".to_string(),
            serde_json::Value::String("gini".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "leafCol".to_string(),
            serde_json::Value::String(String::new()),
        );
        default_map.insert("maxBins".to_string(), serde_json::json!(32_i64));
        default_map.insert("maxDepth".to_string(), serde_json::json!(5_i64));
        default_map.insert("maxMemoryInMB".to_string(), serde_json::json!(256_i64));
        default_map.insert("minInfoGain".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("minInstancesPerNode".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "minWeightFractionPerNode".to_string(),
            serde_json::json!(0.0_f64),
        );
        default_map.insert("numTrees".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert("pruneTree".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        default_map.insert("subsamplingRate".to_string(), serde_json::json!(1.0_f64));
        let mut extra = serde_json::Map::new();
        extra.insert(
            "numFeatures".to_string(),
            serde_json::json!(self.feature_count as i64),
        );
        extra.insert(
            "numClasses".to_string(),
            serde_json::json!(self.class_labels.len() as i64),
        );
        extra.insert(
            "numTrees".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.classification.RandomForestClassificationModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(RandomForestError::Persistence)?;
        let trees_rows: Vec<(i32, Vec<crate::decision_tree::SparkTreeNodeRow>)> = self
            .trees
            .iter()
            .enumerate()
            .map(|(index, tree)| {
                let feature_map = self
                    .features_by_tree
                    .get(index)
                    .map(|selected| selected.as_slice());
                (index as i32, tree.spark_flatten(feature_map))
            })
            .collect();
        crate::decision_tree::spark_write_forest_parquet(&root.join("data"), &trees_rows)
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
        // Per-tree metadata rows Spark's forest loader requires.
        let entries: Vec<crate::decision_tree::SparkTreeMetadataEntry> = self
            .trees
            .iter()
            .map(|tree| {
                (
                    tree.uid().to_string(),
                    "org.apache.spark.ml.classification.DecisionTreeClassificationModel",
                    "gini",
                    1.0,
                    self.features_col.clone(),
                    self.label_col.clone(),
                    self.prediction_col.clone(),
                )
            })
            .collect();
        crate::decision_tree::spark_write_trees_metadata(root, &entries)
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RandomForestError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.classification.RandomForestClassificationModel",
        )
        .map_err(RandomForestError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let grouped = crate::decision_tree::spark_read_forest_parquet(&root.join("data"))
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
        let num_classes = raw
            .get("numClasses")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or(0);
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
        let class_labels: Vec<f64> = (0..num_classes).map(|v| v as f64).collect();
        let mut trees = Vec::new();
        for (_, rows) in &grouped {
            let (tree_root, importances) = crate::decision_tree::spark_build_classification_tree(
                rows,
                num_features,
                num_classes,
            )
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
            trees.push(DecisionTreeClassificationModel::spark_from_nodes(
                tree_root,
                num_features,
                class_labels.clone(),
                importances,
            ));
        }
        let features_by_tree = vec![(0..num_features).collect::<Vec<usize>>(); trees.len()];
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RandomForestClassifier")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            trees,
            features_by_tree,
            feature_count: num_features,
            class_labels,
        })
    }

    pub fn predict_raw(&self, features: &MlVector) -> Result<Vec<f64>, RandomForestError> {
        self.validate(features)?;
        let mut votes = vec![0.0; self.class_labels.len()];
        for (tree, selected) in self.trees.iter().zip(&self.features_by_tree) {
            let projected = project(features, selected);
            let raw = tree.predict_raw(&projected)?;
            let total = raw.iter().sum::<f64>();
            if total == 0.0 {
                continue;
            }
            for (index, &tree_label) in tree.class_labels().iter().enumerate() {
                if let Some(class_index) = self
                    .class_labels
                    .iter()
                    .position(|label| *label == tree_label)
                {
                    votes[class_index] += raw[index] / total;
                }
            }
        }
        Ok(votes)
    }

    pub fn predict_probabilities(
        &self,
        features: &MlVector,
    ) -> Result<Vec<f64>, RandomForestError> {
        let mut probabilities = self.predict_raw(features)?;
        let sum = probabilities.iter().sum::<f64>();
        if sum > 0.0 {
            probabilities.iter_mut().for_each(|value| *value /= sum);
        }
        Ok(probabilities)
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, RandomForestError> {
        let probabilities = self.predict_probabilities(features)?;
        let best = probabilities
            .iter()
            .enumerate()
            .max_by(|(left_i, left), (right_i, right)| {
                left.total_cmp(right).then_with(|| right_i.cmp(left_i))
            })
            .map(|(index, _)| index)
            .ok_or(RandomForestError::NoClasses)?;
        Ok(self.class_labels[best])
    }

    pub fn feature_importances(&self) -> Vec<f64> {
        let mut result = vec![0.0; self.feature_count];
        for (tree, selected) in self.trees.iter().zip(&self.features_by_tree) {
            for (local_index, &global_index) in selected.iter().enumerate() {
                result[global_index] +=
                    tree.feature_importances()[local_index] / self.trees.len() as f64;
            }
        }
        let total = result.iter().sum::<f64>();
        if total > 0.0 {
            result.iter_mut().for_each(|value| *value /= total);
        }
        result
    }

    fn validate(&self, features: &MlVector) -> Result<(), RandomForestError> {
        let actual = vector_size(features);
        if actual != self.feature_count {
            return Err(RandomForestError::PredictionDimensionMismatch {
                expected: self.feature_count,
                actual,
            });
        }
        if let Some(feature) = non_finite_feature(features) {
            return Err(RandomForestError::NonFinitePredictionFeature(feature));
        }
        Ok(())
    }
}

fn valid_feature_subset_strategy(strategy: &str) -> bool {
    matches!(strategy, "auto" | "all" | "onethird" | "sqrt" | "log2")
        || strategy
            .parse::<f64>()
            .is_ok_and(|fraction| fraction.is_finite() && 0.0 < fraction && fraction <= 1.0)
}

fn feature_subset_count(
    strategy: &str,
    feature_count: usize,
    num_trees: usize,
) -> Result<usize, RandomForestError> {
    let count = match strategy {
        "all" => feature_count,
        "auto" if num_trees == 1 => feature_count,
        "auto" | "sqrt" => (feature_count as f64).sqrt().floor() as usize,
        "onethird" => (feature_count as f64 / 3.0).ceil() as usize,
        "log2" => (usize::BITS - feature_count.leading_zeros() - 1) as usize,
        value => (feature_count as f64 * value.parse::<f64>().unwrap_or(1.0)).ceil() as usize,
    };
    Ok(count.max(1).min(feature_count))
}

fn select_features(feature_count: usize, selected_count: usize, rng: &mut LocalRng) -> Vec<usize> {
    let mut indices = (0..feature_count).collect::<Vec<_>>();
    for index in 0..selected_count {
        let chosen = index + rng.index(feature_count - index);
        indices.swap(index, chosen);
    }
    let mut selected = indices[..selected_count].to_vec();
    selected.sort_unstable();
    selected
}

fn sample_indices(
    row_count: usize,
    sample_count: usize,
    bootstrap: bool,
    rng: &mut LocalRng,
) -> Vec<usize> {
    if bootstrap {
        (0..sample_count).map(|_| rng.index(row_count)).collect()
    } else {
        let mut rows = (0..row_count).collect::<Vec<_>>();
        for index in 0..sample_count.min(row_count) {
            let chosen = index + rng.index(row_count - index);
            rows.swap(index, chosen);
        }
        rows.truncate(sample_count.min(row_count));
        rows
    }
}

fn project(vector: &MlVector, selected: &[usize]) -> MlVector {
    MlVector::Dense(
        selected
            .iter()
            .map(|&index| feature_value(vector, index))
            .collect(),
    )
}

fn vector_size(vector: &MlVector) -> usize {
    match vector {
        MlVector::Dense(values) => values.len(),
        MlVector::Sparse(vector) => vector.size(),
    }
}

fn feature_value(vector: &MlVector, feature: usize) -> f64 {
    match vector {
        MlVector::Dense(values) => values[feature],
        MlVector::Sparse(vector) => vector
            .indices()
            .binary_search(&feature)
            .map_or(0.0, |index| vector.values()[index]),
    }
}

fn non_finite_feature(vector: &MlVector) -> Option<usize> {
    match vector {
        MlVector::Dense(values) => values.iter().position(|value| !value.is_finite()),
        MlVector::Sparse(vector) => vector
            .values()
            .iter()
            .position(|value| !value.is_finite())
            .map(|position| vector.indices()[position]),
    }
}

pub(crate) struct LocalRng(u64);

impl LocalRng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D049BB133111EB);
        value ^ (value >> 31)
    }
    pub(crate) fn index(&mut self, upper: usize) -> usize {
        (self.next_u64() % upper as u64) as usize
    }
}

/// Configuration for a local random-forest regressor (Spark parity:
/// bootstrap/feature-subset per tree, equal-weight averaging).
#[derive(Clone, Debug, PartialEq)]
pub struct RandomForestRegressor {
    num_trees: usize,
    max_depth: usize,
    max_bins: usize,
    min_instances_per_node: usize,
    min_info_gain: f64,
    feature_subset_strategy: String,
    bootstrap: bool,
    subsampling_rate: f64,
    seed: i64,
}

impl Default for RandomForestRegressor {
    fn default() -> Self {
        Self {
            num_trees: 20,
            max_depth: 5,
            max_bins: 32,
            min_instances_per_node: 1,
            min_info_gain: 0.0,
            feature_subset_strategy: "auto".to_string(),
            bootstrap: true,
            subsampling_rate: 1.0,
            seed: 0,
        }
    }
}

impl RandomForestRegressor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_num_trees(mut self, value: usize) -> Result<Self, RandomForestError> {
        if value == 0 || value > MAX_LOCAL_FOREST_TREES {
            return Err(RandomForestError::LocalInputTooLarge);
        }
        self.num_trees = value;
        Ok(self)
    }

    pub fn with_max_depth(mut self, value: usize) -> Result<Self, RandomForestError> {
        self.max_depth = value;
        Ok(self)
    }

    pub fn with_max_bins(mut self, value: usize) -> Result<Self, RandomForestError> {
        self.max_bins = value;
        Ok(self)
    }

    pub fn with_min_instances_per_node(mut self, value: usize) -> Result<Self, RandomForestError> {
        self.min_instances_per_node = value;
        Ok(self)
    }

    pub fn with_min_info_gain(mut self, value: f64) -> Result<Self, RandomForestError> {
        self.min_info_gain = value;
        Ok(self)
    }

    pub fn with_feature_subset_strategy(
        mut self,
        value: impl Into<String>,
    ) -> Result<Self, RandomForestError> {
        self.feature_subset_strategy = value.into();
        Ok(self)
    }

    pub fn with_bootstrap(mut self, value: bool) -> Self {
        self.bootstrap = value;
        self
    }

    pub fn with_subsampling_rate(mut self, value: f64) -> Result<Self, RandomForestError> {
        self.subsampling_rate = value;
        Ok(self)
    }

    pub fn with_seed(mut self, value: i64) -> Self {
        self.seed = value;
        self
    }

    pub fn num_trees(&self) -> usize {
        self.num_trees
    }

    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<RandomForestRegressionModel, RandomForestError> {
        if features.is_empty() {
            return Err(RandomForestError::EmptyInput);
        }
        if labels.len() != features.len() {
            return Err(RandomForestError::LabelCountMismatch {
                samples: features.len(),
                labels: labels.len(),
            });
        }
        if features.len() > 100_000 {
            return Err(RandomForestError::LocalInputTooLarge);
        }
        let feature_count = vector_size(&features[0]);
        for (sample, label) in labels.iter().copied().enumerate() {
            if !label.is_finite() {
                return Err(RandomForestError::InvalidLabel { sample, label });
            }
        }
        if feature_count == 0 {
            return Err(RandomForestError::LocalInputTooLarge);
        }
        for (sample, vector) in features.iter().enumerate() {
            let actual = vector_size(vector);
            if actual != feature_count {
                return Err(RandomForestError::DimensionMismatch {
                    sample,
                    expected: feature_count,
                    actual,
                });
            }
            if let Some(feature) = non_finite_feature(vector) {
                return Err(RandomForestError::NonFiniteFeature { sample, feature });
            }
        }
        let selected_count =
            feature_subset_count(&self.feature_subset_strategy, feature_count, self.num_trees)?;
        let sample_count = ((features.len() as f64) * self.subsampling_rate)
            .ceil()
            .max(1.0) as usize;
        if sample_count
            .checked_mul(selected_count)
            .filter(|cells| *cells <= MAX_LOCAL_FOREST_TREE_CELLS)
            .is_none()
            || sample_count
                .checked_mul(selected_count)
                .and_then(|cells| cells.checked_mul(self.num_trees))
                .filter(|cells| *cells <= MAX_LOCAL_FOREST_TOTAL_CELLS)
                .is_none()
        {
            return Err(RandomForestError::LocalInputTooLarge);
        }

        let mut trees = Vec::with_capacity(self.num_trees);
        let mut features_by_tree = Vec::with_capacity(self.num_trees);
        let mut rng = LocalRng::new(self.seed as u64);
        for tree_index in 0..self.num_trees {
            let mut tree_rng = LocalRng::new(
                rng.next_u64() ^ (tree_index as u64).wrapping_mul(0x9E3779B97F4A7C15),
            );
            let selected_features = select_features(feature_count, selected_count, &mut tree_rng);
            let sample_indices =
                sample_indices(features.len(), sample_count, self.bootstrap, &mut tree_rng);
            let projected_features = sample_indices
                .iter()
                .map(|&row| project(&features[row], &selected_features))
                .collect::<Vec<_>>();
            let projected_labels = sample_indices
                .iter()
                .map(|&row| labels[row])
                .collect::<Vec<_>>();
            let config = DecisionTreeRegressor::new()
                .with_max_depth(self.max_depth)?
                .with_max_bins(self.max_bins)?
                .with_min_instances_per_node(self.min_instances_per_node)?
                .with_min_info_gain(self.min_info_gain)?;
            trees.push(config.fit(&projected_features, &projected_labels)?);
            features_by_tree.push(selected_features);
        }

        Ok(RandomForestRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("RandomForestRegressor"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            trees,
            features_by_tree,
            feature_count,
        })
    }
}

/// Fitted local random-forest regression model (equal-weight averaging).
#[derive(Clone, Debug, PartialEq)]
pub struct RandomForestRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    trees: Vec<DecisionTreeRegressionModel>,
    features_by_tree: Vec<Vec<usize>>,
    feature_count: usize,
}

impl RandomForestRegressionModel {
    pub fn trees(&self) -> &[DecisionTreeRegressionModel] {
        &self.trees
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

    /// Write in Spark 4.3.0's `RandomForestRegressionModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RandomForestError> {
        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "numTrees".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("bootstrap".to_string(), serde_json::Value::Bool(true));
        default_map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
        default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
        default_map.insert(
            "featureSubsetStrategy".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "impurity".to_string(),
            serde_json::Value::String("variance".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "leafCol".to_string(),
            serde_json::Value::String(String::new()),
        );
        default_map.insert("maxBins".to_string(), serde_json::json!(32_i64));
        default_map.insert("maxDepth".to_string(), serde_json::json!(5_i64));
        default_map.insert("maxMemoryInMB".to_string(), serde_json::json!(256_i64));
        default_map.insert("minInfoGain".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("minInstancesPerNode".to_string(), serde_json::json!(1_i64));
        default_map.insert(
            "minWeightFractionPerNode".to_string(),
            serde_json::json!(0.0_f64),
        );
        default_map.insert("numTrees".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        default_map.insert("subsamplingRate".to_string(), serde_json::json!(1.0_f64));
        let mut extra = serde_json::Map::new();
        extra.insert(
            "numFeatures".to_string(),
            serde_json::json!(self.feature_count as i64),
        );
        extra.insert(
            "numTrees".to_string(),
            serde_json::json!(self.trees.len() as i64),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.regression.RandomForestRegressionModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(RandomForestError::Persistence)?;
        let trees_rows: Vec<(i32, Vec<crate::decision_tree::SparkTreeNodeRow>)> = self
            .trees
            .iter()
            .enumerate()
            .map(|(index, tree)| {
                let feature_map = self
                    .features_by_tree
                    .get(index)
                    .map(|selected| selected.as_slice());
                (index as i32, tree.spark_flatten(feature_map))
            })
            .collect();
        crate::decision_tree::spark_write_forest_parquet(&root.join("data"), &trees_rows)
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
        let entries: Vec<crate::decision_tree::SparkTreeMetadataEntry> = self
            .trees
            .iter()
            .map(|tree| {
                (
                    tree.uid().to_string(),
                    "org.apache.spark.ml.regression.DecisionTreeRegressionModel",
                    "variance",
                    1.0,
                    self.features_col.clone(),
                    self.label_col.clone(),
                    self.prediction_col.clone(),
                )
            })
            .collect();
        crate::decision_tree::spark_write_trees_metadata(root, &entries)
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RandomForestError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.regression.RandomForestRegressionModel",
        )
        .map_err(RandomForestError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let grouped = crate::decision_tree::spark_read_forest_parquet(&root.join("data"))
            .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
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
        let mut trees = Vec::new();
        for (_, rows) in &grouped {
            let (tree_root, importances) =
                crate::decision_tree::spark_build_regression_tree(rows, num_features)
                    .map_err(|e| RandomForestError::Persistence(e.to_string()))?;
            trees.push(DecisionTreeRegressionModel::spark_from_nodes(
                tree_root,
                num_features,
                importances,
            ));
        }
        let features_by_tree = vec![(0..num_features).collect::<Vec<usize>>(); trees.len()];
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RandomForestRegressor")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            trees,
            features_by_tree,
            feature_count: num_features,
        })
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, RandomForestError> {
        self.validate(features)?;
        if self.trees.is_empty() {
            return Err(RandomForestError::Persistence(
                "random forest has no trees".to_string(),
            ));
        }
        let mut sum = 0.0;
        for (tree, selected) in self.trees.iter().zip(&self.features_by_tree) {
            let projected = project(features, selected);
            sum += tree.predict(&projected)?;
        }
        Ok(sum / self.trees.len() as f64)
    }

    pub fn feature_importances(&self) -> Vec<f64> {
        let mut totals = vec![0.0; self.feature_count];
        for (tree, selected) in self.trees.iter().zip(&self.features_by_tree) {
            for (slot, &feature) in selected.iter().enumerate() {
                if let Some(importance) = tree.feature_importances().get(slot) {
                    if feature < totals.len() {
                        totals[feature] += importance;
                    }
                }
            }
        }
        totals
    }

    fn validate(&self, features: &MlVector) -> Result<(), RandomForestError> {
        let actual = vector_size(features);
        if actual != self.feature_count {
            return Err(RandomForestError::PredictionDimensionMismatch {
                expected: self.feature_count,
                actual,
            });
        }
        if let Some(feature) = non_finite_feature(features) {
            return Err(RandomForestError::NonFinitePredictionFeature(feature));
        }
        Ok(())
    }
}
