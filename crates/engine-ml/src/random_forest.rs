//! Bounded local Spark-style random-forest classification.
//!
//! This composes the native local decision-tree core. To keep memory bounded,
//! rows are bootstrapped one tree at a time. Feature subsampling is performed
//! once per tree rather than once per node as Spark does, so the API is useful
//! locally but remains partial compatibility.

use crate::{
    DecisionTreeClassificationModel, DecisionTreeClassifier, DecisionTreeError,
    DecisionTreeImpurity, MlVector,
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

struct LocalRng(u64);

impl LocalRng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D049BB133111EB);
        value ^ (value >> 31)
    }
    fn index(&mut self, upper: usize) -> usize {
        (self.next_u64() % upper as u64) as usize
    }
}
