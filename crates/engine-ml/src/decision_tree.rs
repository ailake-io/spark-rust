//! Bounded local Spark-style decision-tree classification.
//!
//! The implementation supports continuous dense and sparse features and the
//! Gini/entropy criteria. It is an algorithm core only: Spark's DataFrame
//! estimator, categorical feature metadata, weight columns, distributed
//! histogram aggregation, pruning, and persistence are not implemented here.

use crate::MlVector;
use std::fmt;

/// Local row limit for decision-tree fitting.
pub const MAX_LOCAL_TREE_ROWS: usize = 100_000;
/// Local feature-by-row cell limit for fitting.
pub const MAX_LOCAL_TREE_CELLS: usize = 5_000_000;
/// Work limit for feature scans during split search.
pub const MAX_LOCAL_TREE_WORK: usize = 20_000_000;
/// Maximum number of nodes in the resulting local tree.
pub const MAX_LOCAL_TREE_NODES: usize = 100_000;
/// Maximum number of class slots allocated by the local model.
pub const MAX_LOCAL_TREE_CLASSES: usize = 1_024;

/// Classification impurity used for split gain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecisionTreeImpurity {
    Gini,
    Entropy,
}

/// Configuration for a local decision-tree classifier.
#[derive(Clone, Debug, PartialEq)]
pub struct DecisionTreeClassifier {
    max_depth: usize,
    max_bins: usize,
    min_instances_per_node: usize,
    min_info_gain: f64,
    impurity: DecisionTreeImpurity,
}

impl Default for DecisionTreeClassifier {
    fn default() -> Self {
        Self {
            max_depth: 5,
            max_bins: 32,
            min_instances_per_node: 1,
            min_info_gain: 0.0,
            impurity: DecisionTreeImpurity::Gini,
        }
    }
}

/// Errors from local decision-tree configuration, training, or prediction.
#[derive(Clone, Debug, PartialEq)]
pub enum DecisionTreeError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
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
    NonFiniteLabel {
        sample: usize,
        label: f64,
    },
    InvalidMaxDepth(usize),
    InvalidMaxBins(usize),
    InvalidMinInstancesPerNode,
    InvalidMinInfoGain(f64),
    NoClasses,
    ModelTaskMismatch,
    TooManyClasses(usize),
    LocalInputTooLarge,
    LocalWorkLimitExceeded,
    LocalNodeLimitExceeded,
    PredictionDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    NonFinitePredictionFeature(usize),
    NonFiniteRegressionResult,
    Persistence(String),
}

impl fmt::Display for DecisionTreeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "DecisionTreeClassifier requires at least one row"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "received {samples} feature rows but {labels} labels")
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
            Self::NonFiniteLabel { sample, label } => {
                write!(f, "label in training row {sample} is not finite: {label}")
            }
            Self::InvalidMaxDepth(value) => {
                write!(f, "maxDepth must be between 0 and 30, got {value}")
            }
            Self::InvalidMaxBins(value) => {
                write!(f, "maxBins must be between 2 and 65536, got {value}")
            }
            Self::InvalidMinInstancesPerNode => {
                write!(f, "minInstancesPerNode must be greater than zero")
            }
            Self::InvalidMinInfoGain(value) => {
                write!(
                    f,
                    "minInfoGain must be finite and non-negative, got {value}"
                )
            }
            Self::NoClasses => write!(f, "DecisionTreeClassifier received no label classes"),
            Self::ModelTaskMismatch => {
                write!(f, "decision-tree model node does not match its task")
            }
            Self::TooManyClasses(value) => write!(
                f,
                "DecisionTreeClassifier received {value} classes; local limit is {MAX_LOCAL_TREE_CLASSES}"
            ),
            Self::LocalInputTooLarge => write!(
                f,
                "local decision-tree input exceeds {MAX_LOCAL_TREE_ROWS} rows or {MAX_LOCAL_TREE_CELLS} feature cells"
            ),
            Self::LocalWorkLimitExceeded => write!(
                f,
                "local decision-tree training exceeded {MAX_LOCAL_TREE_WORK} feature-scan steps"
            ),
            Self::LocalNodeLimitExceeded => write!(
                f,
                "local decision-tree training exceeded {MAX_LOCAL_TREE_NODES} nodes"
            ),
            Self::PredictionDimensionMismatch { expected, actual } => write!(
                f,
                "prediction vector has {actual} dimensions, expected {expected}"
            ),
            Self::NonFinitePredictionFeature(feature) => {
                write!(f, "prediction feature {feature} is not finite")
            }
            Self::NonFiniteRegressionResult => {
                write!(
                    f,
                    "DecisionTreeRegressor produced a non-finite local result"
                )
            }
            Self::Persistence(detail) => {
                write!(f, "decision tree persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for DecisionTreeError {}

impl DecisionTreeClassifier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_depth(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if value > 30 {
            return Err(DecisionTreeError::InvalidMaxDepth(value));
        }
        self.max_depth = value;
        Ok(self)
    }

    pub fn with_max_bins(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if !(2..=65_536).contains(&value) {
            return Err(DecisionTreeError::InvalidMaxBins(value));
        }
        self.max_bins = value;
        Ok(self)
    }

    pub fn with_min_instances_per_node(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if value == 0 {
            return Err(DecisionTreeError::InvalidMinInstancesPerNode);
        }
        self.min_instances_per_node = value;
        Ok(self)
    }

    pub fn with_min_info_gain(mut self, value: f64) -> Result<Self, DecisionTreeError> {
        if !value.is_finite() || value < 0.0 {
            return Err(DecisionTreeError::InvalidMinInfoGain(value));
        }
        self.min_info_gain = value;
        Ok(self)
    }

    pub fn with_impurity(mut self, value: DecisionTreeImpurity) -> Self {
        self.impurity = value;
        self
    }

    pub fn max_depth(&self) -> usize {
        self.max_depth
    }

    pub fn max_bins(&self) -> usize {
        self.max_bins
    }

    pub fn min_instances_per_node(&self) -> usize {
        self.min_instances_per_node
    }

    pub fn min_info_gain(&self) -> f64 {
        self.min_info_gain
    }

    pub fn impurity(&self) -> DecisionTreeImpurity {
        self.impurity
    }

    /// Fit a local tree from numeric Spark ML vectors and finite numeric labels.
    ///
    /// Features are treated as continuous. Labels are returned in their
    /// original numeric form; ties select the smallest sorted label, matching
    /// Spark's deterministic majority-class choice for a leaf.
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<DecisionTreeClassificationModel, DecisionTreeError> {
        if features.is_empty() {
            return Err(DecisionTreeError::EmptyInput);
        }
        if labels.len() != features.len() {
            return Err(DecisionTreeError::LabelCountMismatch {
                samples: features.len(),
                labels: labels.len(),
            });
        }
        if features.len() > MAX_LOCAL_TREE_ROWS {
            return Err(DecisionTreeError::LocalInputTooLarge);
        }
        let feature_count = vector_size(&features[0]);
        if features
            .len()
            .checked_mul(feature_count)
            .filter(|cells| *cells <= MAX_LOCAL_TREE_CELLS)
            .is_none()
        {
            return Err(DecisionTreeError::LocalInputTooLarge);
        }

        for (sample, label) in labels.iter().copied().enumerate() {
            if !label.is_finite() {
                return Err(DecisionTreeError::NonFiniteLabel { sample, label });
            }
        }
        let mut class_labels = labels.to_vec();
        class_labels.sort_by(f64::total_cmp);
        class_labels.dedup_by(|left, right| left.total_cmp(right).is_eq());
        if class_labels.len() > MAX_LOCAL_TREE_CLASSES {
            return Err(DecisionTreeError::TooManyClasses(class_labels.len()));
        }

        for (sample, vector) in features.iter().enumerate() {
            let actual = vector_size(vector);
            if actual != feature_count {
                return Err(DecisionTreeError::DimensionMismatch {
                    sample,
                    expected: feature_count,
                    actual,
                });
            }
            for feature in 0..feature_count {
                let value = feature_value(vector, feature);
                if !value.is_finite() {
                    return Err(DecisionTreeError::NonFiniteFeature { sample, feature });
                }
            }
        }

        let label_indices = labels
            .iter()
            .map(|label| {
                class_labels
                    .binary_search_by(|candidate| candidate.total_cmp(label))
                    .expect("finite training label was included in sorted class labels")
            })
            .collect::<Vec<_>>();

        let mut builder = TreeBuilder {
            features,
            label_indices: &label_indices,
            class_labels: &class_labels,
            config: self,
            work: 0,
            node_count: 0,
            importances: vec![0.0; feature_count],
        };
        let rows = (0..features.len()).collect::<Vec<_>>();
        let root = builder.build_node(&rows, 0)?;
        let importance_total = builder.importances.iter().sum::<f64>();
        if importance_total > 0.0 {
            for importance in &mut builder.importances {
                *importance /= importance_total;
            }
        }
        let feature_importances = std::mem::take(&mut builder.importances);
        drop(builder);

        Ok(DecisionTreeClassificationModel {
            uid: crate::string_indexer::generate_ml_uid("DecisionTreeClassifier"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            root,
            feature_count,
            class_labels,
            feature_importances,
        })
    }
}

/// Configuration for a local squared-error decision-tree regressor.
#[derive(Clone, Debug, PartialEq)]
pub struct DecisionTreeRegressor {
    max_depth: usize,
    max_bins: usize,
    min_instances_per_node: usize,
    min_info_gain: f64,
}

impl Default for DecisionTreeRegressor {
    fn default() -> Self {
        Self {
            max_depth: 5,
            max_bins: 32,
            min_instances_per_node: 1,
            min_info_gain: 0.0,
        }
    }
}

impl DecisionTreeRegressor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_depth(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if value > 30 {
            return Err(DecisionTreeError::InvalidMaxDepth(value));
        }
        self.max_depth = value;
        Ok(self)
    }
    pub fn with_max_bins(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if !(2..=65_536).contains(&value) {
            return Err(DecisionTreeError::InvalidMaxBins(value));
        }
        self.max_bins = value;
        Ok(self)
    }
    pub fn with_min_instances_per_node(mut self, value: usize) -> Result<Self, DecisionTreeError> {
        if value == 0 {
            return Err(DecisionTreeError::InvalidMinInstancesPerNode);
        }
        self.min_instances_per_node = value;
        Ok(self)
    }
    pub fn with_min_info_gain(mut self, value: f64) -> Result<Self, DecisionTreeError> {
        if !value.is_finite() || value < 0.0 {
            return Err(DecisionTreeError::InvalidMinInfoGain(value));
        }
        self.min_info_gain = value;
        Ok(self)
    }
    pub fn max_depth(&self) -> usize {
        self.max_depth
    }
    pub fn max_bins(&self) -> usize {
        self.max_bins
    }
    pub fn min_instances_per_node(&self) -> usize {
        self.min_instances_per_node
    }
    pub fn min_info_gain(&self) -> f64 {
        self.min_info_gain
    }

    /// Fit a bounded local regression tree using variance reduction.
    /// Features are continuous; ties in split gain prefer the lower feature
    /// index and then lower threshold.
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
    ) -> Result<DecisionTreeRegressionModel, DecisionTreeError> {
        if features.is_empty() {
            return Err(DecisionTreeError::EmptyInput);
        }
        if labels.len() != features.len() {
            return Err(DecisionTreeError::LabelCountMismatch {
                samples: features.len(),
                labels: labels.len(),
            });
        }
        if features.len() > MAX_LOCAL_TREE_ROWS {
            return Err(DecisionTreeError::LocalInputTooLarge);
        }
        let feature_count = vector_size(&features[0]);
        if features
            .len()
            .checked_mul(feature_count)
            .filter(|cells| *cells <= MAX_LOCAL_TREE_CELLS)
            .is_none()
        {
            return Err(DecisionTreeError::LocalInputTooLarge);
        }
        for (sample, label) in labels.iter().copied().enumerate() {
            if !label.is_finite() {
                return Err(DecisionTreeError::NonFiniteLabel { sample, label });
            }
        }
        for (sample, vector) in features.iter().enumerate() {
            let actual = vector_size(vector);
            if actual != feature_count {
                return Err(DecisionTreeError::DimensionMismatch {
                    sample,
                    expected: feature_count,
                    actual,
                });
            }
            for feature in 0..feature_count {
                if !feature_value(vector, feature).is_finite() {
                    return Err(DecisionTreeError::NonFiniteFeature { sample, feature });
                }
            }
        }
        let mut builder = RegressionTreeBuilder {
            features,
            labels,
            config: self,
            work: 0,
            node_count: 0,
            training_cost: 0.0,
            importances: vec![0.0; feature_count],
        };
        let root = builder.build_node(&(0..features.len()).collect::<Vec<_>>(), 0)?;
        if !builder.training_cost.is_finite() {
            return Err(DecisionTreeError::NonFiniteRegressionResult);
        }
        let total = builder.importances.iter().sum::<f64>();
        if total > 0.0 {
            for importance in &mut builder.importances {
                *importance /= total;
            }
        }
        Ok(DecisionTreeRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("DecisionTreeRegressor"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            root,
            feature_count,
            feature_importances: builder.importances,
            training_cost: builder.training_cost,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TreeNode {
    Leaf {
        counts: Vec<usize>,
        probabilities: Vec<f64>,
    },
    RegressionLeaf {
        prediction: f64,
    },
    Split {
        feature: usize,
        threshold: f64,
        left: Box<TreeNode>,
        right: Box<TreeNode>,
    },
}

/// One row of Spark's tree-model parquet layout.
#[derive(Clone, Debug)]
pub(crate) struct SparkTreeNodeRow {
    pub id: i32,
    pub prediction: f64,
    pub impurity: f64,
    pub impurity_stats: Vec<f64>,
    pub raw_count: i64,
    pub gain: f64,
    pub left_child: i32,
    pub right_child: i32,
    pub feature_index: i32,
    pub threshold: f64,
    pub num_categories: i32,
}

fn gini_impurity(stats: &[f64]) -> f64 {
    let total: f64 = stats.iter().sum();
    if total <= 0.0 {
        return 0.0;
    }
    1.0 - stats
        .iter()
        .map(|count| {
            let p = count / total;
            p * p
        })
        .sum::<f64>()
}

fn variance_impurity(stats: &[f64]) -> f64 {
    if stats.len() < 3 || stats[0] <= 0.0 {
        return 0.0;
    }
    let (count, sum, sumsq) = (stats[0], stats[1], stats[2]);
    ((sumsq - sum * sum / count) / count).max(0.0)
}

fn argmax_label(stats: &[f64], class_labels: &[f64]) -> f64 {
    let mut best = 0_usize;
    for index in 1..stats.len() {
        if stats[index] > stats[best] {
            best = index;
        }
    }
    class_labels.get(best).copied().unwrap_or(best as f64)
}

/// Flatten a classification tree into Spark node rows (DFS pre-order ids).
/// Returns rows in arbitrary order; ids follow Spark's assignment order.
pub(crate) fn spark_flatten_classification_tree(
    root: &TreeNode,
    class_labels: &[f64],
) -> Vec<SparkTreeNodeRow> {
    fn visit(
        node: &TreeNode,
        class_labels: &[f64],
        next_id: &mut i32,
        rows: &mut Vec<SparkTreeNodeRow>,
    ) -> (i32, Vec<f64>, i64, f64) {
        let id = *next_id;
        *next_id += 1;
        match node {
            TreeNode::Leaf { counts, .. } => {
                let stats: Vec<f64> = counts.iter().map(|c| *c as f64).collect();
                let raw_count = stats.iter().sum::<f64>() as i64;
                let impurity = gini_impurity(&stats);
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction: argmax_label(&stats, class_labels),
                    impurity,
                    impurity_stats: stats.clone(),
                    raw_count,
                    gain: -1.0,
                    left_child: -1,
                    right_child: -1,
                    feature_index: -1,
                    threshold: 0.0,
                    num_categories: -1,
                });
                (id, stats, raw_count, impurity)
            }
            TreeNode::Split {
                feature,
                threshold,
                left,
                right,
            } => {
                let (left_id, left_stats, left_count, left_imp) =
                    visit(left, class_labels, next_id, rows);
                let (right_id, right_stats, right_count, right_imp) =
                    visit(right, class_labels, next_id, rows);
                let stats: Vec<f64> = left_stats
                    .iter()
                    .zip(right_stats.iter())
                    .map(|(a, b)| a + b)
                    .collect();
                let raw_count = left_count + right_count;
                let impurity = gini_impurity(&stats);
                let gain = if raw_count > 0 {
                    impurity
                        - (left_count as f64 * left_imp + right_count as f64 * right_imp)
                            / raw_count as f64
                } else {
                    0.0
                };
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction: argmax_label(&stats, class_labels),
                    impurity,
                    impurity_stats: stats.clone(),
                    raw_count,
                    gain,
                    left_child: left_id,
                    right_child: right_id,
                    feature_index: *feature as i32,
                    threshold: *threshold,
                    num_categories: -1,
                });
                (id, stats, raw_count, impurity)
            }
            TreeNode::RegressionLeaf { .. } => {
                // Task mismatch; emit an empty leaf (never produced by a
                // classification fit).
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction: 0.0,
                    impurity: 0.0,
                    impurity_stats: vec![0.0; class_labels.len()],
                    raw_count: 0,
                    gain: -1.0,
                    left_child: -1,
                    right_child: -1,
                    feature_index: -1,
                    threshold: 0.0,
                    num_categories: -1,
                });
                (id, vec![0.0; class_labels.len()], 0, 0.0)
            }
        }
    }
    let mut rows = Vec::new();
    let mut next_id = 0_i32;
    visit(root, class_labels, &mut next_id, &mut rows);
    rows
}

/// Flatten a regression tree into Spark node rows. Leaf impurity stats are
/// synthesized as `[1, prediction, prediction^2]` because the local model
/// does not retain per-leaf sufficient statistics.
pub(crate) fn spark_flatten_regression_tree(root: &TreeNode) -> Vec<SparkTreeNodeRow> {
    fn visit(
        node: &TreeNode,
        next_id: &mut i32,
        rows: &mut Vec<SparkTreeNodeRow>,
    ) -> (i32, Vec<f64>, i64, f64) {
        let id = *next_id;
        *next_id += 1;
        match node {
            TreeNode::RegressionLeaf { prediction } => {
                let stats = vec![1.0, *prediction, prediction * prediction];
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction: *prediction,
                    impurity: 0.0,
                    impurity_stats: stats.clone(),
                    raw_count: 1,
                    gain: -1.0,
                    left_child: -1,
                    right_child: -1,
                    feature_index: -1,
                    threshold: 0.0,
                    num_categories: -1,
                });
                (id, stats, 1, 0.0)
            }
            TreeNode::Split {
                feature,
                threshold,
                left,
                right,
            } => {
                let (left_id, left_stats, left_count, left_imp) = visit(left, next_id, rows);
                let (right_id, right_stats, right_count, right_imp) = visit(right, next_id, rows);
                let stats: Vec<f64> = left_stats
                    .iter()
                    .zip(right_stats.iter())
                    .map(|(a, b)| a + b)
                    .collect();
                let raw_count = left_count + right_count;
                let impurity = variance_impurity(&stats);
                let gain = if raw_count > 0 {
                    impurity
                        - (left_count as f64 * left_imp + right_count as f64 * right_imp)
                            / raw_count as f64
                } else {
                    0.0
                };
                let prediction = if stats[0] > 0.0 {
                    stats[1] / stats[0]
                } else {
                    0.0
                };
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction,
                    impurity,
                    impurity_stats: stats.clone(),
                    raw_count,
                    gain,
                    left_child: left_id,
                    right_child: right_id,
                    feature_index: *feature as i32,
                    threshold: *threshold,
                    num_categories: -1,
                });
                (id, stats, raw_count, impurity)
            }
            TreeNode::Leaf { .. } => {
                rows.push(SparkTreeNodeRow {
                    id,
                    prediction: 0.0,
                    impurity: 0.0,
                    impurity_stats: vec![0.0, 0.0, 0.0],
                    raw_count: 0,
                    gain: -1.0,
                    left_child: -1,
                    right_child: -1,
                    feature_index: -1,
                    threshold: 0.0,
                    num_categories: -1,
                });
                (id, vec![0.0, 0.0, 0.0], 0, 0.0)
            }
        }
    }
    let mut rows = Vec::new();
    let mut next_id = 0_i32;
    visit(root, &mut next_id, &mut rows);
    rows
}

/// Clone a tree remapping split features through `feature_map`
/// (used to store forest trees trained on projected feature subsets
/// with their original feature indices, as Spark does).
pub(crate) fn spark_remap_tree_features(root: &TreeNode, feature_map: &[usize]) -> TreeNode {
    match root {
        TreeNode::Split {
            feature,
            threshold,
            left,
            right,
        } => TreeNode::Split {
            feature: feature_map.get(*feature).copied().unwrap_or(*feature),
            threshold: *threshold,
            left: Box::new(spark_remap_tree_features(left, feature_map)),
            right: Box::new(spark_remap_tree_features(right, feature_map)),
        },
        other => other.clone(),
    }
}

fn spark_tree_importances(rows: &[SparkTreeNodeRow], num_features: usize) -> Vec<f64> {
    let mut importances = vec![0.0_f64; num_features];
    for row in rows {
        if row.feature_index >= 0 && (row.feature_index as usize) < num_features {
            importances[row.feature_index as usize] += row.gain.max(0.0) * row.raw_count as f64;
        }
    }
    let total: f64 = importances.iter().sum();
    if total > 0.0 {
        for importance in &mut importances {
            *importance /= total;
        }
    }
    importances
}

fn spark_build_tree(
    row: &SparkTreeNodeRow,
    by_id: &std::collections::HashMap<i32, &SparkTreeNodeRow>,
    classification: bool,
    depth: usize,
) -> Result<TreeNode, DecisionTreeError> {
    if depth > 10_000 {
        return Err(DecisionTreeError::Persistence(
            "tree exceeds maximum depth while loading".to_string(),
        ));
    }
    if row.feature_index < 0 {
        return if classification {
            let counts: Vec<usize> = row
                .impurity_stats
                .iter()
                .map(|value| value.round().max(0.0) as usize)
                .collect();
            let total: usize = counts.iter().sum();
            let probabilities = if total > 0 {
                counts.iter().map(|c| *c as f64 / total as f64).collect()
            } else {
                vec![0.0; counts.len()]
            };
            Ok(TreeNode::Leaf {
                counts,
                probabilities,
            })
        } else {
            Ok(TreeNode::RegressionLeaf {
                prediction: row.prediction,
            })
        };
    }
    if row.num_categories >= 0 {
        return Err(DecisionTreeError::Persistence(
            "categorical splits are not supported by the local tree core".to_string(),
        ));
    }
    let build_child = |child_id: i32| -> Result<TreeNode, DecisionTreeError> {
        let child = by_id.get(&child_id).ok_or_else(|| {
            DecisionTreeError::Persistence(format!("missing tree node {child_id}"))
        })?;
        spark_build_tree(child, by_id, classification, depth + 1)
    };
    Ok(TreeNode::Split {
        feature: row.feature_index as usize,
        threshold: row.threshold,
        left: Box::new(build_child(row.left_child)?),
        right: Box::new(build_child(row.right_child)?),
    })
}

pub(crate) fn spark_build_classification_tree(
    rows: &[SparkTreeNodeRow],
    num_features: usize,
    num_classes: usize,
) -> Result<(TreeNode, Vec<f64>), DecisionTreeError> {
    let by_id: std::collections::HashMap<i32, &SparkTreeNodeRow> =
        rows.iter().map(|row| (row.id, row)).collect();
    let root_row = by_id.get(&0).ok_or_else(|| {
        DecisionTreeError::Persistence("tree has no root node (id 0)".to_string())
    })?;
    if root_row.impurity_stats.len() != num_classes && !root_row.impurity_stats.is_empty() {
        // Tolerate a numClasses mismatch only when stats are absent.
        if root_row.impurity_stats.len() != num_classes {
            return Err(DecisionTreeError::Persistence(format!(
                "numClasses={num_classes} does not match leaf stats length {}",
                root_row.impurity_stats.len()
            )));
        }
    }
    let root = spark_build_tree(root_row, &by_id, true, 0)?;
    Ok((root, spark_tree_importances(rows, num_features)))
}

pub(crate) fn spark_build_regression_tree(
    rows: &[SparkTreeNodeRow],
    num_features: usize,
) -> Result<(TreeNode, Vec<f64>), DecisionTreeError> {
    let by_id: std::collections::HashMap<i32, &SparkTreeNodeRow> =
        rows.iter().map(|row| (row.id, row)).collect();
    let root_row = by_id.get(&0).ok_or_else(|| {
        DecisionTreeError::Persistence("tree has no root node (id 0)".to_string())
    })?;
    let root = spark_build_tree(root_row, &by_id, false, 0)?;
    Ok((root, spark_tree_importances(rows, num_features)))
}

fn spark_tree_node_fields() -> Vec<arrow::datatypes::Field> {
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    vec![
        Field::new("id", DataType::Int32, false),
        Field::new("prediction", DataType::Float64, false),
        Field::new("impurity", DataType::Float64, false),
        Field::new(
            "impurityStats",
            DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
            true,
        ),
        Field::new("rawCount", DataType::Int64, false),
        Field::new("gain", DataType::Float64, false),
        Field::new("leftChild", DataType::Int32, false),
        Field::new("rightChild", DataType::Int32, false),
        Field::new(
            "split",
            DataType::Struct(
                vec![
                    Field::new("featureIndex", DataType::Int32, false),
                    Field::new(
                        "leftCategoriesOrThreshold",
                        DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
                        true,
                    ),
                    Field::new("numCategories", DataType::Int32, false),
                ]
                .into(),
            ),
            true,
        ),
    ]
}

fn spark_tree_node_row_metadata() -> serde_json::Value {
    serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "prediction", "type": "double", "nullable": false, "metadata": {}},
            {"name": "impurity", "type": "double", "nullable": false, "metadata": {}},
            {"name": "impurityStats", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
            {"name": "rawCount", "type": "long", "nullable": false, "metadata": {}},
            {"name": "gain", "type": "double", "nullable": false, "metadata": {}},
            {"name": "leftChild", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "rightChild", "type": "integer", "nullable": false, "metadata": {}},
            {
                "name": "split",
                "type": {
                    "type": "struct",
                    "fields": [
                        {"name": "featureIndex", "type": "integer", "nullable": false, "metadata": {}},
                        {"name": "leftCategoriesOrThreshold", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                        {"name": "numCategories", "type": "integer", "nullable": false, "metadata": {}}
                    ]
                },
                "nullable": true,
                "metadata": {}
            }
        ]
    })
}

fn spark_multi_f64_list(rows: &[Vec<f64>]) -> arrow::array::ListArray {
    use arrow::array::{ArrayRef, Float64Array, ListArray};
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    let mut flat: Vec<f64> = Vec::new();
    let mut offsets: Vec<i32> = vec![0];
    for row in rows {
        flat.extend_from_slice(row);
        offsets.push(flat.len() as i32);
    }
    let count = offsets.len();
    ListArray::new(
        Arc::new(Field::new("element", DataType::Float64, false)),
        OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, count)),
        Arc::new(Float64Array::from(flat)) as ArrayRef,
        None,
    )
}

fn spark_tree_nodes_struct_array(rows: &[SparkTreeNodeRow]) -> arrow::array::StructArray {
    use arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, StructArray};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    let stats_rows: Vec<Vec<f64>> = rows.iter().map(|r| r.impurity_stats.clone()).collect();
    let thresholds: Vec<Vec<f64>> = rows
        .iter()
        .map(|r| {
            if r.feature_index >= 0 {
                vec![r.threshold]
            } else {
                Vec::new()
            }
        })
        .collect();
    let split_fields: Vec<Field> = vec![
        Field::new("featureIndex", DataType::Int32, false),
        Field::new(
            "leftCategoriesOrThreshold",
            DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
            true,
        ),
        Field::new("numCategories", DataType::Int32, false),
    ];
    let split_array = StructArray::new(
        split_fields.clone().into(),
        vec![
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.feature_index).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(spark_multi_f64_list(&thresholds)) as ArrayRef,
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.num_categories).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
        None,
    );
    StructArray::new(
        spark_tree_node_fields().into(),
        vec![
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.id).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.prediction).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.impurity).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(spark_multi_f64_list(&stats_rows)) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.raw_count).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.gain).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.left_child).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.right_child).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(split_array) as ArrayRef,
        ],
        None,
    )
}

fn spark_write_nodes_parquet(
    data_dir: &std::path::Path,
    rows: &[SparkTreeNodeRow],
) -> Result<(), DecisionTreeError> {
    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;
    std::fs::create_dir_all(data_dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("create data dir: {e}")))?;
    let fields = spark_tree_node_fields();
    let row_metadata = spark_tree_node_row_metadata();
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let schema = Schema::new_with_metadata(fields, schema_metadata);
    let array = spark_tree_nodes_struct_array(rows);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        (0..array.columns().len())
            .map(|i| array.column(i).clone())
            .collect::<Vec<_>>(),
    )
    .map_err(|e| DecisionTreeError::Persistence(format!("build data batch: {e}")))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| DecisionTreeError::Persistence(format!("create data file: {e}")))?;
    let writer_properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.version".to_string(),
                Some("4.3.0".to_string()),
            ),
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.sql.parquet.row.metadata".to_string(),
                Some(row_metadata.to_string()),
            ),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
        .map_err(|e| DecisionTreeError::Persistence(format!("create parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| DecisionTreeError::Persistence(format!("write parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| DecisionTreeError::Persistence(format!("close parquet writer: {e}")))?;
    std::fs::write(data_dir.join("_SUCCESS"), [])
        .map_err(|e| DecisionTreeError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

pub(crate) fn spark_read_nodes_parquet(
    data_dir: &std::path::Path,
) -> Result<Vec<SparkTreeNodeRow>, DecisionTreeError> {
    use arrow::array::{Array, Float64Array, Int32Array, Int64Array, ListArray, StructArray};
    let mut files: Vec<_> = std::fs::read_dir(data_dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("read data dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(DecisionTreeError::Persistence(
            "no data part file found".to_string(),
        ));
    }
    let mut out: Vec<SparkTreeNodeRow> = Vec::new();
    for data_path in &files {
        let file = std::fs::File::open(data_path)
            .map_err(|e| DecisionTreeError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| DecisionTreeError::Persistence(format!("open parquet: {e}")))?;
        for batch in reader
            .build()
            .map_err(|e| DecisionTreeError::Persistence(format!("build parquet reader: {e}")))?
        {
            let batch =
                batch.map_err(|e| DecisionTreeError::Persistence(format!("read parquet: {e}")))?;
            let col = |name: &str| -> Result<arrow::array::ArrayRef, DecisionTreeError> {
                let index = batch.schema().index_of(name).map_err(|e| {
                    DecisionTreeError::Persistence(format!("missing {name} column: {e}"))
                })?;
                Ok(batch.column(index).clone())
            };
            let int_col = |name: &str| -> Result<Vec<i32>, DecisionTreeError> {
                let array = col(name)?;
                Ok(array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| DecisionTreeError::Persistence(format!("{name} is not Int32")))?
                    .values()
                    .to_vec())
            };
            let long_col = |name: &str| -> Result<Vec<i64>, DecisionTreeError> {
                let array = col(name)?;
                Ok(array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DecisionTreeError::Persistence(format!("{name} is not Int64")))?
                    .values()
                    .to_vec())
            };
            let double_col = |name: &str| -> Result<Vec<f64>, DecisionTreeError> {
                let array = col(name)?;
                Ok(array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        DecisionTreeError::Persistence(format!("{name} is not Float64"))
                    })?
                    .values()
                    .to_vec())
            };
            let ids = int_col("id")?;
            let predictions = double_col("prediction")?;
            let impurities = double_col("impurity")?;
            let gains = double_col("gain")?;
            let raw_counts = long_col("rawCount")?;
            let left_children = int_col("leftChild")?;
            let right_children = int_col("rightChild")?;
            let stats_array = col("impurityStats")?;
            let stats_list = stats_array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("impurityStats is not a list".to_string())
                })?;
            let split_array = col("split")?;
            let split_struct = split_array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("split is not a struct".to_string())
                })?;
            let feature_indices = split_struct
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("split.featureIndex is not Int32".to_string())
                })?
                .values()
                .to_vec();
            let thresholds_list = split_struct
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence(
                        "split.leftCategoriesOrThreshold is not a list".to_string(),
                    )
                })?;
            let num_categories = split_struct
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("split.numCategories is not Int32".to_string())
                })?
                .values()
                .to_vec();
            for row in 0..batch.num_rows() {
                let stats_values = stats_list.value(row);
                let impurity_stats = stats_values
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        DecisionTreeError::Persistence(
                            "impurityStats entries are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .to_vec();
                let threshold_values = thresholds_list.value(row);
                let threshold = threshold_values
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        DecisionTreeError::Persistence(
                            "split thresholds are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .first()
                    .copied()
                    .unwrap_or(0.0);
                out.push(SparkTreeNodeRow {
                    id: ids[row],
                    prediction: predictions[row],
                    impurity: impurities[row],
                    impurity_stats,
                    raw_count: raw_counts[row],
                    gain: gains[row],
                    left_child: left_children[row],
                    right_child: right_children[row],
                    feature_index: feature_indices[row],
                    threshold,
                    num_categories: num_categories[row],
                });
            }
        }
    }
    Ok(out)
}

pub(crate) fn spark_write_forest_parquet(
    data_dir: &std::path::Path,
    trees: &[(i32, Vec<SparkTreeNodeRow>)],
) -> Result<(), DecisionTreeError> {
    use arrow::array::{ArrayRef, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;
    std::fs::create_dir_all(data_dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("create data dir: {e}")))?;
    let mut all_rows: Vec<SparkTreeNodeRow> = Vec::new();
    let mut tree_ids: Vec<i32> = Vec::new();
    for (tree_id, rows) in trees {
        for row in rows {
            tree_ids.push(*tree_id);
            all_rows.push(row.clone());
        }
    }
    let node_fields = spark_tree_node_fields();
    let fields = vec![
        Field::new("treeID", DataType::Int32, false),
        Field::new(
            "nodeData",
            DataType::Struct(node_fields.clone().into()),
            true,
        ),
    ];
    let row_metadata = {
        let node_meta = spark_tree_node_row_metadata();
        serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "treeID", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "nodeData", "type": node_meta, "nullable": true, "metadata": {}}
            ]
        })
    };
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let schema = Schema::new_with_metadata(fields, schema_metadata);
    let nodes_array = spark_tree_nodes_struct_array(&all_rows);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Int32Array::from(tree_ids)) as ArrayRef,
            Arc::new(nodes_array) as ArrayRef,
        ],
    )
    .map_err(|e| DecisionTreeError::Persistence(format!("build data batch: {e}")))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| DecisionTreeError::Persistence(format!("create data file: {e}")))?;
    let writer_properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.version".to_string(),
                Some("4.3.0".to_string()),
            ),
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.sql.parquet.row.metadata".to_string(),
                Some(row_metadata.to_string()),
            ),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
        .map_err(|e| DecisionTreeError::Persistence(format!("create parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| DecisionTreeError::Persistence(format!("write parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| DecisionTreeError::Persistence(format!("close parquet writer: {e}")))?;
    std::fs::write(data_dir.join("_SUCCESS"), [])
        .map_err(|e| DecisionTreeError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

pub(crate) fn spark_read_forest_parquet(
    data_dir: &std::path::Path,
) -> Result<std::collections::BTreeMap<i32, Vec<SparkTreeNodeRow>>, DecisionTreeError> {
    use arrow::array::{Array, Float64Array, Int32Array, Int64Array, ListArray, StructArray};
    let mut files: Vec<_> = std::fs::read_dir(data_dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("read data dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(DecisionTreeError::Persistence(
            "no data part file found".to_string(),
        ));
    }
    let mut out: std::collections::BTreeMap<i32, Vec<SparkTreeNodeRow>> =
        std::collections::BTreeMap::new();
    for data_path in &files {
        let file = std::fs::File::open(data_path)
            .map_err(|e| DecisionTreeError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| DecisionTreeError::Persistence(format!("open parquet: {e}")))?;
        for batch in reader
            .build()
            .map_err(|e| DecisionTreeError::Persistence(format!("build parquet reader: {e}")))?
        {
            let batch =
                batch.map_err(|e| DecisionTreeError::Persistence(format!("read parquet: {e}")))?;
            let col = |name: &str| -> Result<arrow::array::ArrayRef, DecisionTreeError> {
                let index = batch.schema().index_of(name).map_err(|e| {
                    DecisionTreeError::Persistence(format!("missing {name} column: {e}"))
                })?;
                Ok(batch.column(index).clone())
            };
            let tree_ids = col("treeID")?;
            let tree_ids = tree_ids
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DecisionTreeError::Persistence("treeID is not Int32".to_string()))?
                .values()
                .to_vec();
            let nodes_array = col("nodeData")?;
            let nodes = nodes_array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("nodeData is not a struct".to_string())
                })?;
            let node_col = |index: usize| -> Result<arrow::array::ArrayRef, DecisionTreeError> {
                Ok(nodes.column(index).clone())
            };
            let ids = node_col(0)?;
            let ids = ids
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DecisionTreeError::Persistence("node id is not Int32".to_string()))?
                .values()
                .to_vec();
            let predictions = node_col(1)?;
            let predictions = predictions
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node prediction is not Float64".to_string())
                })?
                .values()
                .to_vec();
            let impurities = node_col(2)?;
            let impurities = impurities
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node impurity is not Float64".to_string())
                })?
                .values()
                .to_vec();
            let stats_list = node_col(3)?;
            let stats_list = stats_list
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node impurityStats is not a list".to_string())
                })?;
            let raw_counts = node_col(4)?;
            let raw_counts = raw_counts
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node rawCount is not Int64".to_string())
                })?
                .values()
                .to_vec();
            let gains = node_col(5)?;
            let gains = gains
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node gain is not Float64".to_string())
                })?
                .values()
                .to_vec();
            let left_children = node_col(6)?;
            let left_children = left_children
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node leftChild is not Int32".to_string())
                })?
                .values()
                .to_vec();
            let right_children = node_col(7)?;
            let right_children = right_children
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node rightChild is not Int32".to_string())
                })?
                .values()
                .to_vec();
            let split_array = node_col(8)?;
            let split_struct = split_array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("node split is not a struct".to_string())
                })?
                .clone();
            let feature_indices = split_struct
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("split.featureIndex is not Int32".to_string())
                })?
                .values()
                .to_vec();
            let thresholds_list = split_struct
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence(
                        "split.leftCategoriesOrThreshold is not a list".to_string(),
                    )
                })?;
            let num_categories = split_struct
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    DecisionTreeError::Persistence("split.numCategories is not Int32".to_string())
                })?
                .values()
                .to_vec();
            for row in 0..batch.num_rows() {
                let stats_values = stats_list.value(row);
                let impurity_stats = stats_values
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        DecisionTreeError::Persistence(
                            "impurityStats entries are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .to_vec();
                let threshold_values = thresholds_list.value(row);
                let threshold = threshold_values
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        DecisionTreeError::Persistence(
                            "split thresholds are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .first()
                    .copied()
                    .unwrap_or(0.0);
                out.entry(tree_ids[row])
                    .or_default()
                    .push(SparkTreeNodeRow {
                        id: ids[row],
                        prediction: predictions[row],
                        impurity: impurities[row],
                        impurity_stats,
                        raw_count: raw_counts[row],
                        gain: gains[row],
                        left_child: left_children[row],
                        right_child: right_children[row],
                        feature_index: feature_indices[row],
                        threshold,
                        num_categories: num_categories[row],
                    });
            }
        }
    }
    Ok(out)
}

/// One `treesMetadata` entry: (tree uid, tree model class, impurity, weight, columns).
pub(crate) type SparkTreeMetadataEntry = (
    String,
    &'static str,
    &'static str,
    f64,
    String,
    String,
    String,
);

/// Write the `treesMetadata` parquet (`_1` index, `_2` tree metadata
/// JSON, `_3` tree weight) that Spark's forest/GBT loaders require.
pub(crate) fn spark_write_trees_metadata(
    root: &std::path::Path,
    entries: &[SparkTreeMetadataEntry],
) -> Result<(), DecisionTreeError> {
    use arrow::array::{ArrayRef, Float64Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    let trees_meta_dir = root.join("treesMetadata");
    std::fs::create_dir_all(&trees_meta_dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("create treesMetadata dir: {e}")))?;
    let timestamp_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let mut indices: Vec<i32> = Vec::new();
    let mut metadatas: Vec<String> = Vec::new();
    let mut weights: Vec<f64> = Vec::new();
    for (index, (uid, class, impurity, weight, features_col, label_col, prediction_col)) in
        entries.iter().enumerate()
    {
        indices.push(index as i32);
        weights.push(*weight);
        let mut tree_param_map = serde_json::Map::new();
        tree_param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(features_col.clone()),
        );
        tree_param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(label_col.clone()),
        );
        tree_param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(prediction_col.clone()),
        );
        let mut tree_default_map = serde_json::Map::new();
        tree_default_map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
        tree_default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
        tree_default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        tree_default_map.insert(
            "impurity".to_string(),
            serde_json::Value::String((*impurity).to_string()),
        );
        tree_default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        tree_default_map.insert(
            "leafCol".to_string(),
            serde_json::Value::String(String::new()),
        );
        tree_default_map.insert("maxBins".to_string(), serde_json::json!(32_i64));
        tree_default_map.insert("maxDepth".to_string(), serde_json::json!(5_i64));
        tree_default_map.insert("maxMemoryInMB".to_string(), serde_json::json!(256_i64));
        tree_default_map.insert("minInfoGain".to_string(), serde_json::json!(0.0_f64));
        tree_default_map.insert("minInstancesPerNode".to_string(), serde_json::json!(1_i64));
        tree_default_map.insert(
            "minWeightFractionPerNode".to_string(),
            serde_json::json!(0.0_f64),
        );
        tree_default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        // Classification trees carry probability/rawPrediction params;
        // regression trees must not (Spark's reader rejects unknown params).
        if class.contains("Classification") {
            tree_default_map.insert(
                "probabilityCol".to_string(),
                serde_json::Value::String("probability".to_string()),
            );
            tree_default_map.insert(
                "rawPredictionCol".to_string(),
                serde_json::Value::String("rawPrediction".to_string()),
            );
            tree_default_map.insert("pruneTree".to_string(), serde_json::Value::Bool(true));
        }
        tree_default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        let tree_metadata = serde_json::json!({
            "class": class,
            "timestamp": timestamp_millis,
            "sparkVersion": "4.3.0",
            "uid": uid,
            "paramMap": tree_param_map,
            "defaultParamMap": tree_default_map,
        });
        metadatas.push(tree_metadata.to_string());
    }
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "_1", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "_2", "type": "string", "nullable": true, "metadata": {}},
            {"name": "_3", "type": "double", "nullable": false, "metadata": {}}
        ]
    });
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let schema = Schema::new_with_metadata(
        vec![
            Field::new("_1", DataType::Int32, false),
            Field::new("_2", DataType::Utf8, true),
            Field::new("_3", DataType::Float64, false),
        ],
        schema_metadata,
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Int32Array::from(indices)) as ArrayRef,
            Arc::new(StringArray::from(metadatas)) as ArrayRef,
            Arc::new(Float64Array::from(weights)) as ArrayRef,
        ],
    )
    .map_err(|e| DecisionTreeError::Persistence(format!("build treesMetadata batch: {e}")))?;
    let data_path =
        trees_meta_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| DecisionTreeError::Persistence(format!("create treesMetadata file: {e}")))?;
    let writer_properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.version".to_string(),
                Some("4.3.0".to_string()),
            ),
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.sql.parquet.row.metadata".to_string(),
                Some(row_metadata.to_string()),
            ),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
        .map_err(|e| DecisionTreeError::Persistence(format!("create treesMetadata writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| DecisionTreeError::Persistence(format!("write treesMetadata: {e}")))?;
    writer
        .close()
        .map_err(|e| DecisionTreeError::Persistence(format!("close treesMetadata writer: {e}")))?;
    std::fs::write(trees_meta_dir.join("_SUCCESS"), []).map_err(|e| {
        DecisionTreeError::Persistence(format!("write treesMetadata _SUCCESS: {e}"))
    })?;
    Ok(())
}

/// Read per-tree weights (`_1` index, `_3` weight) from `treesMetadata`.
pub(crate) fn spark_read_trees_weights(
    root: &std::path::Path,
) -> Result<Vec<(i32, f64)>, DecisionTreeError> {
    use arrow::array::{Array, Float64Array, Int32Array};
    let dir = root.join("treesMetadata");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .map_err(|e| DecisionTreeError::Persistence(format!("read treesMetadata dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    let mut out = Vec::new();
    for path in &files {
        let file = std::fs::File::open(path)
            .map_err(|e| DecisionTreeError::Persistence(format!("open treesMetadata: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| {
            DecisionTreeError::Persistence(format!("open treesMetadata parquet: {e}"))
        })?;
        for batch in reader.build().map_err(|e| {
            DecisionTreeError::Persistence(format!("build treesMetadata reader: {e}"))
        })? {
            let batch = batch
                .map_err(|e| DecisionTreeError::Persistence(format!("read treesMetadata: {e}")))?;
            let idx = batch
                .schema()
                .index_of("_1")
                .map_err(|e| DecisionTreeError::Persistence(format!("missing _1 column: {e}")))?;
            let indices = batch
                .column(idx)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DecisionTreeError::Persistence("_1 is not Int32".to_string()))?
                .values()
                .to_vec();
            let widx = batch
                .schema()
                .index_of("_3")
                .map_err(|e| DecisionTreeError::Persistence(format!("missing _3 column: {e}")))?;
            let weights = batch
                .column(widx)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| DecisionTreeError::Persistence("_3 is not Float64".to_string()))?
                .values()
                .to_vec();
            out.extend(indices.into_iter().zip(weights));
        }
    }
    out.sort_by_key(|(index, _)| *index);
    Ok(out)
}

/// Fitted local decision-tree classification model.
#[derive(Clone, Debug, PartialEq)]
pub struct DecisionTreeClassificationModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    root: TreeNode,
    feature_count: usize,
    class_labels: Vec<f64>,
    feature_importances: Vec<f64>,
}

impl DecisionTreeClassificationModel {
    pub fn num_features(&self) -> usize {
        self.feature_count
    }

    pub fn num_classes(&self) -> usize {
        self.class_labels.len()
    }

    pub fn class_labels(&self) -> &[f64] {
        &self.class_labels
    }

    pub fn feature_importances(&self) -> &[f64] {
        &self.feature_importances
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

    /// Build a classification model from a loaded Spark tree (used by
    /// forest loading, where individual trees carry no Spark uid).
    pub(crate) fn spark_from_nodes(
        root: TreeNode,
        feature_count: usize,
        class_labels: Vec<f64>,
        feature_importances: Vec<f64>,
    ) -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("DecisionTreeClassifier"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            root,
            feature_count,
            class_labels,
            feature_importances,
        }
    }

    /// Flatten this tree to Spark node rows, optionally remapping split
    /// features through `feature_map` (forest projected subsets).
    pub(crate) fn spark_flatten(&self, feature_map: Option<&[usize]>) -> Vec<SparkTreeNodeRow> {
        match feature_map {
            Some(map) => {
                let remapped = spark_remap_tree_features(&self.root, map);
                spark_flatten_classification_tree(&remapped, &self.class_labels)
            }
            None => spark_flatten_classification_tree(&self.root, &self.class_labels),
        }
    }

    /// Write in Spark 4.3.0's `DecisionTreeClassificationModel` layout:
    /// node rows in the data parquet plus `numFeatures`/`numClasses`
    /// extra metadata fields.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), DecisionTreeError> {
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
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
        default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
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
        let mut extra = serde_json::Map::new();
        extra.insert(
            "numFeatures".to_string(),
            serde_json::json!(self.feature_count as i64),
        );
        extra.insert(
            "numClasses".to_string(),
            serde_json::json!(self.class_labels.len() as i64),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.classification.DecisionTreeClassificationModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(DecisionTreeError::Persistence)?;
        let rows = spark_flatten_classification_tree(&self.root, &self.class_labels);
        spark_write_nodes_parquet(&root.join("data"), &rows)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Class
    /// labels are reconstructed as `0..numClasses` (Spark requires
    /// consecutive labels); categorical splits are rejected.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, DecisionTreeError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.classification.DecisionTreeClassificationModel",
        )
        .map_err(DecisionTreeError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let rows = spark_read_nodes_parquet(&root.join("data"))?;
        let num_classes = raw
            .get("numClasses")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or_else(|| rows.first().map(|r| r.impurity_stats.len()).unwrap_or(0));
        let max_feature = rows
            .iter()
            .map(|r| r.feature_index.max(-1) as i64)
            .max()
            .unwrap_or(-1);
        let num_features = raw
            .get("numFeatures")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or((max_feature + 1).max(1) as usize);
        let (root_node, importances) =
            spark_build_classification_tree(&rows, num_features, num_classes)?;
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("DecisionTreeClassifier")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            root: root_node,
            feature_count: num_features,
            class_labels: (0..num_classes).map(|v| v as f64).collect(),
            feature_importances: importances,
        })
    }

    /// Return the most likely original numeric label.
    pub fn predict(&self, features: &MlVector) -> Result<f64, DecisionTreeError> {
        let probabilities = self.predict_probabilities(features)?;
        let best = probabilities
            .iter()
            .enumerate()
            .max_by(|(left_index, left), (right_index, right)| {
                (*left)
                    .total_cmp(*right)
                    // max_by chooses the later item on equality; invert the
                    // index tie-break so the lower sorted label wins.
                    .then_with(|| right_index.cmp(left_index))
            })
            .map(|(index, _)| index)
            .ok_or(DecisionTreeError::NoClasses)?;
        Ok(self.class_labels[best])
    }

    /// Return leaf class probabilities in [`class_labels`](Self::class_labels) order.
    pub fn predict_probabilities(
        &self,
        features: &MlVector,
    ) -> Result<Vec<f64>, DecisionTreeError> {
        let actual = vector_size(features);
        if actual != self.feature_count {
            return Err(DecisionTreeError::PredictionDimensionMismatch {
                expected: self.feature_count,
                actual,
            });
        }
        for feature in 0..self.feature_count {
            if !feature_value(features, feature).is_finite() {
                return Err(DecisionTreeError::NonFinitePredictionFeature(feature));
            }
        }
        let mut node = &self.root;
        loop {
            match node {
                TreeNode::Leaf { probabilities, .. } => return Ok(probabilities.clone()),
                TreeNode::RegressionLeaf { .. } => {
                    return Err(DecisionTreeError::ModelTaskMismatch);
                }
                TreeNode::Split {
                    feature,
                    threshold,
                    left,
                    right,
                } => {
                    node = if feature_value(features, *feature) <= *threshold {
                        left
                    } else {
                        right
                    };
                }
            }
        }
    }

    /// Return per-class leaf counts, matching Spark `predictRaw` statistics.
    pub fn predict_raw(&self, features: &MlVector) -> Result<Vec<f64>, DecisionTreeError> {
        let actual = vector_size(features);
        if actual != self.feature_count {
            return Err(DecisionTreeError::PredictionDimensionMismatch {
                expected: self.feature_count,
                actual,
            });
        }
        for feature in 0..self.feature_count {
            if !feature_value(features, feature).is_finite() {
                return Err(DecisionTreeError::NonFinitePredictionFeature(feature));
            }
        }
        let mut node = &self.root;
        loop {
            match node {
                TreeNode::Leaf { counts, .. } => {
                    return Ok(counts.iter().map(|&count| count as f64).collect());
                }
                TreeNode::RegressionLeaf { .. } => {
                    return Err(DecisionTreeError::ModelTaskMismatch);
                }
                TreeNode::Split {
                    feature,
                    threshold,
                    left,
                    right,
                } => {
                    node = if feature_value(features, *feature) <= *threshold {
                        left
                    } else {
                        right
                    };
                }
            }
        }
    }

    pub fn depth(&self) -> usize {
        node_depth(&self.root)
    }

    pub fn num_nodes(&self) -> usize {
        node_count(&self.root)
    }
}

/// Fitted local squared-error decision-tree regression model.
#[derive(Clone, Debug, PartialEq)]
pub struct DecisionTreeRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    root: TreeNode,
    feature_count: usize,
    feature_importances: Vec<f64>,
    training_cost: f64,
}

impl DecisionTreeRegressionModel {
    pub fn num_features(&self) -> usize {
        self.feature_count
    }
    pub fn feature_importances(&self) -> &[f64] {
        &self.feature_importances
    }
    pub fn training_cost(&self) -> f64 {
        self.training_cost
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

    /// Build a regression model from a loaded Spark tree (forest loading).
    pub(crate) fn spark_from_nodes(
        root: TreeNode,
        feature_count: usize,
        feature_importances: Vec<f64>,
    ) -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("DecisionTreeRegressor"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            root,
            feature_count,
            feature_importances,
            training_cost: 0.0,
        }
    }

    /// Flatten this tree to Spark node rows, optionally remapping split
    /// features through `feature_map` (forest projected subsets).
    pub(crate) fn spark_flatten(&self, feature_map: Option<&[usize]>) -> Vec<SparkTreeNodeRow> {
        match feature_map {
            Some(map) => {
                let remapped = spark_remap_tree_features(&self.root, map);
                spark_flatten_regression_tree(&remapped)
            }
            None => spark_flatten_regression_tree(&self.root),
        }
    }

    /// Write in Spark 4.3.0's `DecisionTreeRegressionModel` layout.
    /// Leaf impurity stats are synthesized from leaf predictions (the
    /// local model does not retain per-leaf sufficient statistics);
    /// training cost is not persisted by Spark and loads as 0.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), DecisionTreeError> {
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
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("cacheNodeIds".to_string(), serde_json::Value::Bool(false));
        default_map.insert("checkpointInterval".to_string(), serde_json::json!(10_i64));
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
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(0_i64));
        let mut extra = serde_json::Map::new();
        extra.insert(
            "numFeatures".to_string(),
            serde_json::json!(self.feature_count as i64),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.regression.DecisionTreeRegressionModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(DecisionTreeError::Persistence)?;
        let rows = spark_flatten_regression_tree(&self.root);
        spark_write_nodes_parquet(&root.join("data"), &rows)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, DecisionTreeError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.regression.DecisionTreeRegressionModel",
        )
        .map_err(DecisionTreeError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let rows = spark_read_nodes_parquet(&root.join("data"))?;
        let max_feature = rows
            .iter()
            .map(|r| r.feature_index.max(-1) as i64)
            .max()
            .unwrap_or(-1);
        let num_features = raw
            .get("numFeatures")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .filter(|v| *v > 0)
            .unwrap_or((max_feature + 1).max(1) as usize);
        let (root_node, importances) = spark_build_regression_tree(&rows, num_features)?;
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("DecisionTreeRegressor")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            root: root_node,
            feature_count: num_features,
            feature_importances: importances,
            training_cost: 0.0,
        })
    }

    pub fn depth(&self) -> usize {
        node_depth(&self.root)
    }
    pub fn num_nodes(&self) -> usize {
        node_count(&self.root)
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, DecisionTreeError> {
        let actual = vector_size(features);
        if actual != self.feature_count {
            return Err(DecisionTreeError::PredictionDimensionMismatch {
                expected: self.feature_count,
                actual,
            });
        }
        for feature in 0..self.feature_count {
            if !feature_value(features, feature).is_finite() {
                return Err(DecisionTreeError::NonFinitePredictionFeature(feature));
            }
        }
        let mut node = &self.root;
        loop {
            match node {
                TreeNode::RegressionLeaf { prediction } => return Ok(*prediction),
                TreeNode::Leaf { .. } => return Err(DecisionTreeError::ModelTaskMismatch),
                TreeNode::Split {
                    feature,
                    threshold,
                    left,
                    right,
                } => {
                    node = if feature_value(features, *feature) <= *threshold {
                        left
                    } else {
                        right
                    };
                }
            }
        }
    }

    pub fn predict_all(&self, features: &[MlVector]) -> Result<Vec<f64>, DecisionTreeError> {
        features.iter().map(|row| self.predict(row)).collect()
    }
}

struct RegressionTreeBuilder<'a> {
    features: &'a [MlVector],
    labels: &'a [f64],
    config: &'a DecisionTreeRegressor,
    work: usize,
    node_count: usize,
    training_cost: f64,
    importances: Vec<f64>,
}

impl RegressionTreeBuilder<'_> {
    fn build_node(&mut self, rows: &[usize], depth: usize) -> Result<TreeNode, DecisionTreeError> {
        self.node_count += 1;
        if self.node_count > MAX_LOCAL_TREE_NODES {
            return Err(DecisionTreeError::LocalNodeLimitExceeded);
        }
        let prediction = rows.iter().map(|&row| self.labels[row]).sum::<f64>() / rows.len() as f64;
        if !prediction.is_finite() {
            return Err(DecisionTreeError::NonFiniteRegressionResult);
        }
        let parent_variance = rows
            .iter()
            .map(|&row| (self.labels[row] - prediction).powi(2))
            .sum::<f64>()
            / rows.len() as f64;
        if !parent_variance.is_finite() {
            return Err(DecisionTreeError::NonFiniteRegressionResult);
        }
        let make_leaf = |builder: &mut Self| {
            builder.training_cost += rows
                .iter()
                .map(|&row| (builder.labels[row] - prediction).powi(2))
                .sum::<f64>();
            TreeNode::RegressionLeaf { prediction }
        };
        if depth >= self.config.max_depth
            || parent_variance == 0.0
            || rows.len() < self.config.min_instances_per_node.saturating_mul(2)
        {
            return Ok(make_leaf(self));
        }
        let Some(best) = self.best_split(rows, parent_variance)? else {
            return Ok(make_leaf(self));
        };
        if best.gain <= self.config.min_info_gain {
            return Ok(make_leaf(self));
        }
        let mut left_rows = Vec::with_capacity(best.left_count);
        let mut right_rows = Vec::with_capacity(rows.len() - best.left_count);
        for &row in rows {
            if feature_value(&self.features[row], best.feature) <= best.threshold {
                left_rows.push(row);
            } else {
                right_rows.push(row);
            }
        }
        if left_rows.len() < self.config.min_instances_per_node
            || right_rows.len() < self.config.min_instances_per_node
        {
            return Ok(make_leaf(self));
        }
        self.importances[best.feature] += best.gain * rows.len() as f64;
        let left = self.build_node(&left_rows, depth + 1)?;
        let right = self.build_node(&right_rows, depth + 1)?;
        Ok(TreeNode::Split {
            feature: best.feature,
            threshold: best.threshold,
            left: Box::new(left),
            right: Box::new(right),
        })
    }

    fn best_split(
        &mut self,
        rows: &[usize],
        parent_variance: f64,
    ) -> Result<Option<BestSplit>, DecisionTreeError> {
        let total = rows.len();
        let parent_sum = rows.iter().map(|&row| self.labels[row]).sum::<f64>();
        let parent_squares = rows
            .iter()
            .map(|&row| self.labels[row] * self.labels[row])
            .sum::<f64>();
        if !parent_sum.is_finite() || !parent_squares.is_finite() {
            return Err(DecisionTreeError::NonFiniteRegressionResult);
        }
        let mut best: Option<BestSplit> = None;
        for feature in 0..self.importances.len() {
            let estimated = self.work.saturating_add(total);
            if estimated > MAX_LOCAL_TREE_WORK {
                return Err(DecisionTreeError::LocalWorkLimitExceeded);
            }
            self.work = estimated;
            let mut ordered = rows
                .iter()
                .map(|&row| {
                    (
                        canonical_zero(feature_value(&self.features[row], feature)),
                        row,
                    )
                })
                .collect::<Vec<_>>();
            ordered.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let boundaries = (1..ordered.len())
                .filter(|&i| ordered[i - 1].0 < ordered[i].0)
                .collect::<Vec<_>>();
            if boundaries.is_empty() {
                continue;
            }
            let chosen = choose_boundaries(&boundaries, self.config.max_bins - 1);
            let mut left_sum = 0.0;
            let mut left_squares = 0.0;
            let mut cursor = 0usize;
            for boundary in chosen {
                while cursor < boundary {
                    let y = self.labels[ordered[cursor].1];
                    left_sum += y;
                    left_squares += y * y;
                    cursor += 1;
                    self.work = self.work.saturating_add(1);
                    if self.work > MAX_LOCAL_TREE_WORK {
                        return Err(DecisionTreeError::LocalWorkLimitExceeded);
                    }
                }
                let right_count = total - boundary;
                if boundary < self.config.min_instances_per_node
                    || right_count < self.config.min_instances_per_node
                {
                    continue;
                }
                let right_sum = parent_sum - left_sum;
                let right_squares = parent_squares - left_squares;
                let left_sse = (left_squares - left_sum * left_sum / boundary as f64).max(0.0);
                let right_sse =
                    (right_squares - right_sum * right_sum / right_count as f64).max(0.0);
                let gain = parent_variance - (left_sse + right_sse) / total as f64;
                if !gain.is_finite() {
                    continue;
                }
                let threshold = midpoint(ordered[boundary - 1].0, ordered[boundary].0);
                let candidate = BestSplit {
                    feature,
                    threshold,
                    gain,
                    left_count: boundary,
                };
                if best.is_none_or(|current| candidate.is_better_than(current)) {
                    best = Some(candidate);
                }
            }
        }
        Ok(best)
    }
}

struct TreeBuilder<'a> {
    features: &'a [MlVector],
    label_indices: &'a [usize],
    class_labels: &'a [f64],
    config: &'a DecisionTreeClassifier,
    work: usize,
    node_count: usize,
    importances: Vec<f64>,
}

impl TreeBuilder<'_> {
    fn build_node(&mut self, rows: &[usize], depth: usize) -> Result<TreeNode, DecisionTreeError> {
        self.node_count += 1;
        if self.node_count > MAX_LOCAL_TREE_NODES {
            return Err(DecisionTreeError::LocalNodeLimitExceeded);
        }
        let mut counts = vec![0usize; self.class_labels.len()];
        for &row in rows {
            counts[self.label_indices[row]] += 1;
        }
        let current_impurity = impurity(&counts, self.config.impurity);
        let make_leaf = |counts: &[usize]| TreeNode::Leaf {
            counts: counts.to_vec(),
            probabilities: probabilities(counts),
        };
        if depth >= self.config.max_depth
            || current_impurity == 0.0
            || rows.len() < self.config.min_instances_per_node.saturating_mul(2)
        {
            return Ok(make_leaf(&counts));
        }

        let Some(best) = self.best_split(rows, &counts, current_impurity)? else {
            return Ok(make_leaf(&counts));
        };
        if best.gain <= self.config.min_info_gain {
            return Ok(make_leaf(&counts));
        }

        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        left_rows.reserve(best.left_count);
        right_rows.reserve(rows.len() - best.left_count);
        for &row in rows {
            if feature_value(&self.features[row], best.feature) <= best.threshold {
                left_rows.push(row);
            } else {
                right_rows.push(row);
            }
        }
        if left_rows.len() < self.config.min_instances_per_node
            || right_rows.len() < self.config.min_instances_per_node
        {
            return Ok(make_leaf(&counts));
        }
        self.importances[best.feature] += best.gain * rows.len() as f64;
        let left = self.build_node(&left_rows, depth + 1)?;
        let right = self.build_node(&right_rows, depth + 1)?;
        Ok(TreeNode::Split {
            feature: best.feature,
            threshold: best.threshold,
            left: Box::new(left),
            right: Box::new(right),
        })
    }

    fn best_split(
        &mut self,
        rows: &[usize],
        parent_counts: &[usize],
        parent_impurity: f64,
    ) -> Result<Option<BestSplit>, DecisionTreeError> {
        let mut best: Option<BestSplit> = None;
        let total = rows.len();
        for feature in 0..self.importances.len() {
            let estimated = self.work.saturating_add(total);
            if estimated > MAX_LOCAL_TREE_WORK {
                return Err(DecisionTreeError::LocalWorkLimitExceeded);
            }
            self.work = estimated;
            let mut ordered = rows
                .iter()
                .map(|&row| {
                    (
                        canonical_zero(feature_value(&self.features[row], feature)),
                        row,
                    )
                })
                .collect::<Vec<_>>();
            ordered.sort_by(|left, right| {
                left.0
                    .total_cmp(&right.0)
                    .then_with(|| left.1.cmp(&right.1))
            });
            if ordered.len() < 2 {
                continue;
            }
            let boundaries = (1..ordered.len())
                .filter(|&index| ordered[index - 1].0 < ordered[index].0)
                .collect::<Vec<_>>();
            if boundaries.is_empty() {
                continue;
            }
            let chosen = choose_boundaries(&boundaries, self.config.max_bins - 1);
            let mut left_counts = vec![0usize; self.class_labels.len()];
            let mut right_counts = parent_counts.to_vec();
            let mut cursor = 0usize;
            for boundary in chosen {
                while cursor < boundary {
                    let class = self.label_indices[ordered[cursor].1];
                    left_counts[class] += 1;
                    right_counts[class] -= 1;
                    cursor += 1;
                    self.work = self.work.saturating_add(1);
                    if self.work > MAX_LOCAL_TREE_WORK {
                        return Err(DecisionTreeError::LocalWorkLimitExceeded);
                    }
                }
                let right_size = total - boundary;
                if boundary < self.config.min_instances_per_node
                    || right_size < self.config.min_instances_per_node
                {
                    continue;
                }
                let gain = parent_impurity
                    - (boundary as f64 / total as f64)
                        * impurity(&left_counts, self.config.impurity)
                    - (right_size as f64 / total as f64)
                        * impurity(&right_counts, self.config.impurity);
                if !gain.is_finite() {
                    continue;
                }
                let lower = ordered[boundary - 1].0;
                let upper = ordered[boundary].0;
                let threshold = midpoint(lower, upper);
                let candidate = BestSplit {
                    feature,
                    threshold,
                    gain,
                    left_count: boundary,
                };
                if best.is_none_or(|current| candidate.is_better_than(current)) {
                    best = Some(candidate);
                }
            }
        }
        Ok(best)
    }
}

#[derive(Clone, Copy)]
struct BestSplit {
    feature: usize,
    threshold: f64,
    gain: f64,
    left_count: usize,
}

impl BestSplit {
    fn is_better_than(self, current: Self) -> bool {
        self.gain > current.gain
            || (self.gain == current.gain
                && (self.feature < current.feature
                    || (self.feature == current.feature && self.threshold < current.threshold)))
    }
}

fn choose_boundaries(boundaries: &[usize], limit: usize) -> Vec<usize> {
    if boundaries.len() <= limit {
        return boundaries.to_vec();
    }
    let mut chosen = Vec::with_capacity(limit);
    for bin in 1..=limit {
        let index = bin * boundaries.len() / (limit + 1);
        if let Some(&boundary) = boundaries.get(index) {
            if chosen.last().copied() != Some(boundary) {
                chosen.push(boundary);
            }
        }
    }
    chosen
}

fn impurity(counts: &[usize], criterion: DecisionTreeImpurity) -> f64 {
    let total = counts.iter().sum::<usize>();
    if total == 0 {
        return 0.0;
    }
    match criterion {
        DecisionTreeImpurity::Gini => {
            let sum_squared = counts
                .iter()
                .map(|&count| {
                    let probability = count as f64 / total as f64;
                    probability * probability
                })
                .sum::<f64>();
            1.0 - sum_squared
        }
        DecisionTreeImpurity::Entropy => counts
            .iter()
            .filter(|&&count| count > 0)
            .map(|&count| {
                let probability = count as f64 / total as f64;
                -probability * probability.log2()
            })
            .sum(),
    }
}

fn probabilities(counts: &[usize]) -> Vec<f64> {
    let total = counts.iter().sum::<usize>();
    if total == 0 {
        return vec![0.0; counts.len()];
    }
    counts
        .iter()
        .map(|&count| count as f64 / total as f64)
        .collect()
}

fn canonical_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

fn midpoint(lower: f64, upper: f64) -> f64 {
    let difference = upper - lower;
    let value = if difference.is_finite() {
        lower + difference * 0.5
    } else {
        lower * 0.5 + upper * 0.5
    };
    if value >= upper { lower } else { value }
}

fn vector_size(vector: &MlVector) -> usize {
    match vector {
        MlVector::Dense(values) => values.len(),
        MlVector::Sparse(values) => values.size(),
    }
}

fn feature_value(vector: &MlVector, feature: usize) -> f64 {
    match vector {
        MlVector::Dense(values) => values[feature],
        MlVector::Sparse(values) => values
            .indices()
            .binary_search(&feature)
            .map_or(0.0, |index| values.values()[index]),
    }
}

fn node_depth(node: &TreeNode) -> usize {
    match node {
        TreeNode::Leaf { .. } | TreeNode::RegressionLeaf { .. } => 0,
        TreeNode::Split { left, right, .. } => 1 + node_depth(left).max(node_depth(right)),
    }
}

fn node_count(node: &TreeNode) -> usize {
    match node {
        TreeNode::Leaf { .. } | TreeNode::RegressionLeaf { .. } => 1,
        TreeNode::Split { left, right, .. } => 1 + node_count(left) + node_count(right),
    }
}
