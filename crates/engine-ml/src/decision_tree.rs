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
            root,
            feature_count,
            feature_importances: builder.importances,
            training_cost: builder.training_cost,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
enum TreeNode {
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

/// Fitted local decision-tree classification model.
#[derive(Clone, Debug, PartialEq)]
pub struct DecisionTreeClassificationModel {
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
