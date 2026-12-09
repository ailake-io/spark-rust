//! Local weighted metrics corresponding to Spark ML's multiclass evaluator.
//!
//! This is a batch metric core. It does not implement the DataFrame evaluator,
//! probability vectors/log-loss, distributed aggregation, or model persistence.
//! Querying a class absent from the observed labels returns a local numeric
//! result (precision 0 and IEEE division for rate metrics); Spark's evaluator
//! can instead fail when its configured `metricLabel` is absent.

use std::fmt;

/// Confusion-matrix and class-wise metrics computed from an in-memory batch.
///
/// Rows in `confusion_matrix` are actual labels and columns are predictions,
/// both ordered by `labels`, matching Spark's `MulticlassMetrics` convention.
#[derive(Clone, Debug, PartialEq)]
pub struct MulticlassClassificationMetrics {
    labels: Vec<f64>,
    confusion_matrix: Vec<Vec<f64>>,
    true_positives: Vec<f64>,
    false_positives: Vec<f64>,
    label_counts: Vec<f64>,
    false_positive_counts: Vec<(f64, f64)>,
    total_weight: f64,
    incorrect_weight: f64,
}

/// Invalid input for local multiclass classification metrics.
#[derive(Clone, Debug, PartialEq)]
pub enum MulticlassClassificationError {
    EmptyInput,
    LengthMismatch { labels: usize, predictions: usize },
    WeightLengthMismatch { rows: usize, weights: usize },
    NonFiniteValue { field: &'static str, row: usize },
    InvalidWeight { row: usize, weight: f64 },
}

impl fmt::Display for MulticlassClassificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "multiclass evaluation requires at least one row"),
            Self::LengthMismatch {
                labels,
                predictions,
            } => write!(
                f,
                "label count ({labels}) differs from prediction count ({predictions})"
            ),
            Self::WeightLengthMismatch { rows, weights } => {
                write!(
                    f,
                    "row count ({rows}) differs from weight count ({weights})"
                )
            }
            Self::NonFiniteValue { field, row } => write!(f, "non-finite {field} at row {row}"),
            Self::InvalidWeight { row, weight } => write!(
                f,
                "invalid weight {weight} at row {row}; expected a finite non-negative value"
            ),
        }
    }
}

impl std::error::Error for MulticlassClassificationError {}

impl MulticlassClassificationMetrics {
    /// Computes local class metrics from actual labels and predictions.
    ///
    /// The optional `weights` slice must have one finite, non-negative weight
    /// per row. Zero weights are retained in the class set, as Spark's
    /// confusion aggregation does. If a class has zero total weight, its recall
    /// and false-positive rate follow IEEE division semantics (usually NaN).
    pub fn evaluate(
        labels: &[f64],
        predictions: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<Self, MulticlassClassificationError> {
        if labels.len() != predictions.len() {
            return Err(MulticlassClassificationError::LengthMismatch {
                labels: labels.len(),
                predictions: predictions.len(),
            });
        }
        if labels.is_empty() {
            return Err(MulticlassClassificationError::EmptyInput);
        }
        if let Some(weights) = weights {
            if weights.len() != labels.len() {
                return Err(MulticlassClassificationError::WeightLengthMismatch {
                    rows: labels.len(),
                    weights: weights.len(),
                });
            }
        }

        let mut classes = labels.to_vec();
        classes.sort_by(f64::total_cmp);
        classes.dedup_by(|left, right| left == right);

        let mut confusion_matrix = vec![vec![0.0; classes.len()]; classes.len()];
        let mut true_positives = vec![0.0; classes.len()];
        let mut label_counts = vec![0.0; classes.len()];
        let mut false_positive_counts = Vec::<(f64, f64)>::new();
        let mut incorrect_weight = 0.0;

        for row in 0..labels.len() {
            let label = labels[row];
            let prediction = predictions[row];
            let weight = weights.map_or(1.0, |values| values[row]);
            if !label.is_finite() {
                return Err(MulticlassClassificationError::NonFiniteValue {
                    field: "label",
                    row,
                });
            }
            if !prediction.is_finite() {
                return Err(MulticlassClassificationError::NonFiniteValue {
                    field: "prediction",
                    row,
                });
            }
            if !weight.is_finite() || weight < 0.0 {
                return Err(MulticlassClassificationError::InvalidWeight { row, weight });
            }

            let label_index = class_index(&classes, label)
                .expect("each input label is included in the local class set");
            label_counts[label_index] += weight;
            if let Ok(prediction_index) = class_index(&classes, prediction) {
                confusion_matrix[label_index][prediction_index] += weight;
            }
            if label == prediction {
                true_positives[label_index] += weight;
            } else {
                incorrect_weight += weight;
                add_class_weight(&mut false_positive_counts, prediction, weight);
            }
        }

        let mut false_positives = vec![0.0; classes.len()];
        for (index, class) in classes.iter().enumerate() {
            false_positives[index] = false_positive_count(&false_positive_counts, *class);
        }
        // Predictions outside the set of observed labels are omitted from
        // Spark's labels/confusion matrix, but still count as false positives
        // for their own label in precision and FPR queries.
        let total_weight = label_counts.iter().sum::<f64>();

        Ok(Self {
            labels: classes,
            confusion_matrix,
            true_positives,
            false_positives,
            label_counts,
            false_positive_counts,
            total_weight,
            incorrect_weight,
        })
    }

    /// Sorted classes observed among actual labels.
    pub fn labels(&self) -> &[f64] {
        &self.labels
    }

    /// Confusion matrix with rows as actual labels and columns as predictions.
    pub fn confusion_matrix(&self) -> &[Vec<f64>] {
        &self.confusion_matrix
    }

    /// Overall accuracy. Returns NaN when all row weights are zero.
    pub fn accuracy(&self) -> f64 {
        self.true_positives.iter().sum::<f64>() / self.total_weight
    }

    /// Precision for `label`; returns zero when the class has no predicted mass.
    pub fn precision(&self, label: f64) -> f64 {
        let (true_positive, false_positive) = self.class_counts(label);
        if true_positive + false_positive == 0.0 {
            0.0
        } else {
            true_positive / (true_positive + false_positive)
        }
    }

    /// Recall/true-positive rate for `label`, using IEEE division on zero mass.
    pub fn recall(&self, label: f64) -> f64 {
        let index = class_index(&self.labels, label);
        let true_positive = index.map_or(0.0, |index| self.true_positives[index]);
        let count = index.map_or(0.0, |index| self.label_counts[index]);
        true_positive / count
    }

    /// False-positive rate for `label`, using IEEE division on zero mass.
    pub fn false_positive_rate(&self, label: f64) -> f64 {
        let index = class_index(&self.labels, label);
        let false_positive = index.map_or_else(
            |_| false_positive_count(&self.false_positive_counts, label),
            |index| self.false_positives[index],
        );
        let actual_count = index.map_or(0.0, |index| self.label_counts[index]);
        false_positive / (self.total_weight - actual_count)
    }

    /// F-measure for `label`, with positive `beta` controlling recall weight.
    pub fn f_measure(&self, label: f64, beta: f64) -> f64 {
        let precision = self.precision(label);
        let recall = self.recall(label);
        let beta_squared = beta * beta;
        if precision + recall == 0.0 {
            0.0
        } else {
            (1.0 + beta_squared) * precision * recall / (beta_squared * precision + recall)
        }
    }

    /// Support-weighted precision over observed actual labels.
    pub fn weighted_precision(&self) -> f64 {
        self.weighted_average(|this, label| this.precision(label))
    }

    /// Support-weighted recall over observed actual labels.
    pub fn weighted_recall(&self) -> f64 {
        self.weighted_average(|this, label| this.recall(label))
    }

    /// Spark's weighted true-positive rate (equal to weighted recall).
    pub fn weighted_true_positive_rate(&self) -> f64 {
        self.weighted_recall()
    }

    /// Support-weighted false-positive rate over observed actual labels.
    pub fn weighted_false_positive_rate(&self) -> f64 {
        self.weighted_average(|this, label| this.false_positive_rate(label))
    }

    /// Support-weighted F-measure over observed actual labels.
    pub fn weighted_f_measure(&self, beta: f64) -> f64 {
        self.weighted_average(|this, label| this.f_measure(label, beta))
    }

    /// Weighted Hamming loss. Returns NaN when all row weights are zero.
    pub fn hamming_loss(&self) -> f64 {
        self.incorrect_weight / self.total_weight
    }

    fn class_counts(&self, label: f64) -> (f64, f64) {
        let index = class_index(&self.labels, label);
        let true_positive = index.map_or(0.0, |index| self.true_positives[index]);
        let false_positive = index.map_or_else(
            |_| false_positive_count(&self.false_positive_counts, label),
            |index| self.false_positives[index],
        );
        (true_positive, false_positive)
    }

    fn weighted_average(&self, metric: impl Fn(&Self, f64) -> f64) -> f64 {
        self.labels
            .iter()
            .zip(&self.label_counts)
            .map(|(label, count)| metric(self, *label) * count / self.total_weight)
            .sum()
    }
}

fn add_class_weight(counts: &mut Vec<(f64, f64)>, label: f64, weight: f64) {
    if let Some((_, count)) = counts.iter_mut().find(|(class, _)| *class == label) {
        *count += weight;
    } else {
        counts.push((label, weight));
    }
}

fn false_positive_count(counts: &[(f64, f64)], label: f64) -> f64 {
    counts
        .iter()
        .find(|(class, _)| *class == label)
        .map_or(0.0, |(_, count)| *count)
}

fn class_index(classes: &[f64], label: f64) -> Result<usize, usize> {
    classes.binary_search_by(|class| {
        class
            .partial_cmp(&label)
            .expect("Spark-style local metrics reject non-finite labels")
    })
}
