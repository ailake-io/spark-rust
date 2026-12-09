//! Local multilabel classification metrics aligned with Spark's
//! `MultilabelMetrics` and `MultilabelClassificationEvaluator` calculations.
//!
//! This module evaluates an in-memory batch. DataFrame schema validation,
//! distributed aggregation, and Spark ML persistence remain outside its scope.

use std::collections::{HashMap, HashSet};
use std::fmt;

/// One multilabel prediction and its ground-truth labels.
#[derive(Clone, Debug, PartialEq)]
pub struct MultilabelExample {
    pub predictions: Vec<f64>,
    pub labels: Vec<f64>,
}

impl MultilabelExample {
    pub fn new(predictions: Vec<f64>, labels: Vec<f64>) -> Self {
        Self {
            predictions,
            labels,
        }
    }
}

/// Errors returned while constructing or evaluating local multilabel metrics.
#[derive(Clone, Debug, PartialEq)]
pub enum MultilabelClassificationError {
    DuplicateValue { example: usize, side: &'static str },
    UnsupportedMetric(String),
    InvalidMetricLabel(f64),
    NoTruePositiveForLabel(f64),
}

impl fmt::Display for MultilabelClassificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateValue { example, side } => write!(
                f,
                "multilabel example {example} contains a duplicate value in {side}"
            ),
            Self::UnsupportedMetric(metric) => write!(
                f,
                "unsupported multilabel metric {metric:?}; expected subsetAccuracy, accuracy, hammingLoss, precision, recall, f1Measure, precisionByLabel, recallByLabel, f1MeasureByLabel, microPrecision, microRecall, or microF1Measure"
            ),
            Self::InvalidMetricLabel(label) => {
                write!(f, "multilabel metricLabel must be >= 0, got {label}")
            }
            Self::NoTruePositiveForLabel(label) => write!(
                f,
                "Spark multilabel per-label metric has no true-positive entry for label {label}"
            ),
        }
    }
}

impl std::error::Error for MultilabelClassificationError {}

/// Spark-compatible metrics computed over a local batch of examples.
pub struct MultilabelClassificationMetrics {
    examples: Vec<MultilabelExample>,
    label_count: usize,
    true_positives: HashMap<u64, u64>,
    false_positives: HashMap<u64, u64>,
    false_negatives: HashMap<u64, u64>,
}

impl MultilabelClassificationMetrics {
    /// Creates metrics for examples whose prediction and label arrays contain
    /// unique values, as required by Spark's `MultilabelMetrics` contract.
    pub fn new(examples: Vec<MultilabelExample>) -> Result<Self, MultilabelClassificationError> {
        let mut labels_seen = HashSet::new();
        let mut true_positives = HashMap::<u64, u64>::new();
        let mut false_positives = HashMap::<u64, u64>::new();
        let mut false_negatives = HashMap::<u64, u64>::new();

        for (example_index, example) in examples.iter().enumerate() {
            let predictions = unique_values(&example.predictions, example_index, "predictions")?;
            let labels = unique_values(&example.labels, example_index, "labels")?;
            labels_seen.extend(labels.iter().copied());

            for value in predictions.intersection(&labels) {
                *true_positives.entry(*value).or_default() += 1;
            }
            for value in predictions.difference(&labels) {
                *false_positives.entry(*value).or_default() += 1;
            }
            for value in labels.difference(&predictions) {
                *false_negatives.entry(*value).or_default() += 1;
            }
        }

        Ok(Self {
            examples,
            label_count: labels_seen.len(),
            true_positives,
            false_positives,
            false_negatives,
        })
    }

    /// Evaluates one of the metric names accepted by Spark 4.3.0's
    /// `MultilabelClassificationEvaluator`. The default Spark metric is
    /// `f1Measure`; callers pass the desired name explicitly here.
    pub fn evaluate(
        &self,
        metric_name: &str,
        metric_label: f64,
    ) -> Result<f64, MultilabelClassificationError> {
        if !(metric_label >= 0.0) {
            return Err(MultilabelClassificationError::InvalidMetricLabel(
                metric_label,
            ));
        }
        match metric_name {
            "subsetAccuracy" => Ok(self.subset_accuracy()),
            "accuracy" => Ok(self.accuracy()),
            "hammingLoss" => Ok(self.hamming_loss()),
            "precision" => Ok(self.precision()),
            "recall" => Ok(self.recall()),
            "f1Measure" => Ok(self.f1_measure()),
            "precisionByLabel" => self.precision_by_label(metric_label),
            "recallByLabel" => self.recall_by_label(metric_label),
            "f1MeasureByLabel" => self.f1_measure_by_label(metric_label),
            "microPrecision" => Ok(self.micro_precision()),
            "microRecall" => Ok(self.micro_recall()),
            "microF1Measure" => Ok(self.micro_f1_measure()),
            other => Err(MultilabelClassificationError::UnsupportedMetric(
                other.to_owned(),
            )),
        }
    }

    /// Mean exact-array match ratio. As in Spark's Scala implementation, array
    /// order is significant for this one metric.
    pub fn subset_accuracy(&self) -> f64 {
        self.examples
            .iter()
            .filter(|example| exact_double_array_eq(&example.predictions, &example.labels))
            .count() as f64
            / self.examples.len() as f64
    }

    /// Mean per-example Jaccard similarity, `|prediction ∩ label| / |union|`.
    pub fn accuracy(&self) -> f64 {
        self.examples
            .iter()
            .map(|example| {
                let predictions = value_set(&example.predictions);
                let labels = value_set(&example.labels);
                let intersection = predictions.intersection(&labels).count();
                let union = predictions.len() + labels.len() - intersection;
                intersection as f64 / union as f64
            })
            .sum::<f64>()
            / self.examples.len() as f64
    }

    /// Hamming loss normalized by examples and the number of distinct true
    /// labels in the batch, matching Spark's summary formula.
    pub fn hamming_loss(&self) -> f64 {
        let symmetric_difference = self
            .examples
            .iter()
            .map(|example| {
                let predictions = value_set(&example.predictions);
                let labels = value_set(&example.labels);
                predictions.symmetric_difference(&labels).count() as u64
            })
            .sum::<u64>();
        symmetric_difference as f64 / self.examples.len() as f64 / self.label_count as f64
    }

    /// Mean per-example precision; examples with no predictions contribute 0.
    pub fn precision(&self) -> f64 {
        self.examples
            .iter()
            .map(|example| {
                let intersection = intersection_count(&example.predictions, &example.labels);
                if example.predictions.is_empty() {
                    0.0
                } else {
                    intersection as f64 / example.predictions.len() as f64
                }
            })
            .sum::<f64>()
            / self.examples.len() as f64
    }

    /// Mean per-example recall. An example with no labels follows Spark's
    /// floating-point division behavior and contributes NaN.
    pub fn recall(&self) -> f64 {
        self.examples
            .iter()
            .map(|example| {
                intersection_count(&example.predictions, &example.labels) as f64
                    / example.labels.len() as f64
            })
            .sum::<f64>()
            / self.examples.len() as f64
    }

    /// Mean per-example F1 measure, following Spark's direct formula.
    pub fn f1_measure(&self) -> f64 {
        self.examples
            .iter()
            .map(|example| {
                let intersection = intersection_count(&example.predictions, &example.labels);
                2.0 * intersection as f64
                    / (example.predictions.len() + example.labels.len()) as f64
            })
            .sum::<f64>()
            / self.examples.len() as f64
    }

    pub fn precision_by_label(&self, label: f64) -> Result<f64, MultilabelClassificationError> {
        let key = label_key(label);
        let tp = self.tp_for_label(label, key)?;
        let fp = self.false_positives.get(&key).copied().unwrap_or(0);
        Ok(if tp + fp == 0 {
            0.0
        } else {
            tp as f64 / (tp + fp) as f64
        })
    }

    pub fn recall_by_label(&self, label: f64) -> Result<f64, MultilabelClassificationError> {
        let key = label_key(label);
        let tp = self.tp_for_label(label, key)?;
        let fn_count = self.false_negatives.get(&key).copied().unwrap_or(0);
        Ok(if tp + fn_count == 0 {
            0.0
        } else {
            tp as f64 / (tp + fn_count) as f64
        })
    }

    pub fn f1_measure_by_label(&self, label: f64) -> Result<f64, MultilabelClassificationError> {
        let precision = self.precision_by_label(label)?;
        let recall = self.recall_by_label(label)?;
        Ok(if precision + recall == 0.0 {
            0.0
        } else {
            2.0 * precision * recall / (precision + recall)
        })
    }

    pub fn micro_precision(&self) -> f64 {
        let tp = self.sum(&self.true_positives);
        let fp = self.sum(&self.false_positives);
        tp as f64 / (tp + fp) as f64
    }

    pub fn micro_recall(&self) -> f64 {
        let tp = self.sum(&self.true_positives);
        let fn_count = self.sum(&self.false_negatives);
        tp as f64 / (tp + fn_count) as f64
    }

    pub fn micro_f1_measure(&self) -> f64 {
        let tp = self.sum(&self.true_positives);
        let fp = self.sum(&self.false_positives);
        let fn_count = self.sum(&self.false_negatives);
        2.0 * tp as f64 / (2 * tp + fn_count + fp) as f64
    }

    fn tp_for_label(&self, label: f64, key: u64) -> Result<u64, MultilabelClassificationError> {
        self.true_positives
            .get(&key)
            .copied()
            .ok_or(MultilabelClassificationError::NoTruePositiveForLabel(label))
    }

    fn sum(&self, values: &HashMap<u64, u64>) -> u64 {
        values.values().copied().sum()
    }
}

fn unique_values(
    values: &[f64],
    example: usize,
    side: &'static str,
) -> Result<HashSet<u64>, MultilabelClassificationError> {
    let mut set = HashSet::with_capacity(values.len());
    for value in values {
        if !set.insert(label_key(*value)) {
            return Err(MultilabelClassificationError::DuplicateValue { example, side });
        }
    }
    Ok(set)
}

fn value_set(values: &[f64]) -> HashSet<u64> {
    values.iter().map(|value| label_key(*value)).collect()
}

fn intersection_count(predictions: &[f64], labels: &[f64]) -> usize {
    let labels = value_set(labels);
    predictions
        .iter()
        .filter(|value| labels.contains(&label_key(**value)))
        .count()
}

fn label_key(value: f64) -> u64 {
    if value == 0.0 {
        0.0f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

fn exact_double_array_eq(left: &[f64], right: &[f64]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.to_bits() == right.to_bits() || (left.is_nan() && right.is_nan())
        })
}
