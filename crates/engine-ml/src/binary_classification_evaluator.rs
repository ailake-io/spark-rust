//! Local batch metrics corresponding to Spark ML's `BinaryClassificationEvaluator`.
//!
//! This module computes area under ROC and PR curves from scalar scores. It
//! follows Spark's positive-label rule (`label > 0.5`), groups tied scores,
//! applies optional non-negative weights, and uses trapezoidal integration.
//! It does not implement DataFrame/vector-column handling or distributed RDD
//! execution. Local down-sampling treats the batch as one sorted partition;
//! Spark's default bin boundaries can vary with RDD partitioning.

use std::fmt;

/// Binary classification areas computed from one local batch.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BinaryClassificationMetrics {
    pub area_under_roc: f64,
    pub area_under_pr: f64,
}

impl BinaryClassificationMetrics {
    /// Compute metrics using Spark ML's default `numBins = 1000`.
    ///
    /// Labels greater than `0.5` are positive; all other labels are negative,
    /// matching Spark's legacy binary metrics implementation. Scores must not
    /// be NaN, weights must be non-negative and not NaN, and empty input is
    /// rejected. Infinities in scores or weights are accepted and can produce
    /// NaN metrics through IEEE arithmetic, as in Spark.
    pub fn evaluate(
        scores: &[f64],
        labels: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<Self, BinaryClassificationEvaluatorError> {
        Self::evaluate_with_num_bins(scores, labels, weights, 1000)
    }

    /// Compute metrics with the requested number of down-sampling bins.
    ///
    /// `num_bins = 0` keeps every distinct score. Positive values combine
    /// consecutive groups of tied scores until the curve has approximately
    /// this many points. The local implementation uses one sorted batch, so
    /// its point boundaries may differ from Spark when the input RDD has
    /// multiple partitions.
    pub fn evaluate_with_num_bins(
        scores: &[f64],
        labels: &[f64],
        weights: Option<&[f64]>,
        num_bins: usize,
    ) -> Result<Self, BinaryClassificationEvaluatorError> {
        let curves = BinaryCurves::compute(scores, labels, weights, num_bins)?;
        Ok(Self {
            area_under_roc: trapezoidal_area(&curves.roc),
            area_under_pr: trapezoidal_area(&curves.pr),
        })
    }
}

/// Spark `BinaryClassificationMetrics` curves: ROC `(fpr, tpr)` with the
/// `(0,0)`/`(1,1)` end points, PR `(recall, precision)` led by
/// `(0, firstPrecision)`, and per-threshold `(threshold, precision, recall)`.
#[derive(Clone, Debug, PartialEq)]
pub struct BinaryCurves {
    pub roc: Vec<(f64, f64)>,
    pub pr: Vec<(f64, f64)>,
    pub by_threshold: Vec<(f64, f64, f64)>,
}

impl BinaryCurves {
    pub fn compute(
        scores: &[f64],
        labels: &[f64],
        weights: Option<&[f64]>,
        num_bins: usize,
    ) -> Result<Self, BinaryClassificationEvaluatorError> {
        if scores.len() != labels.len() {
            return Err(BinaryClassificationEvaluatorError::LengthMismatch {
                scores: scores.len(),
                labels: labels.len(),
            });
        }
        if scores.is_empty() {
            return Err(BinaryClassificationEvaluatorError::EmptyInput);
        }
        if num_bins > i32::MAX as usize {
            return Err(BinaryClassificationEvaluatorError::TooManyBins(num_bins));
        }
        if let Some(weights) = weights {
            if weights.len() != scores.len() {
                return Err(BinaryClassificationEvaluatorError::WeightLengthMismatch {
                    rows: scores.len(),
                    weights: weights.len(),
                });
            }
        }

        let mut rows = Vec::with_capacity(scores.len());
        for i in 0..scores.len() {
            if scores[i].is_nan() {
                return Err(BinaryClassificationEvaluatorError::NaNScore { row: i });
            }
            let weight = weights.map_or(1.0, |values| values[i]);
            if weight.is_nan() || weight < 0.0 {
                return Err(BinaryClassificationEvaluatorError::InvalidWeight { row: i, weight });
            }
            rows.push((scores[i], labels[i] > 0.5, weight));
        }
        rows.sort_by(|left, right| right.0.total_cmp(&left.0));

        // Aggregate equal scores into one threshold, as BinaryClassificationMetrics
        // does with combineByKey before its descending score sort.
        let mut groups: Vec<(f64, f64, f64)> = Vec::new(); // score, positive weight, negative weight
        for (score, positive, weight) in rows {
            if let Some((last_score, positives, negatives)) = groups.last_mut() {
                if *last_score == score {
                    if positive {
                        *positives += weight;
                    } else {
                        *negatives += weight;
                    }
                    continue;
                }
            }
            groups.push((
                score,
                if positive { weight } else { 0.0 },
                if positive { 0.0 } else { weight },
            ));
        }

        // Spark's numBins sampling groups floor(distinctScores / numBins)
        // consecutive thresholds. If fewer than two scores fall per bin, it
        // leaves the curve untouched.
        if num_bins > 0 {
            let group_size = groups.len() / num_bins;
            if group_size >= 2 {
                let mut binned = Vec::with_capacity(num_bins + 1);
                for chunk in groups.chunks(group_size) {
                    let mut positives = 0.0;
                    let mut negatives = 0.0;
                    for (_, positive, negative) in chunk {
                        positives += positive;
                        negatives += negative;
                    }
                    binned.push((
                        chunk.last().expect("nonempty chunk").0,
                        positives,
                        negatives,
                    ));
                }
                groups = binned;
            }
        }

        let total_positives = groups.iter().map(|group| group.1).sum::<f64>();
        let total_negatives = groups.iter().map(|group| group.2).sum::<f64>();
        let mut true_positives = 0.0;
        let mut false_positives = 0.0;
        let mut roc = Vec::with_capacity(groups.len() + 2);
        let mut pr = Vec::with_capacity(groups.len() + 1);
        let mut by_threshold = Vec::with_capacity(groups.len());
        for (threshold, positives, negatives) in &groups {
            true_positives += positives;
            false_positives += negatives;
            let recall = true_positives / total_positives;
            let predicted = true_positives + false_positives;
            // Spark's Precision: 1.0 when nothing is predicted positive.
            let precision = if predicted == 0.0 { 1.0 } else { true_positives / predicted };
            roc.push((false_positives / total_negatives, recall));
            pr.push((recall, precision));
            by_threshold.push((*threshold, precision, recall));
        }

        let first_precision = pr.first().map_or(f64::NAN, |point| point.1);
        let mut roc_curve = Vec::with_capacity(roc.len() + 2);
        roc_curve.push((0.0, 0.0));
        roc_curve.extend(roc);
        roc_curve.push((1.0, 1.0));

        let mut pr_curve = Vec::with_capacity(pr.len() + 1);
        pr_curve.push((0.0, first_precision));
        pr_curve.extend(pr);

        Ok(Self {
            roc: roc_curve,
            pr: pr_curve,
            by_threshold,
        })
    }
}

fn trapezoidal_area(points: &[(f64, f64)]) -> f64 {
    points
        .windows(2)
        .map(|pair| (pair[1].0 - pair[0].0) * (pair[1].1 + pair[0].1) / 2.0)
        .sum()
}

#[derive(Clone, Debug, PartialEq)]
pub enum BinaryClassificationEvaluatorError {
    EmptyInput,
    LengthMismatch { scores: usize, labels: usize },
    WeightLengthMismatch { rows: usize, weights: usize },
    NaNScore { row: usize },
    InvalidWeight { row: usize, weight: f64 },
    TooManyBins(usize),
}

impl fmt::Display for BinaryClassificationEvaluatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(
                f,
                "binary classification evaluation requires at least one row"
            ),
            Self::LengthMismatch { scores, labels } => {
                write!(
                    f,
                    "score count ({scores}) differs from label count ({labels})"
                )
            }
            Self::WeightLengthMismatch { rows, weights } => {
                write!(
                    f,
                    "row count ({rows}) differs from weight count ({weights})"
                )
            }
            Self::NaNScore { row } => write!(f, "NaN score at row {row} is not supported locally"),
            Self::InvalidWeight { row, weight } => write!(
                f,
                "invalid weight {weight} at row {row}; expected a non-negative value"
            ),
            Self::TooManyBins(bins) => write!(f, "numBins ({bins}) exceeds Spark's INT range"),
        }
    }
}

impl std::error::Error for BinaryClassificationEvaluatorError {}
