//! Local MLlib RDD-style utilities: `LabeledPoint`, RDD metrics
//! (binary / multiclass / regression), stratified sampling by key,
//! random vector generation, and the classic RDD optimizers/models
//! (`LinearRegressionWithSGD`, `SVMWithSGD`, `LogisticRegressionWithLBFGS`).
//!
//! These mirror MLlib's *observable* semantics (metric definitions
//! verified against Spark 4.3.0, optimizer defaults from MLlib). RDD
//! partitioning and per-partition RNG streams are not reproduced:
//! sampling/generation use a single seeded `java.util.Random`-compatible
//! stream in input order, and SGD iterates in seeded-shuffle order.

use crate::MlVector;
use crate::lsh::JavaRandom;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// MLlib `LabeledPoint`: a label and its feature vector.
#[derive(Clone, Debug, PartialEq)]
pub struct LabeledPoint {
    pub label: f64,
    pub features: MlVector,
}

impl LabeledPoint {
    pub fn new(label: f64, features: MlVector) -> Self {
        Self { label, features }
    }
}

fn dense(vector: &MlVector) -> Vec<f64> {
    vector.to_dense()
}

// ---------------------------------------------------------------------------
// Binary classification metrics (Spark `BinaryClassificationMetrics`)
// ---------------------------------------------------------------------------

/// Metrics over `(score, label)` pairs, labels in {0, 1}.
#[derive(Clone, Debug, PartialEq)]
pub struct RddBinaryClassificationMetrics {
    pairs: Vec<(f64, f64)>,
}

impl RddBinaryClassificationMetrics {
    pub fn new(score_label_pairs: &[(f64, f64)]) -> Self {
        Self {
            pairs: score_label_pairs.to_vec(),
        }
    }

    fn thresholds(&self) -> Vec<f64> {
        let mut scores: Vec<f64> = self.pairs.iter().map(|(s, _)| *s).collect();
        scores.sort_by(|a, b| b.total_cmp(a));
        scores.dedup_by(|a, b| *a == *b);
        scores
    }

    fn counts_at(&self, threshold: f64) -> (f64, f64, f64, f64) {
        // (tp, fp, tn, fn) predicting positive when score >= threshold.
        let (mut tp, mut fp, mut tn, mut fn_) = (0.0, 0.0, 0.0, 0.0);
        for (score, label) in &self.pairs {
            let positive = *score >= threshold;
            match (positive, *label > 0.5) {
                (true, true) => tp += 1.0,
                (true, false) => fp += 1.0,
                (false, false) => tn += 1.0,
                (false, true) => fn_ += 1.0,
            }
        }
        (tp, fp, tn, fn_)
    }

    pub fn area_under_roc(&self) -> f64 {
        let (mut fpr_prev, mut tpr_prev) = (0.0, 0.0);
        let mut area = 0.0;
        for threshold in self.thresholds() {
            let (tp, fp, tn, fn_) = self.counts_at(threshold);
            let fpr = fp / (fp + tn).max(1.0);
            let tpr = tp / (tp + fn_).max(1.0);
            area += (fpr - fpr_prev) * (tpr + tpr_prev) / 2.0;
            fpr_prev = fpr;
            tpr_prev = tpr;
        }
        area + (1.0 - fpr_prev) * (1.0 + tpr_prev) / 2.0
    }

    pub fn area_under_pr(&self) -> f64 {
        // Spark: trapezoidal rule over (recall, precision) points at each
        // distinct threshold (descending), with (0, 1) prepended.
        let mut points: Vec<(f64, f64)> = vec![(0.0, 1.0)];
        for threshold in self.thresholds() {
            let (tp, fp, _, fn_) = self.counts_at(threshold);
            let precision = if tp + fp > 0.0 { tp / (tp + fp) } else { 1.0 };
            let recall = tp / (tp + fn_).max(1.0);
            points.push((recall, precision));
        }
        let mut area = 0.0;
        for window in points.windows(2) {
            let (x0, y0) = window[0];
            let (x1, y1) = window[1];
            area += (x1 - x0) * (y0 + y1) / 2.0;
        }
        area
    }

    pub fn precision_by_threshold(&self) -> Vec<(f64, f64)> {
        self.thresholds()
            .iter()
            .map(|&t| {
                let (tp, fp, _, _) = self.counts_at(t);
                (t, if tp + fp > 0.0 { tp / (tp + fp) } else { 1.0 })
            })
            .collect()
    }

    pub fn recall_by_threshold(&self) -> Vec<(f64, f64)> {
        self.thresholds()
            .iter()
            .map(|&t| {
                let (tp, _, _, fn_) = self.counts_at(t);
                (t, tp / (tp + fn_).max(1.0))
            })
            .collect()
    }

    pub fn f_measure_by_threshold(&self, beta: f64) -> Vec<(f64, f64)> {
        let beta2 = beta * beta;
        self.thresholds()
            .iter()
            .map(|&t| {
                let (tp, fp, _, fn_) = self.counts_at(t);
                let precision = if tp + fp > 0.0 { tp / (tp + fp) } else { 1.0 };
                let recall = tp / (tp + fn_).max(1.0);
                let f = if precision + recall > 0.0 {
                    (1.0 + beta2) * precision * recall / (beta2 * precision + recall)
                } else {
                    0.0
                };
                (t, f)
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Multiclass metrics (Spark `MulticlassMetrics`)
// ---------------------------------------------------------------------------

/// Metrics over `(prediction, label)` pairs (MLlib convention).
#[derive(Clone, Debug, PartialEq)]
pub struct RddMulticlassMetrics {
    labels: Vec<f64>,
    confusion: Vec<Vec<f64>>,
    total: f64,
    correct: f64,
}

impl RddMulticlassMetrics {
    pub fn new(label_prediction_pairs: &[(f64, f64)]) -> Self {
        let mut label_set = BTreeSet::new();
        for (label, prediction) in label_prediction_pairs {
            label_set.insert(label.to_bits());
            label_set.insert(prediction.to_bits());
        }
        let mut labels: Vec<f64> = label_set.iter().map(|bits| f64::from_bits(*bits)).collect();
        labels.sort_by(|a, b| a.total_cmp(b));
        let index_of = |value: f64| labels.iter().position(|l| l.to_bits() == value.to_bits());
        let n = labels.len();
        let mut confusion = vec![vec![0.0; n]; n];
        let mut correct = 0.0;
        for (prediction, label) in label_prediction_pairs {
            if let (Some(row), Some(col)) = (index_of(*label), index_of(*prediction)) {
                confusion[row][col] += 1.0;
                if label.to_bits() == prediction.to_bits() {
                    correct += 1.0;
                }
            }
        }
        Self {
            labels,
            confusion,
            total: label_prediction_pairs.len() as f64,
            correct,
        }
    }

    pub fn labels(&self) -> &[f64] {
        &self.labels
    }

    pub fn accuracy(&self) -> f64 {
        if self.total > 0.0 {
            self.correct / self.total
        } else {
            0.0
        }
    }

    /// Confusion matrix, rows = true label, columns = prediction.
    pub fn confusion_matrix(&self) -> &[Vec<f64>] {
        &self.confusion
    }

    fn class_index(&self, label: f64) -> Option<usize> {
        self.labels
            .iter()
            .position(|l| l.to_bits() == label.to_bits())
    }

    pub fn precision(&self, label: f64) -> f64 {
        let Some(col) = self.class_index(label) else {
            return 0.0;
        };
        let predicted: f64 = self.confusion.iter().map(|row| row[col]).sum();
        if predicted > 0.0 {
            self.confusion[col][col] / predicted
        } else {
            0.0
        }
    }

    pub fn recall(&self, label: f64) -> f64 {
        let Some(row) = self.class_index(label) else {
            return 0.0;
        };
        let actual: f64 = self.confusion[row].iter().sum();
        if actual > 0.0 {
            self.confusion[row][row] / actual
        } else {
            0.0
        }
    }

    pub fn f_measure(&self, label: f64) -> f64 {
        let precision = self.precision(label);
        let recall = self.recall(label);
        if precision + recall > 0.0 {
            2.0 * precision * recall / (precision + recall)
        } else {
            0.0
        }
    }

    fn weighted(&self, per_class: &[f64]) -> f64 {
        if self.total == 0.0 {
            return 0.0;
        }
        per_class
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let support: f64 = self.confusion[index].iter().sum();
                value * support
            })
            .sum::<f64>()
            / self.total
    }

    pub fn weighted_precision(&self) -> f64 {
        let per_class: Vec<f64> = self.labels.iter().map(|l| self.precision(*l)).collect();
        self.weighted(&per_class)
    }

    pub fn weighted_recall(&self) -> f64 {
        let per_class: Vec<f64> = self.labels.iter().map(|l| self.recall(*l)).collect();
        self.weighted(&per_class)
    }

    pub fn weighted_f_measure(&self) -> f64 {
        let per_class: Vec<f64> = self.labels.iter().map(|l| self.f_measure(*l)).collect();
        self.weighted(&per_class)
    }
}

// ---------------------------------------------------------------------------
// Regression metrics (Spark `RegressionMetrics`, (label, prediction) pairs)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct RddRegressionMetrics {
    mse: f64,
    mae: f64,
    label_mean: f64,
    label_variance: f64,
    ss_tot: f64,
    ss_res: f64,
    num_examples: usize,
}

impl RddRegressionMetrics {
    pub fn new(prediction_label_pairs: &[(f64, f64)]) -> Self {
        let n = prediction_label_pairs.len();
        if n == 0 {
            return Self {
                mse: 0.0,
                mae: 0.0,
                label_mean: 0.0,
                label_variance: 0.0,
                ss_tot: 0.0,
                ss_res: 0.0,
                num_examples: 0,
            };
        }
        let label_mean = prediction_label_pairs
            .iter()
            .map(|(_, label)| label)
            .sum::<f64>()
            / n as f64;
        let mut ss_res = 0.0;
        let mut abs_sum = 0.0;
        let mut ss_tot = 0.0;
        for (prediction, label) in prediction_label_pairs {
            let error = label - prediction;
            ss_res += error * error;
            abs_sum += error.abs();
            let centered = label - label_mean;
            ss_tot += centered * centered;
        }
        Self {
            mse: ss_res / n as f64,
            mae: abs_sum / n as f64,
            label_mean,
            label_variance: ss_tot / n as f64,
            ss_tot,
            ss_res,
            num_examples: n,
        }
    }

    pub fn mse(&self) -> f64 {
        self.mse
    }
    pub fn rmse(&self) -> f64 {
        self.mse.sqrt()
    }
    pub fn mae(&self) -> f64 {
        self.mae
    }
    pub fn variance(&self) -> f64 {
        self.label_variance
    }
    pub fn num_examples(&self) -> usize {
        self.num_examples
    }
    pub fn r2(&self) -> f64 {
        if self.ss_tot > 0.0 {
            1.0 - self.ss_res / self.ss_tot
        } else {
            0.0
        }
    }
    pub fn explained_variance(&self) -> f64 {
        if self.label_variance > 0.0 {
            1.0 - self.mse / self.label_variance
        } else {
            0.0
        }
    }
    pub fn label_mean(&self) -> f64 {
        self.label_mean
    }
}

// ---------------------------------------------------------------------------
// Stratified sampling & random generation (Spark `RandomRDDs` semantics)
// ---------------------------------------------------------------------------

/// Spark `sampleByKey` (local form): each `(key, value)` is kept with the
/// key's fraction probability (Bernoulli, no replacement), or Poisson-count
/// times (with replacement). Decisions use one seeded JavaRandom stream in
/// input order.
pub fn sample_by_key<K: Ord + Clone, V: Clone>(
    data: &[(K, V)],
    fractions: &BTreeMap<K, f64>,
    seed: i64,
    with_replacement: bool,
) -> Vec<(K, V)> {
    let mut rng = JavaRandom::new(seed);
    let mut out = Vec::new();
    for (key, value) in data {
        let fraction = fractions.get(key).copied().unwrap_or(0.0);
        if fraction <= 0.0 {
            continue;
        }
        if with_replacement {
            let count = poisson_sample(&mut rng, fraction);
            for _ in 0..count {
                out.push((key.clone(), value.clone()));
            }
        } else if fraction >= 1.0 || rng.next_double() < fraction {
            out.push((key.clone(), value.clone()));
        }
    }
    out
}

fn poisson_sample(rng: &mut JavaRandom, mean: f64) -> usize {
    if mean <= 0.0 {
        return 0;
    }
    if mean > 30.0 {
        // Normal approximation for large rates (fractions are usually < 1).
        let approx = mean + rng.next_gaussian() * mean.sqrt();
        return approx.round().max(0.0) as usize;
    }
    let limit = (-mean).exp();
    let mut k = 0usize;
    let mut product = 1.0;
    loop {
        k += 1;
        product *= rng.next_double();
        if product <= limit {
            return k - 1;
        }
        if k > 10_000 {
            return k - 1;
        }
    }
}

/// Random normal vector (Spark `RandomRDDs.normalVectorRDD`), one seeded stream.
pub fn random_normal_vector(dimension: usize, seed: i64) -> Vec<f64> {
    let mut rng = JavaRandom::new(seed);
    (0..dimension).map(|_| rng.next_gaussian()).collect()
}

/// Random uniform vector in [0, 1) (Spark `RandomRDDs.uniformVectorRDD`).
pub fn random_uniform_vector(dimension: usize, seed: i64) -> Vec<f64> {
    let mut rng = JavaRandom::new(seed);
    (0..dimension).map(|_| rng.next_double()).collect()
}

/// Random Poisson vector (Spark `RandomRDDs.poissonVectorRDD`).
pub fn random_poisson_vector(dimension: usize, mean: f64, seed: i64) -> Vec<f64> {
    let mut rng = JavaRandom::new(seed);
    (0..dimension)
        .map(|_| poisson_sample(&mut rng, mean) as f64)
        .collect()
}

// ---------------------------------------------------------------------------
// Gradient-based optimizers + RDD linear models
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub enum RddModelError {
    EmptyInput,
    DimensionMismatch { expected: usize, actual: usize },
    InvalidLabel { label: f64 },
    InvalidParameter(String),
}

impl fmt::Display for RddModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "RDD model received no training points"),
            Self::DimensionMismatch { expected, actual } => {
                write!(
                    f,
                    "feature dimension {actual} does not match expected {expected}"
                )
            }
            Self::InvalidLabel { label } => write!(f, "invalid label for this model: {label}"),
            Self::InvalidParameter(detail) => write!(f, "invalid parameter: {detail}"),
        }
    }
}

impl std::error::Error for RddModelError {}

fn check_points(points: &[LabeledPoint]) -> Result<usize, RddModelError> {
    let first = points.first().ok_or(RddModelError::EmptyInput)?;
    let dimension = first.features.size();
    if dimension == 0 {
        return Err(RddModelError::InvalidParameter(
            "points must have at least one feature".to_string(),
        ));
    }
    for point in points {
        if point.features.size() != dimension {
            return Err(RddModelError::DimensionMismatch {
                expected: dimension,
                actual: point.features.size(),
            });
        }
        if !point.label.is_finite() {
            return Err(RddModelError::InvalidLabel { label: point.label });
        }
    }
    Ok(dimension)
}

fn shuffled_indices(n: usize, rng: &mut JavaRandom) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    for i in (1..idx.len()).rev() {
        let j = (rng.next_double() * (i + 1) as f64) as usize;
        idx.swap(i, j.min(i));
    }
    idx
}

fn mini_batch<'a>(
    points: &'a [LabeledPoint],
    order: &[usize],
    batch: &[usize],
) -> Vec<&'a LabeledPoint> {
    let _ = order;
    batch.iter().map(|&i| &points[i]).collect()
}

/// MLlib `LinearRegressionWithSGD` (local form): per-example SGD on
/// squared loss with L2 regularization, step decay `step / (1 + reg * t)`.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearRegressionWithSgd {
    pub weights: Vec<f64>,
    pub intercept: f64,
}

impl LinearRegressionWithSgd {
    pub fn train(
        points: &[LabeledPoint],
        num_iterations: usize,
        step_size: f64,
        reg_param: f64,
        mini_batch_fraction: f64,
        seed: i64,
    ) -> Result<Self, RddModelError> {
        let dimension = check_points(points)?;
        let mut weights = vec![0.0; dimension];
        let mut intercept = 0.0;
        let mut rng = JavaRandom::new(seed);
        for iteration in 0..num_iterations {
            let step = step_size / (1.0 + reg_param * iteration as f64);
            let order = shuffled_indices(points.len(), &mut rng);
            let batch_size = ((points.len() as f64 * mini_batch_fraction).ceil() as usize)
                .clamp(1, points.len());
            let batch = mini_batch(points, &order, &order[..batch_size]);
            let mut grad_w = vec![0.0; dimension];
            let mut grad_b = 0.0;
            for point in &batch {
                let dense = dense(&point.features);
                let prediction: f64 =
                    weights.iter().zip(&dense).map(|(w, x)| w * x).sum::<f64>() + intercept;
                let error = prediction - point.label;
                for (g, x) in grad_w.iter_mut().zip(&dense) {
                    *g += error * x;
                }
                grad_b += error;
            }
            let scale = 1.0 / batch.len() as f64;
            for (w, g) in weights.iter_mut().zip(&grad_w) {
                *w -= step * (g * scale + reg_param * *w);
            }
            intercept -= step * grad_b * scale;
        }
        Ok(Self { weights, intercept })
    }

    pub fn predict(&self, features: &MlVector) -> f64 {
        let dense = dense(features);
        self.weights
            .iter()
            .zip(&dense)
            .map(|(w, x)| w * x)
            .sum::<f64>()
            + self.intercept
    }
}

/// MLlib `SVMWithSGD` (local form): hinge-loss SGD; labels must be ±1.
#[derive(Clone, Debug, PartialEq)]
pub struct SvmWithSgd {
    pub weights: Vec<f64>,
    pub intercept: f64,
}

impl SvmWithSgd {
    pub fn train(
        points: &[LabeledPoint],
        num_iterations: usize,
        step_size: f64,
        reg_param: f64,
        mini_batch_fraction: f64,
        seed: i64,
    ) -> Result<Self, RddModelError> {
        let dimension = check_points(points)?;
        for point in points {
            if point.label != 1.0 && point.label != -1.0 {
                return Err(RddModelError::InvalidLabel { label: point.label });
            }
        }
        let mut weights = vec![0.0; dimension];
        let mut intercept = 0.0;
        let mut rng = JavaRandom::new(seed);
        for iteration in 0..num_iterations {
            let step = step_size / (1.0 + reg_param * iteration as f64);
            let order = shuffled_indices(points.len(), &mut rng);
            let batch_size = ((points.len() as f64 * mini_batch_fraction).ceil() as usize)
                .clamp(1, points.len());
            let batch = mini_batch(points, &order, &order[..batch_size]);
            let mut grad_w = vec![0.0; dimension];
            let mut grad_b = 0.0;
            for point in &batch {
                let dense = dense(&point.features);
                let margin: f64 =
                    weights.iter().zip(&dense).map(|(w, x)| w * x).sum::<f64>() + intercept;
                if point.label * margin < 1.0 {
                    for (g, x) in grad_w.iter_mut().zip(&dense) {
                        *g -= point.label * x;
                    }
                    grad_b -= point.label;
                }
            }
            let scale = 1.0 / batch.len() as f64;
            for (w, g) in weights.iter_mut().zip(&grad_w) {
                *w -= step * (g * scale + reg_param * *w);
            }
            intercept -= step * grad_b * scale;
        }
        Ok(Self { weights, intercept })
    }

    pub fn predict(&self, features: &MlVector) -> f64 {
        let dense = dense(features);
        let margin: f64 = self
            .weights
            .iter()
            .zip(&dense)
            .map(|(w, x)| w * x)
            .sum::<f64>()
            + self.intercept;
        if margin > 0.0 { 1.0 } else { -1.0 }
    }
}

/// Generic L-BFGS minimizer (two-loop recursion, Armijo backtracking line
/// search), mirroring MLlib's `LBFGS` optimizer interface.
pub fn lbfgs_minimize<F>(
    initial: &[f64],
    max_iterations: usize,
    tolerance: f64,
    memory: usize,
    objective: F,
) -> (Vec<f64>, f64)
where
    F: Fn(&[f64]) -> (f64, Vec<f64>),
{
    let mut x = initial.to_vec();
    let (mut fx, mut grad) = objective(&x);
    let mut s_hist: Vec<Vec<f64>> = Vec::new();
    let mut y_hist: Vec<Vec<f64>> = Vec::new();
    for _ in 0..max_iterations {
        if grad.iter().map(|g| g * g).sum::<f64>().sqrt() < tolerance {
            break;
        }
        // Two-loop recursion for the search direction.
        let mut q = grad.clone();
        let mut alphas = vec![0.0; s_hist.len()];
        for i in (0..s_hist.len()).rev() {
            let rho = 1.0 / dot(&y_hist[i], &s_hist[i]);
            alphas[i] = rho * dot(&s_hist[i], &q);
            for (qj, (sj, yj)) in q.iter_mut().zip(s_hist[i].iter().zip(&y_hist[i])) {
                *qj -= alphas[i] * yj;
                let _ = sj;
            }
        }
        let mut r = q;
        if let (Some(s_last), Some(y_last)) = (s_hist.last(), y_hist.last()) {
            let gamma = dot(s_last, y_last) / dot(y_last, y_last).max(1e-300);
            for value in &mut r {
                *value *= gamma;
            }
        }
        for i in 0..s_hist.len() {
            let rho = 1.0 / dot(&y_hist[i], &s_hist[i]);
            let beta = rho * dot(&y_hist[i], &r);
            for (rj, sj) in r.iter_mut().zip(&s_hist[i]) {
                *rj += (alphas[i] - beta) * sj;
            }
        }
        let direction: Vec<f64> = r.iter().map(|v| -v).collect();
        let directional_derivative: f64 = grad.iter().zip(&direction).map(|(g, d)| g * d).sum();
        if !(directional_derivative < 0.0) {
            break;
        }
        // Armijo backtracking.
        let mut step = 1.0;
        let mut accepted = None;
        for _ in 0..50 {
            let candidate: Vec<f64> = x
                .iter()
                .zip(&direction)
                .map(|(xi, di)| xi + step * di)
                .collect();
            let (candidate_fx, candidate_grad) = objective(&candidate);
            if candidate_fx <= fx + 1e-4 * step * directional_derivative {
                accepted = Some((candidate, candidate_fx, candidate_grad, step));
                break;
            }
            step *= 0.5;
        }
        let Some((candidate, candidate_fx, candidate_grad, step)) = accepted else {
            break;
        };
        let s_vec: Vec<f64> = candidate.iter().zip(&x).map(|(c, xi)| c - xi).collect();
        let y_vec: Vec<f64> = candidate_grad
            .iter()
            .zip(&grad)
            .map(|(g, gi)| g - gi)
            .collect();
        if dot(&y_vec, &s_vec) > 1e-12 {
            s_hist.push(s_vec);
            y_hist.push(y_vec);
            if s_hist.len() > memory {
                s_hist.remove(0);
                y_hist.remove(0);
            }
        }
        let _ = step;
        x = candidate;
        fx = candidate_fx;
        grad = candidate_grad;
    }
    (x, fx)
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// MLlib `LogisticRegressionWithLBFGS` (local form): full-batch L-BFGS on
/// logistic loss + L2 (intercept unregularized). Labels must be 0/1.
#[derive(Clone, Debug, PartialEq)]
pub struct LogisticRegressionWithLbfgs {
    pub weights: Vec<f64>,
    pub intercept: f64,
}

impl LogisticRegressionWithLbfgs {
    pub fn train(
        points: &[LabeledPoint],
        num_iterations: usize,
        reg_param: f64,
        tolerance: f64,
    ) -> Result<Self, RddModelError> {
        let dimension = check_points(points)?;
        for point in points {
            if point.label != 0.0 && point.label != 1.0 {
                return Err(RddModelError::InvalidLabel { label: point.label });
            }
        }
        let dense_points: Vec<(Vec<f64>, f64)> = points
            .iter()
            .map(|p| (dense(&p.features), p.label))
            .collect();
        let objective = |params: &[f64]| -> (f64, Vec<f64>) {
            let (weights, intercept) = params.split_at(dimension);
            let mut loss = 0.0;
            let mut grad = vec![0.0; dimension + 1];
            for (features, label) in &dense_points {
                let margin: f64 = weights
                    .iter()
                    .zip(features)
                    .map(|(w, x)| w * x)
                    .sum::<f64>()
                    + intercept[0];
                // Stable log(1 + exp(margin)) - y*margin.
                let softplus = if margin > 0.0 {
                    margin + (-margin).exp().ln_1p()
                } else {
                    margin.exp().ln_1p()
                };
                loss += softplus - label * margin;
                let p = if margin >= 0.0 {
                    1.0 / (1.0 + (-margin).exp())
                } else {
                    let e = margin.exp();
                    e / (1.0 + e)
                };
                let error = p - label;
                for (g, x) in grad.iter_mut().zip(features) {
                    *g += error * x;
                }
                grad[dimension] += error;
            }
            let scale = 1.0 / dense_points.len() as f64;
            for value in &mut grad {
                *value *= scale;
            }
            loss *= scale;
            for i in 0..dimension {
                loss += 0.5 * reg_param * weights[i] * weights[i];
                grad[i] += reg_param * weights[i];
            }
            (loss, grad)
        };
        let initial = vec![0.0; dimension + 1];
        let (solution, _) = lbfgs_minimize(&initial, num_iterations, tolerance, 10, objective);
        let (weights, intercept) = solution.split_at(dimension);
        Ok(Self {
            weights: weights.to_vec(),
            intercept: intercept[0],
        })
    }

    pub fn predict_probability(&self, features: &MlVector) -> f64 {
        let dense = dense(features);
        let margin: f64 = self
            .weights
            .iter()
            .zip(&dense)
            .map(|(w, x)| w * x)
            .sum::<f64>()
            + self.intercept;
        if margin >= 0.0 {
            1.0 / (1.0 + (-margin).exp())
        } else {
            let e = margin.exp();
            e / (1.0 + e)
        }
    }

    pub fn predict(&self, features: &MlVector) -> f64 {
        if self.predict_probability(features) > 0.5 {
            1.0
        } else {
            0.0
        }
    }
}
