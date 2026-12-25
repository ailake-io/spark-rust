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

// ---------------------------------------------------------------------------
// Streaming significance testing (Spark `StreamingTest`)
// ---------------------------------------------------------------------------

/// One streamed observation: label 0 = first sample, 1 = second sample
/// (Spark `BinarySample`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BinarySample {
    pub label: i32,
    pub value: f64,
}

impl BinarySample {
    pub fn new(label: i32, value: f64) -> Self {
        Self { label, value }
    }
}

/// Spark streaming test methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamingTestMethod {
    KolmogorovSmirnov,
    StudentT,
    ChiSquare,
}

impl StreamingTestMethod {
    pub fn method_name(&self) -> &'static str {
        match self {
            StreamingTestMethod::KolmogorovSmirnov => "Kolmogorov-Smirnov test",
            StreamingTestMethod::StudentT => "Student's 2-sample t-test",
            StreamingTestMethod::ChiSquare => "Chi-squared independence test",
        }
    }

    pub fn null_hypothesis(&self) -> &'static str {
        match self {
            StreamingTestMethod::KolmogorovSmirnov => "Two samples belong to the same distribution",
            StreamingTestMethod::StudentT => "Both groups have same mean",
            StreamingTestMethod::ChiSquare => {
                "the occurrence of the outcomes is statistically independent."
            }
        }
    }
}

/// Spark `StreamingTestResult(pValue, degreesOfFreedom, statistic, method, nullHypothesis)`.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamingTestResult {
    pub p_value: f64,
    pub degrees_of_freedom: f64,
    pub statistic: f64,
    pub method: String,
    pub null_hypothesis: String,
}

/// Accumulates a two-sample stream and runs significance tests on demand,
/// mirroring Spark's `StreamingTest.registerStream` semantics over local
/// batches (the first batch's result is dropped, as in Spark's peace period).
#[derive(Clone, Debug, PartialEq)]
pub struct StreamingTest {
    method: StreamingTestMethod,
    sample0: Vec<f64>,
    sample1: Vec<f64>,
}

impl StreamingTest {
    pub fn new(method: StreamingTestMethod) -> Self {
        Self {
            method,
            sample0: Vec::new(),
            sample1: Vec::new(),
        }
    }

    pub fn method(&self) -> StreamingTestMethod {
        self.method
    }

    pub fn register_sample(&mut self, sample: BinarySample) -> Result<(), RddModelError> {
        if !sample.value.is_finite() {
            return Err(RddModelError::InvalidLabel {
                label: sample.value,
            });
        }
        match sample.label {
            0 => self.sample0.push(sample.value),
            1 => self.sample1.push(sample.value),
            label => {
                return Err(RddModelError::InvalidLabel {
                    label: label as f64,
                });
            }
        }
        Ok(())
    }

    pub fn register_batch(&mut self, batch: &[BinarySample]) -> Result<(), RddModelError> {
        for sample in batch {
            self.register_sample(*sample)?;
        }
        Ok(())
    }

    /// Feed batches with a sliding window over the last `window_batches`
    /// batches (Spark `registerStream` window semantics): a result is
    /// emitted per batch once the window is full, with the first overall
    /// result dropped as Spark's peace period. Window samples replace
    /// (not accumulate into) the test state for each emission.
    pub fn run_windowed(
        &mut self,
        batches: &[Vec<BinarySample>],
        window_batches: usize,
    ) -> Result<Vec<StreamingTestResult>, RddModelError> {
        if window_batches == 0 {
            return Err(RddModelError::InvalidParameter(
                "window_batches must be positive".to_string(),
            ));
        }
        let mut results = Vec::new();
        let mut emitted = 0_usize;
        for end in window_batches..=batches.len() {
            let start = end - window_batches;
            let saved0 = std::mem::take(&mut self.sample0);
            let saved1 = std::mem::take(&mut self.sample1);
            for batch in &batches[start..end] {
                self.register_batch(batch)?;
            }
            let result = self.test();
            self.sample0 = saved0;
            self.sample1 = saved1;
            let result = result?;
            emitted += 1;
            if emitted > 1 {
                results.push(result);
            }
        }
        Ok(results)
    }

    /// Timed sliding windows over timestamped batches (Spark streaming
    /// window semantics): emissions at every `slide_ms` boundary using
    /// samples with timestamps in `(end - window_ms, end]`; the first
    /// emission is dropped as Spark's peace period. Accumulated state
    /// is not modified.
    pub fn run_timed_windows(
        &self,
        timed_batches: &[(u64, Vec<BinarySample>)],
        window_ms: u64,
        slide_ms: u64,
    ) -> Result<Vec<StreamingTestResult>, RddModelError> {
        if window_ms == 0 || slide_ms == 0 {
            return Err(RddModelError::InvalidParameter(
                "window_ms and slide_ms must be positive".to_string(),
            ));
        }
        let mut tester = StreamingTest::new(self.method);
        let mut results = Vec::new();
        let mut emitted = 0_usize;
        if timed_batches.is_empty() {
            return Ok(results);
        }
        let last_time = timed_batches.iter().map(|(t, _)| *t).max().unwrap_or(0);
        let mut end = slide_ms;
        while end <= last_time {
            let window_start = end.saturating_sub(window_ms);
            let mut window_tester = StreamingTest::new(self.method);
            for (time, batch) in timed_batches {
                if *time > window_start && *time <= end {
                    window_tester.register_batch(batch)?;
                }
            }
            tester = window_tester;
            if let Ok(result) = tester.test() {
                emitted += 1;
                if emitted > 1 {
                    results.push(result);
                }
            }
            match end.checked_add(slide_ms) {
                Some(next) => end = next,
                None => break,
            }
        }
        Ok(results)
    }

    /// Feed batches like a DStream; returns one result per batch after the
    /// first (Spark drops the first result as a "peace period").
    pub fn run_batches(
        &mut self,
        batches: &[Vec<BinarySample>],
    ) -> Result<Vec<StreamingTestResult>, RddModelError> {
        let mut results = Vec::new();
        for (index, batch) in batches.iter().enumerate() {
            self.register_batch(batch)?;
            if index > 0 {
                results.push(self.test()?);
            }
        }
        Ok(results)
    }

    pub fn test(&self) -> Result<StreamingTestResult, RddModelError> {
        if self.sample0.len() < 2 || self.sample1.len() < 2 {
            return Err(RddModelError::InvalidParameter(
                "streaming test requires at least 2 samples per group".to_string(),
            ));
        }
        let (statistic, degrees_of_freedom, p_value) = match self.method {
            StreamingTestMethod::KolmogorovSmirnov => {
                let (d, p) = two_sample_ks(&self.sample0, &self.sample1);
                (d, f64::NAN, p)
            }
            StreamingTestMethod::StudentT => welch_t_test(&self.sample0, &self.sample1),
            StreamingTestMethod::ChiSquare => self.chi_square_2x2(),
        };
        Ok(StreamingTestResult {
            p_value: p_value.clamp(0.0, 1.0),
            degrees_of_freedom,
            statistic,
            method: self.method.method_name().to_string(),
            null_hypothesis: self.method.null_hypothesis().to_string(),
        })
    }

    fn chi_square_2x2(&self) -> (f64, f64, f64) {
        // Local interpretation: independence of label and (value <= overall mean).
        let all: Vec<f64> = self.sample0.iter().chain(&self.sample1).copied().collect();
        let mean = all.iter().sum::<f64>() / all.len() as f64;
        let count = |sample: &[f64], below: bool| {
            sample.iter().filter(|v| (**v <= mean) == below).count() as f64
        };
        let table = [
            [count(&self.sample0, true), count(&self.sample0, false)],
            [count(&self.sample1, true), count(&self.sample1, false)],
        ];
        let row_totals: Vec<f64> = table.iter().map(|r| r.iter().sum()).collect();
        let col_totals: Vec<f64> = (0..2).map(|c| table[0][c] + table[1][c]).collect();
        let total: f64 = row_totals.iter().sum();
        let mut statistic = 0.0;
        for i in 0..2 {
            for j in 0..2 {
                let expected = row_totals[i] * col_totals[j] / total.max(1.0);
                if expected > 0.0 {
                    let diff = table[i][j] - expected;
                    statistic += diff * diff / expected;
                }
            }
        }
        let p_value = gamma_q(0.5, statistic / 2.0);
        (statistic, 1.0, p_value)
    }
}

fn two_sample_ks(a: &[f64], b: &[f64]) -> (f64, f64) {
    let mut sorted_a = a.to_vec();
    let mut sorted_b = b.to_vec();
    sorted_a.sort_by(|x, y| x.total_cmp(y));
    sorted_b.sort_by(|x, y| x.total_cmp(y));
    let mut pooled: Vec<f64> = sorted_a.iter().chain(&sorted_b).copied().collect();
    pooled.sort_by(|x, y| x.total_cmp(y));
    pooled.dedup_by(|x, y| *x == *y);
    let mut d = 0.0_f64;
    let mut d_int: i64 = 0;
    for &value in &pooled {
        let ca = sorted_a.partition_point(|x| *x <= value) as i64;
        let cb = sorted_b.partition_point(|x| *x <= value) as i64;
        let fa = ca as f64 / sorted_a.len() as f64;
        let fb = cb as f64 / sorted_b.len() as f64;
        d = d.max((fa - fb).abs());
        d_int = d_int.max((ca * b.len() as i64 - cb * a.len() as i64).abs());
    }
    // Exact finite-sample p-value via the lattice-path DP over
    // empirical-CDF walks (ties handled by constraining only distinct-
    // value boundaries), mirroring Apache Commons Math's exact
    // two-sample KS computation; falls back to the asymptotic
    // Kolmogorov distribution with Stephens' correction for large
    // samples.
    if a.len() <= 200 && b.len() <= 200 {
        let mut boundaries: Vec<usize> = Vec::new();
        let mut cumulative = 0_usize;
        let mut idx = 0_usize;
        let mut sorted_pooled = pooled.clone();
        sorted_pooled.sort_by(|x, y| x.total_cmp(y));
        while idx < sorted_pooled.len() {
            let value = sorted_pooled[idx];
            while idx < sorted_pooled.len() && sorted_pooled[idx] == value {
                idx += 1;
                cumulative += 1;
            }
            boundaries.push(cumulative);
        }
        if let Some(p) = exact_two_sample_ks_p(a.len(), b.len(), d_int, &boundaries) {
            return (d, p);
        }
    }
    let n_eff = (a.len() * b.len()) as f64 / (a.len() + b.len()) as f64;
    let root = n_eff.sqrt();
    let lambda = (root + 0.12 + 0.11 / root) * d;
    (d, kolmogorov_q(lambda))
}

/// Exact two-sample KS p-value P(D* >= d) by lattice-path DP over
/// empirical CDF walks. Paths are counted with the strict boundary
/// |i/n - j/m| < d (compared in integer arithmetic as
/// |i*m - j*n| < d*n*m), which matches brute-force enumeration.
fn exact_two_sample_ks_p(n: usize, m: usize, d_int: i64, boundaries: &[usize]) -> Option<f64> {
    if n == 0 || m == 0 {
        return None;
    }
    let threshold = d_int;
    let boundary_set: std::collections::BTreeSet<usize> = boundaries.iter().copied().collect();
    let mut prev = vec![0.0_f64; m + 1];
    let mut curr = vec![0.0_f64; m + 1];
    for i in 0..=n {
        for j in 0..=m {
            if i == 0 && j == 0 {
                curr[j] = 1.0;
                continue;
            }
            // The band constraint applies only at distinct-value
            // boundaries (prefix sums of the pooled sample).
            let inside = !boundary_set.contains(&(i + j))
                || ((i * m) as i64 - (j * n) as i64).abs() < threshold;
            let value = if !inside {
                0.0
            } else {
                let total = (i + j) as f64;
                let mut p = 0.0;
                if i > 0 {
                    p += (i as f64 / total) * prev[j];
                }
                if j > 0 {
                    p += (j as f64 / total) * curr[j - 1];
                }
                p
            };
            curr[j] = value;
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    Some((1.0 - prev[m]).clamp(0.0, 1.0))
}

fn kolmogorov_q(lambda: f64) -> f64 {
    if lambda <= 0.0 {
        return 1.0;
    }
    let mut sum = 0.0;
    for k in 1..=100 {
        let term =
            2.0 * (-1.0f64).powi(k - 1) * (-2.0 * (k as f64).powi(2) * lambda * lambda).exp();
        sum += term;
        if term.abs() < 1e-15 {
            break;
        }
    }
    sum.clamp(0.0, 1.0)
}

fn welch_t_test(a: &[f64], b: &[f64]) -> (f64, f64, f64) {
    let mean = |xs: &[f64]| xs.iter().sum::<f64>() / xs.len() as f64;
    let variance = |xs: &[f64], m: f64| {
        xs.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (xs.len() - 1) as f64
    };
    let (mean_a, mean_b) = (mean(a), mean(b));
    let (var_a, var_b) = (variance(a, mean_a), variance(b, mean_b));
    let (n_a, n_b) = (a.len() as f64, b.len() as f64);
    let denominator = (var_a / n_a + var_b / n_b).sqrt();
    if denominator == 0.0 {
        return (
            mean_a - mean_b,
            f64::INFINITY,
            if mean_a == mean_b { 1.0 } else { 0.0 },
        );
    }
    let t = (mean_a - mean_b) / denominator;
    let numerator = (var_a / n_a + var_b / n_b).powi(2);
    let df =
        numerator / ((var_a / n_a).powi(2) / (n_a - 1.0) + (var_b / n_b).powi(2) / (n_b - 1.0));
    // Two-sided p-value via regularized incomplete beta: I_{df/(df+t^2)}(df/2, 1/2).
    let x = df / (df + t * t);
    let p_value = regularized_incomplete_beta(df / 2.0, 0.5, x);
    (t, df, p_value)
}

/// Two-sided Student's t p-value `P(|T| > |t|)` with `dof` degrees of freedom.
pub fn student_t_two_sided_p_value(t: f64, dof: f64) -> f64 {
    if t.is_nan() || dof <= 0.0 {
        return f64::NAN;
    }
    regularized_incomplete_beta(dof / 2.0, 0.5, dof / (dof + t * t))
}

fn regularized_incomplete_beta(a: f64, b: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }
    let bt = (ln_gamma(a + b) - ln_gamma(a) - ln_gamma(b) + a * x.ln() + b * (1.0 - x).ln()).exp();
    if x < (a + 1.0) / (a + b + 2.0) {
        bt * beta_continued_fraction(a, b, x) / a
    } else {
        1.0 - bt * beta_continued_fraction(b, a, 1.0 - x) / b
    }
}

fn beta_continued_fraction(a: f64, b: f64, x: f64) -> f64 {
    let max_iter = 200;
    let eps = 3e-14;
    let fp_min = 1e-300;
    let mut qab = a + b;
    let mut qap = a + 1.0;
    let mut qam = a - 1.0;
    let mut c = 1.0;
    let mut d = 1.0 - qab * x / qap;
    if d.abs() < fp_min {
        d = fp_min;
    }
    d = 1.0 / d;
    let mut h = d;
    for m in 1..=max_iter {
        let m_f = m as f64;
        let mut del = h;
        // even step
        let aa = m_f * (b - m_f) * x / ((qam + 2.0 * m_f) * (a + 2.0 * m_f));
        d = 1.0 + aa * d;
        if d.abs() < fp_min {
            d = fp_min;
        }
        c = 1.0 + aa / c;
        if c.abs() < fp_min {
            c = fp_min;
        }
        d = 1.0 / d;
        del = d * c;
        h *= del;
        // odd step
        let aa = -(a + m_f) * (qab + m_f) * x / ((a + 2.0 * m_f) * (qap + 2.0 * m_f));
        d = 1.0 + aa * d;
        if d.abs() < fp_min {
            d = fp_min;
        }
        c = 1.0 + aa / c;
        if c.abs() < fp_min {
            c = fp_min;
        }
        d = 1.0 / d;
        del = d * c;
        h *= del;
        if (del - 1.0).abs() < eps {
            break;
        }
    }
    h
}

fn ln_gamma(x: f64) -> f64 {
    // Lanczos approximation.
    const COEFF: [f64; 9] = [
        0.99999999999980993,
        676.5203681218851,
        -1259.1392167224028,
        771.32342877765313,
        -176.61502916214059,
        12.507343278686905,
        -0.13857109526572012,
        9.9843695780195716e-6,
        1.5056327351493116e-7,
    ];
    if x < 0.5 {
        // Reflection formula.
        return (std::f64::consts::PI / (std::f64::consts::PI * x).sin()).ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let mut acc = COEFF[0];
    for (i, coeff) in COEFF.iter().enumerate().skip(1) {
        acc += coeff / (x + i as f64);
    }
    let t = x + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + acc.ln()
}

fn gamma_q(s: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 1.0;
    }
    if x < s + 1.0 {
        // Series representation for P(s, x); Q = 1 - P.
        let mut ap = s;
        let mut sum = 1.0 / s;
        let mut del = sum;
        for _ in 0..1000 {
            ap += 1.0;
            del *= x / ap;
            sum += del;
            if del.abs() < sum.abs() * 1e-14 {
                break;
            }
        }
        let p = sum * (-x + s * x.ln() - ln_gamma(s)).exp();
        (1.0 - p).clamp(0.0, 1.0)
    } else {
        // Continued fraction for Q(s, x) directly.
        let fp_min = 1e-300;
        let mut b = x + 1.0 - s;
        let mut c = 1.0 / fp_min;
        let mut d = 1.0 / b.max(fp_min);
        let mut h = d;
        for i in 1..1000 {
            let an = -(i as f64) * (i as f64 - s);
            b += 2.0;
            d = an * d + b;
            if d.abs() < fp_min {
                d = fp_min;
            }
            c = b + an / c;
            if c.abs() < fp_min {
                c = fp_min;
            }
            d = 1.0 / d;
            let del = d * c;
            h *= del;
            if (del - 1.0).abs() < 1e-14 {
                break;
            }
        }
        ((-x + s * x.ln() - ln_gamma(s)).exp() * h).clamp(0.0, 1.0)
    }
}
