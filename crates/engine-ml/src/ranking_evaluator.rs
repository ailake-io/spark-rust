//! Local ranking metrics corresponding to Spark's `RankingMetrics` and
//! `RankingEvaluator` metric calculations.
//!
//! This module operates on an in-memory batch of queries. It does not provide
//! Spark's DataFrame evaluator, distributed aggregation, schema conversion, or
//! persistence APIs.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;

/// One ranking query: ordered predictions, ground-truth items, and optionally
/// one graded relevance value for each ground-truth position.
#[derive(Clone, Debug, PartialEq)]
pub struct RankingQuery<T> {
    pub predictions: Vec<T>,
    pub labels: Vec<T>,
    /// Optional graded relevance corresponding positionally to `labels`.
    /// Empty or absent values select binary relevance, matching Spark.
    pub relevance: Option<Vec<f64>>,
}

impl<T> RankingQuery<T> {
    pub fn new(predictions: Vec<T>, labels: Vec<T>) -> Self {
        Self {
            predictions,
            labels,
            relevance: None,
        }
    }

    pub fn with_relevance(predictions: Vec<T>, labels: Vec<T>, relevance: Vec<f64>) -> Self {
        Self {
            predictions,
            labels,
            relevance: Some(relevance),
        }
    }
}

/// Errors for invalid ranking metric arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankingEvaluatorError {
    InvalidK(usize),
}

impl fmt::Display for RankingEvaluatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidK(k) => write!(f, "ranking position k must be positive, got {k}"),
        }
    }
}

impl std::error::Error for RankingEvaluatorError {}

/// Calculate Spark-compatible ranking metrics over a local set of queries.
pub struct RankingMetrics<T> {
    queries: Vec<RankingQuery<T>>,
}

impl<T: Eq + Hash> RankingMetrics<T> {
    pub fn new(queries: Vec<RankingQuery<T>>) -> Self {
        Self { queries }
    }

    /// Mean precision across queries, truncated at `k`.
    ///
    /// Spark counts every matching prediction, including duplicate predicted
    /// items, and divides by `k` even when fewer than `k` predictions exist.
    pub fn precision_at_k(&self, k: usize) -> Result<f64, RankingEvaluatorError> {
        check_k(k)?;
        Ok(self.mean(|query| {
            let labels: HashSet<&T> = query.labels.iter().collect();
            if labels.is_empty() {
                return 0.0;
            }
            let hits = query
                .predictions
                .iter()
                .take(k)
                .filter(|item| labels.contains(item))
                .count();
            hits as f64 / k as f64
        }))
    }

    /// Mean average precision across queries, using `max(prediction count,
    /// distinct label count)` as each query's ranking cutoff.
    pub fn mean_average_precision(&self) -> f64 {
        self.mean(|query| {
            let labels: HashSet<&T> = query.labels.iter().collect();
            let k = query.predictions.len().max(labels.len());
            average_precision(&query.predictions, &labels, k)
        })
    }

    /// Mean average precision truncated at `k` across queries.
    pub fn mean_average_precision_at(&self, k: usize) -> Result<f64, RankingEvaluatorError> {
        check_k(k)?;
        Ok(self.mean(|query| {
            let labels: HashSet<&T> = query.labels.iter().collect();
            average_precision(&query.predictions, &labels, k)
        }))
    }

    /// Mean normalized discounted cumulative gain across queries, truncated at
    /// `k`. Graded relevance uses Spark's gain `2^relevance - 1` and natural-log
    /// discount; binary relevance uses `1 / ln(rank + 1)`.
    pub fn ndcg_at(&self, k: usize) -> Result<f64, RankingEvaluatorError> {
        check_k(k)?;
        Ok(self.mean(|query| ndcg(query, k)))
    }

    fn mean(&self, mut metric: impl FnMut(&RankingQuery<T>) -> f64) -> f64 {
        if self.queries.is_empty() {
            // RDD.mean() used by Spark yields NaN on an empty RDD.
            return f64::NAN;
        }
        self.queries.iter().map(&mut metric).sum::<f64>() / self.queries.len() as f64
    }
}

fn check_k(k: usize) -> Result<(), RankingEvaluatorError> {
    if k == 0 {
        Err(RankingEvaluatorError::InvalidK(k))
    } else {
        Ok(())
    }
}

fn average_precision<T: Eq + Hash>(predictions: &[T], labels: &HashSet<&T>, k: usize) -> f64 {
    if labels.is_empty() {
        return 0.0;
    }
    let mut hits = 0usize;
    let mut precision_sum = 0.0;
    for (index, item) in predictions.iter().take(k).enumerate() {
        if labels.contains(item) {
            hits += 1;
            precision_sum += hits as f64 / (index + 1) as f64;
        }
    }
    precision_sum / labels.len().min(k) as f64
}

fn ndcg<T: Eq + Hash>(query: &RankingQuery<T>, k: usize) -> f64 {
    let labels: HashSet<&T> = query.labels.iter().collect();
    if labels.is_empty() {
        return 0.0;
    }
    let graded = query
        .relevance
        .as_deref()
        .filter(|values| !values.is_empty());
    // Scala's toMap(labels.zip(relevance)) keeps the last value for duplicate
    // labels. Short relevance arrays simply leave remaining labels at zero.
    let relevance_by_item: HashMap<&T, f64> = graded
        .into_iter()
        .flat_map(|values| query.labels.iter().zip(values.iter()))
        .map(|(item, value)| (item, *value))
        .collect();
    let n = query.predictions.len().max(labels.len()).min(k);
    let mut dcg = 0.0;
    let mut ideal_dcg = 0.0;
    for rank in 0..n {
        let discount = ((rank + 2) as f64).ln();
        if graded.is_some() {
            if let Some(item) = query.predictions.get(rank) {
                let relevance = relevance_by_item.get(item).copied().unwrap_or(0.0);
                dcg += (2.0_f64.powf(relevance) - 1.0) / discount;
            }
            // Match Spark's implementation: ideal DCG uses the first
            // `distinct-label-count` positions from the original label array.
            if rank < labels.len() {
                let relevance = relevance_by_item
                    .get(&query.labels[rank])
                    .copied()
                    .unwrap_or(0.0);
                ideal_dcg += (2.0_f64.powf(relevance) - 1.0) / discount;
            }
        } else {
            let gain = 1.0 / discount;
            if query
                .predictions
                .get(rank)
                .is_some_and(|item| labels.contains(item))
            {
                dcg += gain;
            }
            if rank < labels.len() {
                ideal_dcg += gain;
            }
        }
    }
    if ideal_dcg == 0.0 {
        0.0
    } else {
        dcg / ideal_dcg
    }
}
