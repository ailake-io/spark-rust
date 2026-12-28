//! Partition-parallel streaming MLlib training accumulators.
//!
//! Each estimator reduces each partition into compact sufficient statistics
//! (`O(d^2)` for TSQR LinearRegression, `O(k * d)` for KMeans Lloyd passes,
//! `O(C * d)` for NaiveBayes) without materializing the full dataset in
//! driver memory, then merges partition summaries associatively to produce
//! the exact Spark MLlib model.

use std::collections::BTreeMap;

use crate::kmeans_parallel;
use crate::linear_regression::{GivensQr, MAX_FEATURES};
use crate::{
    KMeansConfig, KMeansDistanceMeasure, KMeansError, KMeansModel, LinearRegression,
    LinearRegressionError, LinearRegressionModel, MlVector, NaiveBayesConfig, NaiveBayesError,
    NaiveBayesModel, NaiveBayesModelType, accumulate_vector_counts, closest_centroid_with,
    cosine_distance_dense, for_each_nonzero, l2_norm, squared_distance_dense,
    validate_bernoulli_vector, validate_finite_vector, validate_multinomial_vector,
};

/// Tall-Skinny QR (TSQR) sufficient-statistics accumulator for partition-parallel
/// streaming `LinearRegression` training.
///
/// Memory per partition is strictly `O(d^2)` where `d` is the feature dimension,
/// independent of the number of rows `N`. Merging two summaries stacks their
/// upper-triangular `(R, Q^T y)` factors via Givens rotations and produces the
/// exact least-squares / Ridge solution of the concatenated partitions.
#[derive(Clone, Debug)]
pub struct LinearRegressionPartitionSummary {
    fit_intercept: bool,
    feature_count: Option<usize>,
    qr: Option<GivensQr>,
    total_weight: f64,
    usable_rows: usize,
    total_rows: usize,
    x_mean: Vec<f64>,
    x_m2: Vec<f64>,
    y_mean: f64,
    y_m2: f64,
}

impl LinearRegressionPartitionSummary {
    pub fn new(fit_intercept: bool) -> Self {
        Self {
            fit_intercept,
            feature_count: None,
            qr: None,
            total_weight: 0.0,
            usable_rows: 0,
            total_rows: 0,
            x_mean: Vec::new(),
            x_m2: Vec::new(),
            y_mean: 0.0,
            y_m2: 0.0,
        }
    }

    pub fn push(
        &mut self,
        vector: &MlVector,
        label: f64,
        weight: f64,
    ) -> Result<(), LinearRegressionError> {
        let row = self.total_rows;
        self.total_rows += 1;

        let feature_count = match self.feature_count {
            Some(expected) => {
                if vector.size() != expected {
                    return Err(LinearRegressionError::DimensionMismatch {
                        row,
                        expected,
                        actual: vector.size(),
                    });
                }
                expected
            }
            None => {
                let d = vector.size();
                if d > MAX_FEATURES {
                    return Err(LinearRegressionError::TooManyFeatures {
                        features: d,
                        max: MAX_FEATURES,
                    });
                }
                let dim = if self.fit_intercept { d + 1 } else { d };
                self.feature_count = Some(d);
                self.qr = Some(GivensQr::new(dim));
                self.x_mean = vec![0.0_f64; d];
                self.x_m2 = vec![0.0_f64; d];
                d
            }
        };

        if !label.is_finite() {
            return Err(LinearRegressionError::NonFiniteValue {
                field: "label",
                row,
                index: None,
            });
        }
        if !weight.is_finite() || weight < 0.0 {
            return Err(LinearRegressionError::InvalidWeight { row, weight });
        }
        let non_finite_index = match vector {
            MlVector::Dense(values) => values.iter().position(|v| !v.is_finite()),
            MlVector::Sparse(sparse) => sparse
                .indices()
                .iter()
                .zip(sparse.values())
                .find_map(|(&index, v)| (!v.is_finite()).then_some(index)),
        };
        if let Some(index) = non_finite_index {
            return Err(LinearRegressionError::NonFiniteValue {
                field: "feature",
                row,
                index: Some(index),
            });
        }

        self.total_weight += weight;
        if weight == 0.0 {
            return Ok(());
        }
        let dy = label - self.y_mean;
        self.y_mean += (weight / self.total_weight) * dy;
        self.y_m2 += weight * dy * (label - self.y_mean);

        let dense_vals = vector.to_dense();
        for j in 0..feature_count {
            let dx = dense_vals[j] - self.x_mean[j];
            self.x_mean[j] += (weight / self.total_weight) * dx;
            self.x_m2[j] += weight * dx * (dense_vals[j] - self.x_mean[j]);
        }

        let scale = weight.sqrt();
        let dim = if self.fit_intercept {
            feature_count + 1
        } else {
            feature_count
        };
        let mut design_row = vec![0.0; dim];
        for (index, value) in dense_vals.iter().enumerate() {
            design_row[index] = value * scale;
        }
        if self.fit_intercept {
            design_row[feature_count] = scale;
        }
        let scaled_label = label * scale;
        if !scaled_label.is_finite() || design_row.iter().any(|v| !v.is_finite()) {
            return Err(LinearRegressionError::NumericalOverflow);
        }
        self.qr
            .as_mut()
            .expect("qr initialized with feature_count")
            .push_row(&mut design_row, scaled_label);
        self.usable_rows += 1;
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), LinearRegressionError> {
        if self.fit_intercept != other.fit_intercept {
            return Err(LinearRegressionError::NumericalOverflow);
        }
        let Some(other_d) = other.feature_count else {
            return Ok(());
        };
        let other_qr = other.qr.as_ref().expect("other qr");
        match self.feature_count {
            None => {
                self.feature_count = Some(other_d);
                self.qr = Some(other_qr.clone());
                self.total_weight = other.total_weight;
                self.usable_rows = other.usable_rows;
                self.total_rows = other.total_rows;
                self.x_mean = other.x_mean.clone();
                self.x_m2 = other.x_m2.clone();
                self.y_mean = other.y_mean;
                self.y_m2 = other.y_m2;
            }
            Some(self_d) => {
                if self_d != other_d {
                    return Err(LinearRegressionError::DimensionMismatch {
                        row: self.total_rows,
                        expected: self_d,
                        actual: other_d,
                    });
                }
                self.qr.as_mut().expect("self qr").merge(other_qr);
                // Chan's parallel weighted variance merge for exact population std
                let w_a = self.total_weight;
                let w_b = other.total_weight;
                let w_ab = w_a + w_b;
                if w_b > 0.0 {
                    if w_a == 0.0 {
                        self.x_mean = other.x_mean.clone();
                        self.x_m2 = other.x_m2.clone();
                        self.y_mean = other.y_mean;
                        self.y_m2 = other.y_m2;
                    } else {
                        let dy = other.y_mean - self.y_mean;
                        self.y_mean += dy * (w_b / w_ab);
                        self.y_m2 += other.y_m2 + dy * dy * (w_a * w_b / w_ab);
                        for j in 0..self_d {
                            let dx = other.x_mean[j] - self.x_mean[j];
                            self.x_mean[j] += dx * (w_b / w_ab);
                            self.x_m2[j] += other.x_m2[j] + dx * dx * (w_a * w_b / w_ab);
                        }
                    }
                }
                self.total_weight = w_ab;
                self.usable_rows += other.usable_rows;
                self.total_rows += other.total_rows;
            }
        }
        Ok(())
    }

    pub fn finalize(
        &self,
        estimator: &LinearRegression,
    ) -> Result<LinearRegressionModel, LinearRegressionError> {
        let Some(feature_count) = self.feature_count else {
            return Err(LinearRegressionError::EmptyInput);
        };
        if !self.total_weight.is_finite() {
            return Err(LinearRegressionError::WeightSumOverflow);
        }
        if self.total_weight == 0.0 || self.usable_rows == 0 {
            return Err(LinearRegressionError::ZeroTotalWeight);
        }
        let mut qr = self.qr.clone().expect("qr initialized");
        let dim = if self.fit_intercept {
            feature_count + 1
        } else {
            feature_count
        };
        if estimator.reg_param() > 0.0 {
            let y_std = (self.y_m2 / self.total_weight).max(0.0).sqrt();
            let effective_reg = if y_std > 0.0 {
                estimator.reg_param() / y_std
            } else {
                estimator.reg_param()
            };
            let base_penalty = (self.total_weight * effective_reg).sqrt();
            for feature in 0..feature_count {
                let feat_scale = if estimator.standardization() {
                    (self.x_m2[feature] / self.total_weight).max(0.0).sqrt()
                } else {
                    1.0
                };
                let penalty = base_penalty * feat_scale;
                if penalty > 0.0 {
                    let mut row = vec![0.0; dim];
                    row[feature] = penalty;
                    qr.push_row(&mut row, 0.0);
                }
            }
        }
        let solution = qr.solve()?;
        if solution.iter().any(|v| !v.is_finite()) {
            return Err(LinearRegressionError::NumericalOverflow);
        }
        let coefficients = solution[..feature_count].to_vec();
        let intercept = if self.fit_intercept {
            solution[feature_count]
        } else {
            0.0
        };
        Ok(LinearRegressionModel::from_solved(coefficients, intercept))
    }
}

/// Bounded per-partition initialization sample for streaming distributed `KMeans`.
///
/// For small partitions/datasets (total rows `<= max_samples`), preserves every
/// point in partition order so Spark's seeded `k-means||` / `random`
/// initialization matches Spark 4.3.0 identically. Above the cap, switches to
/// deterministic Vitter reservoir sampling per partition so driver memory
/// stays strictly bounded.
#[derive(Clone, Debug)]
pub struct KMeansInitPartitionSample {
    partition_id: usize,
    max_samples: usize,
    dimension: Option<usize>,
    total_rows: usize,
    rng_state: u64,
    samples: Vec<Vec<f64>>,
}

impl KMeansInitPartitionSample {
    pub fn new(partition_id: usize, seed: u64, max_samples: usize) -> Self {
        let state = seed
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add((partition_id as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9))
            ^ 0x94D0_49BB_1331_11EB;
        Self {
            partition_id,
            max_samples: max_samples.max(1),
            dimension: None,
            total_rows: 0,
            rng_state: if state == 0 { 1 } else { state },
            samples: Vec::new(),
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng_state = x;
        x
    }

    pub fn push(&mut self, point: &MlVector) -> Result<(), KMeansError> {
        let sample_idx = self.total_rows;
        self.total_rows += 1;
        let dim = match self.dimension {
            Some(expected) => {
                if point.size() != expected {
                    return Err(KMeansError::DimensionMismatch {
                        sample: sample_idx,
                        expected,
                        actual: point.size(),
                    });
                }
                expected
            }
            None => {
                self.dimension = Some(point.size());
                point.size()
            }
        };
        let dense = point.to_dense();
        debug_assert_eq!(dense.len(), dim);
        if let Some(index) = dense.iter().position(|v| !v.is_finite()) {
            return Err(KMeansError::NonFiniteInput {
                sample: sample_idx,
                index,
            });
        }
        if self.samples.len() < self.max_samples {
            self.samples.push(dense);
        } else {
            let slot = (self.next_u64() as usize) % self.total_rows;
            if slot < self.max_samples {
                self.samples[slot] = dense;
            }
        }
        Ok(())
    }

    pub fn dimension(&self) -> Option<usize> {
        self.dimension
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn partition_id(&self) -> usize {
        self.partition_id
    }

    /// Merge partition samples and initialize centroids with Spark's seeded
    /// `k-means||` or `random` initializer.
    pub fn init_centroids(
        mut partitions: Vec<Self>,
        config: &KMeansConfig,
    ) -> Result<(usize, usize, Vec<Vec<f64>>), KMeansError> {
        partitions.sort_by_key(|p| p.partition_id);
        let mut total_rows = 0usize;
        let mut dimension: Option<usize> = None;
        let mut merged_samples: Vec<Vec<f64>> = Vec::new();
        for part in partitions {
            if part.total_rows == 0 {
                continue;
            }
            let part_dim = part.dimension.expect("non-empty partition has dimension");
            match dimension {
                None => dimension = Some(part_dim),
                Some(expected) if expected != part_dim => {
                    return Err(KMeansError::DimensionMismatch {
                        sample: total_rows,
                        expected,
                        actual: part_dim,
                    });
                }
                Some(_) => {}
            }
            total_rows += part.total_rows;
            merged_samples.extend(part.samples);
        }
        if total_rows == 0 {
            return Err(KMeansError::EmptyInput);
        }
        if config.k() == 0 {
            return Err(KMeansError::InvalidClusterCount(config.k()));
        }
        if config.k() > total_rows {
            return Err(KMeansError::ClusterCountExceedsSamples {
                clusters: config.k(),
                samples: total_rows,
            });
        }
        if !config.tolerance().is_finite() || config.tolerance() < 0.0 {
            return Err(KMeansError::InvalidTolerance);
        }
        let dim = dimension.expect("non-empty dataset has dimension");
        let effective_parts = config.partitions_or_one().min(merged_samples.len()).max(1);
        let seed = config.seed() as i64;
        let centroids = if config.is_init_random() {
            kmeans_parallel::init_random(&merged_samples, config.k(), seed, effective_parts)
        } else {
            kmeans_parallel::init_parallel(
                &merged_samples,
                config.k(),
                seed,
                config.init_steps_count(),
                effective_parts,
            )
        };
        Ok((dim, total_rows, centroids))
    }
}

/// Partition-level sufficient statistics for one Lloyd iteration (or cost pass)
/// of distributed `KMeans`. Memory is strictly `O(k * d)`.
#[derive(Clone, Debug)]
pub struct KMeansPartitionStats {
    measure: KMeansDistanceMeasure,
    dimension: usize,
    sums: Vec<Vec<f64>>,
    counts: Vec<usize>,
    cost: f64,
    sample_count: usize,
}

impl KMeansPartitionStats {
    pub fn new(k: usize, dimension: usize, measure: KMeansDistanceMeasure) -> Self {
        Self {
            measure,
            dimension,
            sums: vec![vec![0.0; dimension]; k],
            counts: vec![0; k],
            cost: 0.0,
            sample_count: 0,
        }
    }

    pub fn push(&mut self, point: &MlVector, centroids: &[Vec<f64>]) -> Result<(), KMeansError> {
        let sample = self.sample_count;
        if point.size() != self.dimension {
            return Err(KMeansError::DimensionMismatch {
                sample,
                expected: self.dimension,
                actual: point.size(),
            });
        }
        let dense = point.to_dense();
        if let Some(index) = dense.iter().position(|v| !v.is_finite()) {
            return Err(KMeansError::NonFiniteInput { sample, index });
        }
        let (cluster, dist) = closest_centroid_with(&dense, centroids, self.measure)?;
        self.counts[cluster] += 1;
        self.cost += dist;
        self.sample_count += 1;
        if self.measure == KMeansDistanceMeasure::Cosine {
            let norm = l2_norm(&dense);
            if norm > 0.0 {
                for (sum, value) in self.sums[cluster].iter_mut().zip(&dense) {
                    *sum += *value / norm;
                }
            }
        } else {
            for (sum, value) in self.sums[cluster].iter_mut().zip(&dense) {
                *sum += value;
            }
        }
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) {
        for (dst_sum, src_sum) in self.sums.iter_mut().zip(&other.sums) {
            for (a, b) in dst_sum.iter_mut().zip(src_sum) {
                *a += *b;
            }
        }
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += *b;
        }
        self.cost += other.cost;
        self.sample_count += other.sample_count;
    }

    pub fn cost(&self) -> f64 {
        self.cost
    }

    /// Compute updated centroids and maximum centroid shift for this Lloyd step.
    pub fn next_centroids(
        &self,
        previous: &[Vec<f64>],
    ) -> Result<(Vec<Vec<f64>>, f64), KMeansError> {
        let k = previous.len();
        let mut updated = Vec::with_capacity(k);
        let mut largest_movement = 0.0_f64;
        for cluster in 0..k {
            if self.counts[cluster] == 0 {
                updated.push(previous[cluster].clone());
                continue;
            }
            let scale = 1.0 / self.counts[cluster] as f64;
            let mut center = self.sums[cluster]
                .iter()
                .map(|sum| sum * scale)
                .collect::<Vec<_>>();
            if self.measure == KMeansDistanceMeasure::Cosine {
                let norm = l2_norm(&center);
                if norm > 0.0 {
                    for value in &mut center {
                        *value /= norm;
                    }
                }
            }
            let movement = match self.measure {
                KMeansDistanceMeasure::Euclidean => {
                    squared_distance_dense(&previous[cluster], &center)?.sqrt()
                }
                KMeansDistanceMeasure::Cosine => {
                    cosine_distance_dense(&previous[cluster], &center)?
                }
            };
            largest_movement = largest_movement.max(movement);
            updated.push(center);
        }
        Ok((updated, largest_movement))
    }

    pub fn finalize_model(
        config: &KMeansConfig,
        centroids: Vec<Vec<f64>>,
        iterations: usize,
        training_cost: f64,
    ) -> Result<KMeansModel, KMeansError> {
        if !training_cost.is_finite() {
            return Err(KMeansError::NonFiniteDistance);
        }
        Ok(KMeansModel::from_distributed(
            config.seed(),
            config.distance_measure(),
            centroids.into_iter().map(MlVector::Dense).collect(),
            iterations,
            training_cost,
        ))
    }
}

/// Single-pass partition-parallel sufficient statistics for distributed
/// `NaiveBayes` (`multinomial`, `bernoulli`, `complement`, `gaussian`).
/// Memory is strictly `O(C * d)`.
#[derive(Clone, Debug)]
pub struct NaiveBayesPartitionStats {
    config: NaiveBayesConfig,
    dimension: Option<usize>,
    total_samples: usize,
    /// Map from canonical `label.to_bits()` to `(sample_count, feature_sums, feature_sq_sums)`.
    classes: BTreeMap<u64, (f64, Vec<f64>, Vec<f64>)>,
}

impl NaiveBayesPartitionStats {
    pub fn new(config: NaiveBayesConfig) -> Result<Self, NaiveBayesError> {
        if !config.smoothing().is_finite() || config.smoothing() < 0.0 {
            return Err(NaiveBayesError::InvalidSmoothing);
        }
        Ok(Self {
            config,
            dimension: None,
            total_samples: 0,
            classes: BTreeMap::new(),
        })
    }

    pub fn push(&mut self, vector: &MlVector, label: f64) -> Result<(), NaiveBayesError> {
        let sample = self.total_samples;
        let dim = match self.dimension {
            Some(expected) => {
                if vector.size() != expected {
                    return Err(NaiveBayesError::DimensionMismatch {
                        sample,
                        expected,
                        actual: vector.size(),
                    });
                }
                expected
            }
            None => {
                self.dimension = Some(vector.size());
                vector.size()
            }
        };
        match self.config.model_type() {
            NaiveBayesModelType::Multinomial | NaiveBayesModelType::Complement => {
                validate_multinomial_vector(vector, sample)?;
            }
            NaiveBayesModelType::Bernoulli => {
                validate_bernoulli_vector(vector, sample)?;
            }
            NaiveBayesModelType::Gaussian => {
                validate_finite_vector(vector, sample)?;
            }
        }
        if !label.is_finite() {
            return Err(NaiveBayesError::NonFiniteLabel { sample });
        }
        let normalized_label = if label == 0.0 { 0.0 } else { label };
        let key = normalized_label.to_bits();
        let entry = self.classes.entry(key).or_insert_with(|| {
            let sq = if self.config.model_type() == NaiveBayesModelType::Gaussian {
                vec![0.0; dim]
            } else {
                Vec::new()
            };
            (0.0, vec![0.0; dim], sq)
        });
        entry.0 += 1.0;
        accumulate_vector_counts(vector, &mut entry.1)?;
        if self.config.model_type() == NaiveBayesModelType::Gaussian {
            for_each_nonzero(vector, |index, value| {
                entry.2[index] += value * value;
            });
        }
        if !entry.0.is_finite() || entry.1.iter().any(|v| !v.is_finite()) {
            return Err(NaiveBayesError::NonFiniteCounts);
        }
        self.total_samples += 1;
        Ok(())
    }

    pub fn merge(&mut self, other: Self) -> Result<(), NaiveBayesError> {
        let Some(other_dim) = other.dimension else {
            return Ok(());
        };
        match self.dimension {
            None => {
                self.dimension = Some(other_dim);
                self.total_samples = other.total_samples;
                self.classes = other.classes;
                return Ok(());
            }
            Some(expected) if expected != other_dim => {
                return Err(NaiveBayesError::DimensionMismatch {
                    sample: self.total_samples,
                    expected,
                    actual: other_dim,
                });
            }
            Some(_) => {}
        }
        self.total_samples += other.total_samples;
        for (key, (count, sums, sq)) in other.classes {
            let entry = self.classes.entry(key).or_insert_with(|| {
                let empty_sq = if self.config.model_type() == NaiveBayesModelType::Gaussian {
                    vec![0.0; other_dim]
                } else {
                    Vec::new()
                };
                (0.0, vec![0.0; other_dim], empty_sq)
            });
            entry.0 += count;
            for (a, b) in entry.1.iter_mut().zip(sums) {
                *a += b;
            }
            for (a, b) in entry.2.iter_mut().zip(sq) {
                *a += b;
            }
            if !entry.0.is_finite() || entry.1.iter().any(|v| !v.is_finite()) {
                return Err(NaiveBayesError::NonFiniteCounts);
            }
        }
        Ok(())
    }

    pub fn finalize(self) -> Result<NaiveBayesModel, NaiveBayesError> {
        let Some(dimension) = self.dimension else {
            return Err(NaiveBayesError::EmptyInput);
        };
        if self.total_samples == 0 || self.classes.is_empty() {
            return Err(NaiveBayesError::EmptyInput);
        }
        let mut sorted: Vec<(f64, f64, Vec<f64>, Vec<f64>)> = self
            .classes
            .into_iter()
            .map(|(bits, (count, sums, sq))| (f64::from_bits(bits), count, sums, sq))
            .collect();
        sorted.sort_by(|a, b| a.0.total_cmp(&b.0));

        let num_classes = sorted.len();
        let class_labels: Vec<f64> = sorted.iter().map(|(l, _, _, _)| *l).collect();
        let class_sample_counts: Vec<f64> = sorted.iter().map(|(_, c, _, _)| *c).collect();
        let class_feature_counts: Vec<Vec<f64>> =
            sorted.iter().map(|(_, _, s, _)| s.clone()).collect();
        let class_feature_sq: Vec<Vec<f64>> =
            sorted.into_iter().map(|(_, _, _, sq)| sq).collect();

        let total_samples = self.total_samples as f64;
        let log_priors = class_sample_counts
            .iter()
            .map(|count| (count / total_samples).ln())
            .collect::<Vec<_>>();
        let smoothing = self.config.smoothing();

        let (log_feature_probabilities, sigma) = match self.config.model_type() {
            NaiveBayesModelType::Multinomial => {
                let theta = class_feature_counts
                    .iter()
                    .map(|counts| {
                        let total = counts.iter().sum::<f64>();
                        let denominator = total + smoothing * dimension as f64;
                        if !total.is_finite() || !denominator.is_finite() {
                            return Err(NaiveBayesError::NonFiniteCounts);
                        }
                        Ok(counts
                            .iter()
                            .map(|count| {
                                let numerator = count + smoothing;
                                if numerator == 0.0 || denominator == 0.0 {
                                    f64::NEG_INFINITY
                                } else {
                                    (numerator / denominator).ln()
                                }
                            })
                            .collect::<Vec<_>>())
                    })
                    .collect::<Result<Vec<_>, NaiveBayesError>>()?;
                (theta, Vec::new())
            }
            NaiveBayesModelType::Bernoulli => {
                let theta = class_feature_counts
                    .iter()
                    .zip(&class_sample_counts)
                    .map(|(counts, &n_c)| {
                        let denominator = n_c + 2.0 * smoothing;
                        Ok(counts
                            .iter()
                            .map(|count| {
                                let numerator = count + smoothing;
                                if numerator == 0.0 || denominator == 0.0 {
                                    f64::NEG_INFINITY
                                } else {
                                    (numerator / denominator).ln()
                                }
                            })
                            .collect::<Vec<_>>())
                    })
                    .collect::<Result<Vec<_>, NaiveBayesError>>()?;
                (theta, Vec::new())
            }
            NaiveBayesModelType::Complement => {
                let mut total_feat = vec![0.0_f64; dimension];
                for counts in &class_feature_counts {
                    for (t, c) in total_feat.iter_mut().zip(counts) {
                        *t += *c;
                    }
                }
                let mut theta = Vec::with_capacity(num_classes);
                for counts in &class_feature_counts {
                    let comp: Vec<f64> = total_feat
                        .iter()
                        .zip(counts)
                        .map(|(t, c)| (t - c).max(0.0))
                        .collect();
                    let comp_sum: f64 = comp.iter().sum();
                    let denom = comp_sum + smoothing * dimension as f64;
                    let raw_w: Vec<f64> = comp
                        .iter()
                        .map(|c| {
                            let num = c + smoothing;
                            if num == 0.0 || denom == 0.0 {
                                0.0
                            } else {
                                -((num / denom).ln())
                            }
                        })
                        .collect();
                    theta.push(raw_w);
                }
                (theta, Vec::new())
            }
            NaiveBayesModelType::Gaussian => {
                let mut means = Vec::with_capacity(num_classes);
                let mut vars = Vec::with_capacity(num_classes);
                for c in 0..num_classes {
                    let n_c = class_sample_counts[c].max(1.0);
                    let mut m_row = Vec::with_capacity(dimension);
                    let mut v_row = Vec::with_capacity(dimension);
                    for j in 0..dimension {
                        let mean = class_feature_counts[c][j] / n_c;
                        let ex2 = class_feature_sq[c][j] / n_c;
                        let var = (ex2 - mean * mean).max(1e-9);
                        m_row.push(mean);
                        v_row.push(var);
                    }
                    means.push(m_row);
                    vars.push(v_row);
                }
                (means, vars)
            }
        };

        Ok(NaiveBayesModel::from_distributed(
            self.config.model_type(),
            class_labels,
            log_priors,
            log_feature_probabilities,
            sigma,
            dimension,
            smoothing,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KMeans, NaiveBayes};

    #[test]
    fn distributed_linear_regression_matches_batch_tsqr() {
        let features: Vec<MlVector> = (0..60)
            .map(|i| {
                let x = i as f64 * 0.25;
                MlVector::Dense(vec![x, (x * 0.7).sin(), x * x * 0.05])
            })
            .collect();
        let labels: Vec<f64> = features
            .iter()
            .map(|v| {
                let d = v.to_dense();
                2.5 * d[0] - 1.3 * d[1] + 0.8 * d[2] + 4.2
            })
            .collect();

        for (fit_intercept, standardization, reg_param) in [
            (true, true, 0.0),
            (true, true, 0.25),
            (true, false, 0.25),
            (false, true, 0.1),
            (false, false, 0.1),
        ] {
            let lr = LinearRegression::new()
                .with_fit_intercept(fit_intercept)
                .with_standardization(standardization)
                .with_reg_param(reg_param)
                .unwrap();
            let batch = lr.fit(&features, &labels, None).unwrap();

            // Split across 4 partitions and reduce via TSQR
            let mut merged = LinearRegressionPartitionSummary::new(fit_intercept);
            for chunk in 0..4 {
                let mut part = LinearRegressionPartitionSummary::new(fit_intercept);
                for idx in (chunk..features.len()).step_by(4) {
                    part.push(&features[idx], labels[idx], 1.0).unwrap();
                }
                merged.merge(&part).unwrap();
            }
            let dist = merged.finalize(&lr).unwrap();

            assert!((dist.intercept() - batch.intercept()).abs() < 1e-10);
            for (a, b) in dist.coefficients().iter().zip(batch.coefficients()) {
                assert!((a - b).abs() < 1e-10, "coeff mismatch: {a} vs {b}");
            }
        }
    }

    #[test]
    fn linear_regression_ridge_matches_spark_4_3_exact_to_12_digits() {
        let features: Vec<MlVector> = (1..15)
            .map(|i| {
                let x = i as f64;
                MlVector::Dense(vec![x, x * 2.0 + 1.0, ((i % 4) as f64).powi(2)])
            })
            .collect();
        let labels: Vec<f64> = (1..15).map(|i| i as f64).collect();
        // Reference outputs recorded live from Apache Spark 4.3.0 (solver="normal")
        let cases: &[(bool, bool, f64, [f64; 3], f64)] = &[
            (true, true, 0.1, [0.49386470099, 0.246932350495, -0.000586118826], -0.15293518071),
            (true, true, 1.5, [0.421488786142, 0.210744393071, -0.005601916038], 0.985730247208),
            (true, false, 0.1, [0.199938856966, 0.399877713933, -0.000014931233], -0.397534723888),
            (true, false, 1.5, [0.199086808152, 0.398173616305, -0.000216158849], -0.363203245887),
            (false, true, 0.1, [0.503338452732, 0.236182678898, -0.008635304372], 0.0),
            (false, true, 1.5, [0.453705894353, 0.235023820573, 0.041463115232], 0.0),
            (false, false, 0.1, [0.651856987318, 0.166912323872, -0.009330555762], 0.0),
            (false, false, 1.5, [0.253475929869, 0.357203413565, -0.018051678855], 0.0),
        ];
        for &(fi, std, rp, exp_coef, exp_int) in cases {
            let lr = LinearRegression::new()
                .with_fit_intercept(fi)
                .with_standardization(std)
                .with_reg_param(rp)
                .unwrap();
            let batch = lr.fit(&features, &labels, None).unwrap();
            let mut merged = LinearRegressionPartitionSummary::new(fi);
            for p in 0..3 {
                let mut part = LinearRegressionPartitionSummary::new(fi);
                for idx in (p..features.len()).step_by(3) {
                    part.push(&features[idx], labels[idx], 1.0).unwrap();
                }
                merged.merge(&part).unwrap();
            }
            let dist = merged.finalize(&lr).unwrap();
            for m in [&batch, &dist] {
                assert!(
                    (m.intercept() - exp_int).abs() < 1e-10,
                    "fi={fi} std={std} rp={rp} intercept={} expected={exp_int}",
                    m.intercept()
                );
                for (j, (&got, &want)) in m.coefficients().iter().zip(&exp_coef).enumerate() {
                    assert!(
                        (got - want).abs() < 1e-10,
                        "fi={fi} std={std} rp={rp} coef[{j}]={got} expected={want}"
                    );
                }
            }
        }
    }

    #[test]
    fn distributed_kmeans_matches_batch_euclidean_and_cosine() {
        let points: Vec<MlVector> = vec![
            MlVector::Dense(vec![1.0, 0.1]),
            MlVector::Dense(vec![1.1, 0.2]),
            MlVector::Dense(vec![0.9, 0.05]),
            MlVector::Dense(vec![0.1, 1.0]),
            MlVector::Dense(vec![0.2, 1.1]),
            MlVector::Dense(vec![0.05, 0.9]),
            MlVector::Dense(vec![5.0, 5.1]),
            MlVector::Dense(vec![5.2, 4.9]),
            MlVector::Dense(vec![4.8, 5.2]),
        ];
        for measure in [KMeansDistanceMeasure::Euclidean, KMeansDistanceMeasure::Cosine] {
            let config = KMeansConfig::new(3)
                .unwrap()
                .with_distance_measure(measure)
                .with_seed(42)
                .with_partitions(3);
            let batch = KMeans::fit(&points, config.clone()).unwrap();

            // Partitioned init + streaming Lloyd passes across 3 partitions
            let mut init_parts = Vec::new();
            for p in 0..3 {
                let mut sample = KMeansInitPartitionSample::new(p, config.seed(), 1024);
                for pt in &points[p * 3..(p + 1) * 3] {
                    sample.push(pt).unwrap();
                }
                init_parts.push(sample);
            }
            let (dim, _n, mut centroids) =
                KMeansInitPartitionSample::init_centroids(init_parts, &config).unwrap();
            let mut iterations = 0usize;
            for iter in 0..config.max_iterations() {
                let mut merged = KMeansPartitionStats::new(centroids.len(), dim, measure);
                for p in 0..3 {
                    let mut stats = KMeansPartitionStats::new(centroids.len(), dim, measure);
                    for pt in &points[p * 3..(p + 1) * 3] {
                        stats.push(pt, &centroids).unwrap();
                    }
                    merged.merge(&stats);
                }
                let (next, movement) = merged.next_centroids(&centroids).unwrap();
                centroids = next;
                iterations = iter + 1;
                if movement <= config.tolerance() {
                    break;
                }
            }
            let mut final_cost_stats = KMeansPartitionStats::new(centroids.len(), dim, measure);
            for pt in &points {
                final_cost_stats.push(pt, &centroids).unwrap();
            }
            let dist = KMeansPartitionStats::finalize_model(
                &config,
                centroids,
                iterations,
                final_cost_stats.cost(),
            )
            .unwrap();

            assert_eq!(dist.iterations(), batch.iterations());
            assert!((dist.training_cost() - batch.training_cost()).abs() < 1e-10);
            assert_eq!(dist.centroids().len(), batch.centroids().len());
            for (a, b) in dist.centroids().iter().zip(batch.centroids()) {
                for (va, vb) in a.to_dense().iter().zip(b.to_dense()) {
                    assert!((va - vb).abs() < 1e-10);
                }
            }
        }
    }

    #[test]
    fn distributed_naive_bayes_matches_batch_all_model_types() {
        let samples = vec![
            MlVector::Dense(vec![1.0, 0.0, 1.0]),
            MlVector::Dense(vec![1.0, 1.0, 0.0]),
            MlVector::Dense(vec![0.0, 1.0, 1.0]),
            MlVector::Dense(vec![0.0, 0.0, 1.0]),
            MlVector::Dense(vec![1.0, 0.0, 0.0]),
            MlVector::Dense(vec![0.0, 1.0, 0.0]),
        ];
        let labels = vec![0.0, 0.0, 1.0, 1.0, 0.0, 1.0];

        for model_type in [
            NaiveBayesModelType::Multinomial,
            NaiveBayesModelType::Bernoulli,
            NaiveBayesModelType::Complement,
            NaiveBayesModelType::Gaussian,
        ] {
            let config = NaiveBayesConfig::default()
                .with_model_type(model_type)
                .with_smoothing(1.0)
                .unwrap();
            let batch = NaiveBayes::fit(&samples, &labels, config.clone()).unwrap();

            let mut merged = NaiveBayesPartitionStats::new(config.clone()).unwrap();
            for part_idx in 0..3 {
                let mut part = NaiveBayesPartitionStats::new(config.clone()).unwrap();
                for i in (part_idx..samples.len()).step_by(3) {
                    part.push(&samples[i], labels[i]).unwrap();
                }
                merged.merge(part).unwrap();
            }
            let dist = merged.finalize().unwrap();

            assert_eq!(dist.class_labels(), batch.class_labels());
            for (a, b) in dist.log_priors().iter().zip(batch.log_priors()) {
                assert!((a - b).abs() < 1e-12);
            }
            for (ra, rb) in dist
                .log_feature_probabilities()
                .iter()
                .zip(batch.log_feature_probabilities())
            {
                for (a, b) in ra.iter().zip(rb) {
                    assert!((a - b).abs() < 1e-12);
                }
            }
            for s in &samples {
                assert_eq!(dist.predict(s).unwrap(), batch.predict(s).unwrap());
            }
        }
    }

    #[test]
    fn distributed_linear_regression_with_weights_matches_spark_4_3() {
        let rows: Vec<(MlVector, f64, f64)> = (1..=14)
            .map(|i| {
                let x = MlVector::Dense(vec![i as f64, ((i % 5) + 1) as f64]);
                let y = (i as f64) * 2.5 + 1.0 + ((i % 3) as f64);
                let w = ((i % 4) as f64) + 0.5;
                (x, y, w)
            })
            .collect();
        // Reference values recorded live from Apache Spark 4.3.0 WeightedLeastSquares
        let expected: &[(bool, bool, f64, [f64; 2], f64)] = &[
            (true, true, 0.0, [2.564890030502, -0.13552737197], 2.010146090865),
            (true, true, 0.5, [2.443684107671, -0.074105732797], 2.726297267155),
            (true, false, 0.0, [2.564890030502, -0.13552737197], 2.010146090865),
            (true, false, 0.5, [2.556907150547, -0.128026688844], 2.047070765556),
            (false, true, 0.0, [2.654238040545, 0.239499143866], 0.0),
            (false, true, 0.5, [2.564596035976, 0.43119684091], 0.0),
            (false, false, 0.0, [2.654238040545, 0.239499143866], 0.0),
            (false, false, 0.5, [2.649522063547, 0.248611050678], 0.0),
        ];

        for &(fit_intercept, standardization, reg_param, exp_coef, exp_intercept) in expected {
            let lr = LinearRegression::new()
                .with_fit_intercept(fit_intercept)
                .with_standardization(standardization)
                .with_reg_param(reg_param)
                .unwrap();

            let mut merged = LinearRegressionPartitionSummary::new(fit_intercept);
            for part_idx in 0..3 {
                let mut part = LinearRegressionPartitionSummary::new(fit_intercept);
                for (vec, label, weight) in rows.iter().skip(part_idx).step_by(3) {
                    part.push(vec, *label, *weight).unwrap();
                }
                merged.merge(&part).unwrap();
            }
            let model = merged.finalize(&lr).unwrap();
            for (got, exp) in model.coefficients().iter().zip(exp_coef.iter()) {
                assert!(
                    (got - exp).abs() < 1e-10,
                    "fi={fit_intercept} std={standardization} rp={reg_param}: got {got} vs Spark {exp}"
                );
            }
            assert!(
                (model.intercept() - exp_intercept).abs() < 1e-10,
                "fi={fit_intercept} std={standardization} rp={reg_param}: intercept got {} vs Spark {exp_intercept}",
                model.intercept()
            );
        }
    }
}
