//! Local Rust cores for Spark ML tuning: `ParamGridBuilder`,
//! `CrossValidator`, and `TrainValidationSplit`.
//!
//! These are generic orchestration helpers over caller-provided
//! fit/predict/metric closures (our estimator cores are vector-level,
//! not DataFrame estimators). Fold assignment uses a seeded shuffle
//! (Spark shuffles per partition with its own RNG; fold composition
//! therefore differs numerically, while selection semantics — average
//! metric across folds, best parameter by larger-is-better unless
//! configured otherwise — match Spark).

use std::collections::BTreeMap;
use std::fmt;

use crate::lsh::JavaRandom;

/// A typed parameter value in a `ParamMap`.
#[derive(Clone, Debug, PartialEq)]
pub enum ParamValue {
    F64(f64),
    I64(i64),
    Bool(bool),
    Str(String),
}

impl From<f64> for ParamValue {
    fn from(value: f64) -> Self {
        ParamValue::F64(value)
    }
}

impl From<i64> for ParamValue {
    fn from(value: i64) -> Self {
        ParamValue::I64(value)
    }
}

impl From<usize> for ParamValue {
    fn from(value: usize) -> Self {
        ParamValue::I64(value as i64)
    }
}

impl From<bool> for ParamValue {
    fn from(value: bool) -> Self {
        ParamValue::Bool(value)
    }
}

impl From<&str> for ParamValue {
    fn from(value: &str) -> Self {
        ParamValue::Str(value.to_string())
    }
}

impl From<String> for ParamValue {
    fn from(value: String) -> Self {
        ParamValue::Str(value)
    }
}

/// Parameter name → value assignment for one grid point.
pub type ParamMap = BTreeMap<String, ParamValue>;

#[derive(Clone, Debug, PartialEq)]
pub enum TuningError {
    EmptyGrid(String),
    EmptyInput,
    InvalidNumFolds(usize),
    InvalidTrainRatio(f64),
    Persistence(String),
}

impl fmt::Display for TuningError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyGrid(param) => write!(f, "ParamGridBuilder grid for {param:?} is empty"),
            Self::EmptyInput => write!(f, "tuning requires at least one sample"),
            Self::InvalidNumFolds(n) => write!(f, "numFolds must be at least 2, got {n}"),
            Self::InvalidTrainRatio(value) => {
                write!(f, "trainRatio must be in (0, 1), got {value}")
            }
            Self::Persistence(detail) => write!(f, "tuning persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for TuningError {}

/// Spark `ParamGridBuilder`: cartesian product of per-parameter grids,
/// in insertion order of parameters and values.
#[derive(Clone, Debug, Default)]
pub struct ParamGridBuilder {
    grids: Vec<(String, Vec<ParamValue>)>,
}

impl ParamGridBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_grid<T: Into<ParamValue>>(
        mut self,
        param: impl Into<String>,
        values: Vec<T>,
    ) -> Self {
        self.grids
            .push((param.into(), values.into_iter().map(Into::into).collect()));
        self
    }

    pub fn build(&self) -> Result<Vec<ParamMap>, TuningError> {
        let mut maps: Vec<ParamMap> = vec![BTreeMap::new()];
        for (param, values) in &self.grids {
            if values.is_empty() {
                return Err(TuningError::EmptyGrid(param.clone()));
            }
            let mut next = Vec::with_capacity(maps.len() * values.len());
            for partial in &maps {
                for value in values {
                    let mut extended = partial.clone();
                    extended.insert(param.clone(), value.clone());
                    next.push(extended);
                }
            }
            maps = next;
        }
        Ok(maps)
    }
}

/// Seeded shuffle + round-robin fold assignment (Spark CV semantics:
/// folds are disjoint, near-equal, covering every sample once).
fn fold_assignment(n: usize, num_folds: usize, seed: i64) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..n).collect();
    let mut rng = JavaRandom::new(seed);
    // Fisher-Yates with Java Random bound semantics.
    for i in (1..n).rev() {
        let j = rng.next_int_bound((i + 1) as i64) as usize;
        indices.swap(i, j);
    }
    let mut folds = vec![0_usize; n];
    for (position, index) in indices.iter().enumerate() {
        folds[*index] = position % num_folds;
    }
    folds
}

/// CrossValidator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct CrossValidator {
    num_folds: usize,
    seed: i64,
    larger_is_better: bool,
}

impl Default for CrossValidator {
    fn default() -> Self {
        Self {
            num_folds: 3,
            seed: 0,
            larger_is_better: true,
        }
    }
}

/// Result of cross-validation: per-param-map average metrics and the
/// refitted best model.
pub struct CrossValidationResult<M> {
    pub param_maps: Vec<ParamMap>,
    /// Average metric per param map (fold mean).
    pub avg_metrics: Vec<f64>,
    pub best_index: usize,
    pub best_model: M,
}

impl CrossValidator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_num_folds(mut self, value: usize) -> Result<Self, TuningError> {
        if value < 2 {
            return Err(TuningError::InvalidNumFolds(value));
        }
        self.num_folds = value;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn with_larger_is_better(mut self, value: bool) -> Self {
        self.larger_is_better = value;
        self
    }

    /// Evaluate `param_maps` by k-fold CV and refit the best on all data.
    /// `fit_fn(param_map, train_samples) -> model`,
    /// `eval_fn(model, test_samples) -> metric`.
    pub fn evaluate<S, M, F, E>(
        &self,
        samples: &[S],
        param_maps: &[ParamMap],
        mut fit_fn: F,
        mut eval_fn: E,
    ) -> Result<CrossValidationResult<M>, TuningError>
    where
        S: Clone,
        F: FnMut(&ParamMap, &[S]) -> Result<M, TuningError>,
        E: FnMut(&M, &[S]) -> Result<f64, TuningError>,
    {
        self.evaluate_indexed(samples, param_maps, &mut fit_fn, &mut eval_fn)
    }

    fn evaluate_indexed<S, M, F, E>(
        &self,
        samples: &[S],
        param_maps: &[ParamMap],
        fit_fn: &mut F,
        eval_fn: &mut E,
    ) -> Result<CrossValidationResult<M>, TuningError>
    where
        S: Clone,
        F: FnMut(&ParamMap, &[S]) -> Result<M, TuningError>,
        E: FnMut(&M, &[S]) -> Result<f64, TuningError>,
    {
        if samples.is_empty() || param_maps.is_empty() {
            return Err(TuningError::EmptyInput);
        }
        let folds = fold_assignment(samples.len(), self.num_folds, self.seed);
        let mut avg_metrics = Vec::with_capacity(param_maps.len());
        for param_map in param_maps {
            let mut total = 0.0_f64;
            for fold in 0..self.num_folds {
                let train: Vec<&S> = samples
                    .iter()
                    .zip(&folds)
                    .filter(|(_, f)| **f != fold)
                    .map(|(s, _)| s)
                    .collect();
                let test: Vec<&S> = samples
                    .iter()
                    .zip(&folds)
                    .filter(|(_, f)| **f == fold)
                    .map(|(s, _)| s)
                    .collect();
                // Re-materialize owned slices for the closures.
                let train_owned: Vec<S> = train.into_iter().cloned().collect();
                let test_owned: Vec<S> = test.into_iter().cloned().collect();
                let model = fit_fn(param_map, &train_owned)?;
                total += eval_fn(&model, &test_owned)?;
            }
            avg_metrics.push(total / self.num_folds as f64);
        }
        let best_index = avg_metrics
            .iter()
            .enumerate()
            .max_by(|(ai, a), (bi, b)| {
                if self.larger_is_better {
                    a.total_cmp(b).then_with(|| bi.cmp(ai))
                } else {
                    b.total_cmp(a).then_with(|| bi.cmp(ai))
                }
            })
            .map(|(index, _)| index)
            .unwrap_or(0);
        let best_model = fit_fn(&param_maps[best_index], samples)?;
        Ok(CrossValidationResult {
            param_maps: param_maps.to_vec(),
            avg_metrics,
            best_index,
            best_model,
        })
    }
}

/// TrainValidationSplit configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct TrainValidationSplit {
    train_ratio: f64,
    seed: i64,
    larger_is_better: bool,
}

impl Default for TrainValidationSplit {
    fn default() -> Self {
        Self {
            train_ratio: 0.75,
            seed: 0,
            larger_is_better: true,
        }
    }
}

impl TrainValidationSplit {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_train_ratio(mut self, value: f64) -> Result<Self, TuningError> {
        if !(0.0 < value && value < 1.0) {
            return Err(TuningError::InvalidTrainRatio(value));
        }
        self.train_ratio = value;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }

    pub fn with_larger_is_better(mut self, value: bool) -> Self {
        self.larger_is_better = value;
        self
    }

    /// Single seeded split; best-by-validation params refit on all data.
    pub fn evaluate<S, M, F, E>(
        &self,
        samples: &[S],
        param_maps: &[ParamMap],
        mut fit_fn: F,
        mut eval_fn: E,
    ) -> Result<CrossValidationResult<M>, TuningError>
    where
        S: Clone,
        F: FnMut(&ParamMap, &[S]) -> Result<M, TuningError>,
        E: FnMut(&M, &[S]) -> Result<f64, TuningError>,
    {
        if samples.is_empty() || param_maps.is_empty() {
            return Err(TuningError::EmptyInput);
        }
        let n = samples.len();
        let mut indices: Vec<usize> = (0..n).collect();
        let mut rng = JavaRandom::new(self.seed);
        for i in (1..n).rev() {
            let j = rng.next_int_bound((i + 1) as i64) as usize;
            indices.swap(i, j);
        }
        let train_count = ((n as f64) * self.train_ratio) as usize;
        let train: Vec<S> = indices[..train_count]
            .iter()
            .map(|&i| samples[i].clone())
            .collect();
        let validation: Vec<S> = indices[train_count..]
            .iter()
            .map(|&i| samples[i].clone())
            .collect();
        if train.is_empty() || validation.is_empty() {
            return Err(TuningError::EmptyInput);
        }
        let mut avg_metrics = Vec::with_capacity(param_maps.len());
        for param_map in param_maps {
            let model = fit_fn(param_map, &train)?;
            avg_metrics.push(eval_fn(&model, &validation)?);
        }
        let best_index = avg_metrics
            .iter()
            .enumerate()
            .max_by(|(ai, a), (bi, b)| {
                if self.larger_is_better {
                    a.total_cmp(b).then_with(|| bi.cmp(ai))
                } else {
                    b.total_cmp(a).then_with(|| bi.cmp(ai))
                }
            })
            .map(|(index, _)| index)
            .unwrap_or(0);
        let best_model = fit_fn(&param_maps[best_index], samples)?;
        Ok(CrossValidationResult {
            param_maps: param_maps.to_vec(),
            avg_metrics,
            best_index,
            best_model,
        })
    }
}
