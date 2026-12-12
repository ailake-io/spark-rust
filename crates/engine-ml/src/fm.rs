//! Local Rust cores for Spark ML factorization machines
//! (`FMClassifier` / `FMRegressor`).
//!
//! Margin: intercept + linear term + FM interaction term
//! `0.5 * sum_f((sum_i v_if x_i)^2 - sum_i (v_if x_i)^2)`.
//! Training is full-batch Adam (Spark uses mini-batch AdamW; trained
//! parameters therefore differ numerically, while persistence layout
//! and prediction semantics match Spark).

use std::fmt;

use crate::{MlVector, VectorError};

/// Errors from FM configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum FmError {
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
    InvalidLabel {
        sample: usize,
        label: f64,
    },
    InvalidFactorSize(usize),
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for FmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Factorization machines require at least one sample"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "FM received {samples} samples but {labels} labels")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "FM sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::InvalidLabel { sample, label } => {
                write!(f, "FM label at sample {sample} is invalid: {label}")
            }
            Self::InvalidFactorSize(size) => {
                write!(f, "FM factorSize must be positive, got {size}")
            }
            Self::NonFiniteInput { sample, index } => {
                write!(f, "FM sample {sample} feature {index} is not finite")
            }
            Self::Vector(error) => write!(f, "FM vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "FM persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for FmError {}

impl From<VectorError> for FmError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

fn validate_samples(
    samples: &[MlVector],
    labels: &[f64],
) -> Result<(Vec<Vec<f64>>, usize), FmError> {
    if samples.is_empty() {
        return Err(FmError::EmptyInput);
    }
    if samples.len() != labels.len() {
        return Err(FmError::LabelCountMismatch {
            samples: samples.len(),
            labels: labels.len(),
        });
    }
    let dimension = samples[0].size();
    let mut dense = Vec::with_capacity(samples.len());
    for (index, sample) in samples.iter().enumerate() {
        if sample.size() != dimension {
            return Err(FmError::DimensionMismatch {
                sample: index,
                expected: dimension,
                actual: sample.size(),
            });
        }
        let values = sample.to_dense();
        if let Some(feature) = values.iter().position(|v| !v.is_finite()) {
            return Err(FmError::NonFiniteInput {
                sample: index,
                index: feature,
            });
        }
        dense.push(values);
    }
    Ok((dense, dimension))
}

fn train_fm(
    dense_samples: &[Vec<f64>],
    labels: &[f64],
    factor_size: usize,
    max_iter: usize,
    reg_param: f64,
    seed: i64,
    classification: bool,
) -> (f64, Vec<f64>, Vec<Vec<f64>>) {
    let dimension = dense_samples[0].len();
    let mut rng = crate::lsh::JavaRandom::new(seed);
    let init_scale = 0.01_f64;
    let mut linear = vec![0.0_f64; dimension];
    let mut factors: Vec<Vec<f64>> = (0..dimension)
        .map(|_| {
            (0..factor_size)
                .map(|_| rng.next_gaussian() * init_scale)
                .collect()
        })
        .collect();
    let mut intercept = 0.0_f64;
    // Adam state: [intercept, linear..., factors flattened row-major]
    let total = 1 + dimension + dimension * factor_size;
    let mut adam_m = vec![0.0_f64; total];
    let mut adam_v = vec![0.0_f64; total];
    let n = dense_samples.len() as f64;
    let learning_rate = 0.05_f64;
    for iteration in 0..max_iter {
        let mut grads = vec![0.0_f64; total];
        for (x, y) in dense_samples.iter().zip(labels) {
            let margin = fm_margin(intercept, &linear, &factors, x);
            let (loss_grad, _) = if classification {
                let p = 1.0 / (1.0 + (-margin).exp());
                (p - y, p)
            } else {
                (margin - y, margin)
            };
            grads[0] += loss_grad / n;
            for i in 0..dimension {
                grads[1 + i] += loss_grad * x[i] / n + reg_param * linear[i] / n;
                // d margin / d v_if = x_i * (sum_j v_jf x_j - v_if x_i)
                for f in 0..factor_size {
                    let sum_fx: f64 = (0..dimension).map(|j| factors[j][f] * x[j]).sum();
                    grads[1 + dimension + i * factor_size + f] +=
                        loss_grad * x[i] * (sum_fx - factors[i][f] * x[i]) / n
                            + reg_param * factors[i][f] / n;
                }
            }
        }
        let t = (iteration + 1) as f64;
        let apply = |index: usize, adam_m: &mut [f64], adam_v: &mut [f64]| {
            adam_m[index] = 0.9 * adam_m[index] + 0.1 * grads[index];
            adam_v[index] = 0.999 * adam_v[index] + 0.001 * grads[index] * grads[index];
            let m_hat = adam_m[index] / (1.0 - 0.9_f64.powf(t));
            let v_hat = adam_v[index] / (1.0 - 0.999_f64.powf(t));
            -learning_rate * m_hat / (v_hat.sqrt() + 1e-8)
        };
        intercept += apply(0, &mut adam_m, &mut adam_v);
        for i in 0..dimension {
            linear[i] += apply(1 + i, &mut adam_m, &mut adam_v);
        }
        for i in 0..dimension {
            for f in 0..factor_size {
                let index = 1 + dimension + i * factor_size + f;
                factors[i][f] += apply(index, &mut adam_m, &mut adam_v);
            }
        }
    }
    (intercept, linear, factors)
}

fn fm_margin(intercept: f64, linear: &[f64], factors: &[Vec<f64>], x: &[f64]) -> f64 {
    let mut margin = intercept;
    for i in 0..x.len() {
        margin += linear[i] * x[i];
    }
    if !factors.is_empty() {
        let factor_size = factors[0].len();
        for f in 0..factor_size {
            let mut sum = 0.0;
            let mut sum_sq = 0.0;
            for i in 0..x.len() {
                let term = factors[i][f] * x[i];
                sum += term;
                sum_sq += term * term;
            }
            margin += 0.5 * (sum * sum - sum_sq);
        }
    }
    margin
}

/// Shared FM estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct FMClassifier {
    features_col: String,
    label_col: String,
    prediction_col: String,
    probability_col: String,
    raw_prediction_col: String,
    factor_size: usize,
    max_iter: usize,
    reg_param: f64,
    seed: i64,
    fit_intercept: bool,
    fit_linear: bool,
}

impl Default for FMClassifier {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            probability_col: "probability".to_string(),
            raw_prediction_col: "rawPrediction".to_string(),
            factor_size: 8,
            max_iter: 100,
            reg_param: 0.0,
            seed: 0,
            fit_intercept: true,
            fit_linear: true,
        }
    }
}

impl FMClassifier {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_factor_size(mut self, value: usize) -> Result<Self, FmError> {
        if value == 0 {
            return Err(FmError::InvalidFactorSize(value));
        }
        self.factor_size = value;
        Ok(self)
    }
    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }
    pub fn with_reg_param(mut self, value: f64) -> Self {
        self.reg_param = value;
        self
    }
    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }
    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }
    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }
    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }
    pub fn factor_size(&self) -> usize {
        self.factor_size
    }
    pub fn max_iter(&self) -> usize {
        self.max_iter
    }

    pub fn fit(
        &self,
        samples: &[MlVector],
        labels: &[f64],
    ) -> Result<FMClassificationModel, FmError> {
        let (dense, dimension) = validate_samples(samples, labels)?;
        for (index, label) in labels.iter().enumerate() {
            if *label != 0.0 && *label != 1.0 {
                return Err(FmError::InvalidLabel {
                    sample: index,
                    label: *label,
                });
            }
        }
        let (intercept, linear, factors) = train_fm(
            &dense,
            labels,
            self.factor_size,
            self.max_iter,
            self.reg_param,
            self.seed,
            true,
        );
        Ok(FMClassificationModel {
            uid: crate::string_indexer::generate_ml_uid("FMClassifier"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            probability_col: self.probability_col.clone(),
            raw_prediction_col: self.raw_prediction_col.clone(),
            factor_size: self.factor_size,
            intercept,
            linear,
            factors,
            dimension,
        })
    }
}

/// Fitted FM classification model.
#[derive(Clone, Debug, PartialEq)]
pub struct FMClassificationModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    probability_col: String,
    raw_prediction_col: String,
    factor_size: usize,
    intercept: f64,
    linear: Vec<f64>,
    factors: Vec<Vec<f64>>,
    dimension: usize,
}

impl FMClassificationModel {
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
    pub fn intercept(&self) -> f64 {
        self.intercept
    }
    pub fn linear(&self) -> &[f64] {
        &self.linear
    }
    pub fn factors(&self) -> &[Vec<f64>] {
        &self.factors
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

    pub fn raw_prediction(&self, vector: &MlVector) -> Result<f64, FmError> {
        if vector.size() != self.dimension {
            return Err(FmError::DimensionMismatch {
                sample: 0,
                expected: self.dimension,
                actual: vector.size(),
            });
        }
        Ok(fm_margin(
            self.intercept,
            &self.linear,
            &self.factors,
            &vector.to_dense(),
        ))
    }

    pub fn predict_proba(&self, vector: &MlVector) -> Result<Vec<f64>, FmError> {
        let margin = self.raw_prediction(vector)?;
        let p = 1.0 / (1.0 + (-margin).exp());
        Ok(vec![1.0 - p, p])
    }

    pub fn predict(&self, vector: &MlVector) -> Result<f64, FmError> {
        Ok(if self.raw_prediction(vector)? > 0.0 {
            1.0
        } else {
            0.0
        })
    }

    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), FmError> {
        save_fm(
            path.as_ref(),
            &self.uid,
            &self.features_col,
            &self.label_col,
            &self.prediction_col,
            &self.probability_col,
            &self.raw_prediction_col,
            self.factor_size,
            self.intercept,
            &self.linear,
            &self.factors,
            true,
        )
    }

    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, FmError> {
        let loaded = read_fm(path.as_ref(), true)?;
        Ok(Self {
            uid: loaded.uid,
            features_col: loaded.features_col,
            label_col: loaded.label_col,
            prediction_col: loaded.prediction_col,
            probability_col: loaded.probability_col,
            raw_prediction_col: loaded.raw_prediction_col,
            factor_size: loaded.factor_size,
            intercept: loaded.intercept,
            linear: loaded.linear,
            factors: loaded.factors,
            dimension: loaded.dimension,
        })
    }
}

/// Local FMRegressor estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct FMRegressor {
    features_col: String,
    label_col: String,
    prediction_col: String,
    factor_size: usize,
    max_iter: usize,
    reg_param: f64,
    seed: i64,
}

impl Default for FMRegressor {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            factor_size: 8,
            max_iter: 100,
            reg_param: 0.0,
            seed: 0,
        }
    }
}

impl FMRegressor {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_factor_size(mut self, value: usize) -> Result<Self, FmError> {
        if value == 0 {
            return Err(FmError::InvalidFactorSize(value));
        }
        self.factor_size = value;
        Ok(self)
    }
    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }
    pub fn with_reg_param(mut self, value: f64) -> Self {
        self.reg_param = value;
        self
    }
    pub fn with_seed(mut self, seed: i64) -> Self {
        self.seed = seed;
        self
    }
    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }
    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }
    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }

    pub fn fit(&self, samples: &[MlVector], labels: &[f64]) -> Result<FMRegressionModel, FmError> {
        let (dense, dimension) = validate_samples(samples, labels)?;
        let (intercept, linear, factors) = train_fm(
            &dense,
            labels,
            self.factor_size,
            self.max_iter,
            self.reg_param,
            self.seed,
            false,
        );
        Ok(FMRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("FMRegressor"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            factor_size: self.factor_size,
            intercept,
            linear,
            factors,
            dimension,
        })
    }
}

/// Fitted FM regression model.
#[derive(Clone, Debug, PartialEq)]
pub struct FMRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    factor_size: usize,
    intercept: f64,
    linear: Vec<f64>,
    factors: Vec<Vec<f64>>,
    dimension: usize,
}

impl FMRegressionModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn intercept(&self) -> f64 {
        self.intercept
    }
    pub fn linear(&self) -> &[f64] {
        &self.linear
    }
    pub fn factors(&self) -> &[Vec<f64>] {
        &self.factors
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

    pub fn predict(&self, vector: &MlVector) -> Result<f64, FmError> {
        if vector.size() != self.dimension {
            return Err(FmError::DimensionMismatch {
                sample: 0,
                expected: self.dimension,
                actual: vector.size(),
            });
        }
        Ok(fm_margin(
            self.intercept,
            &self.linear,
            &self.factors,
            &vector.to_dense(),
        ))
    }

    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), FmError> {
        save_fm(
            path.as_ref(),
            &self.uid,
            &self.features_col,
            &self.label_col,
            &self.prediction_col,
            "probability",
            "rawPrediction",
            self.factor_size,
            self.intercept,
            &self.linear,
            &self.factors,
            false,
        )
    }

    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, FmError> {
        let loaded = read_fm(path.as_ref(), false)?;
        Ok(Self {
            uid: loaded.uid,
            features_col: loaded.features_col,
            label_col: loaded.label_col,
            prediction_col: loaded.prediction_col,
            factor_size: loaded.factor_size,
            intercept: loaded.intercept,
            linear: loaded.linear,
            factors: loaded.factors,
            dimension: loaded.dimension,
        })
    }
}

struct LoadedFm {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    probability_col: String,
    raw_prediction_col: String,
    factor_size: usize,
    intercept: f64,
    linear: Vec<f64>,
    factors: Vec<Vec<f64>>,
    dimension: usize,
}

#[allow(clippy::too_many_arguments)]
fn save_fm(
    root: &std::path::Path,
    uid: &str,
    features_col: &str,
    label_col: &str,
    prediction_col: &str,
    probability_col: &str,
    raw_prediction_col: &str,
    factor_size: usize,
    intercept: f64,
    linear: &[f64],
    factors: &[Vec<f64>],
    classification: bool,
) -> Result<(), FmError> {
    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
    };
    use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    let class = if classification {
        "org.apache.spark.ml.classification.FMClassificationModel"
    } else {
        "org.apache.spark.ml.regression.FMRegressionModel"
    };
    let default_output = format!("{}__output", uid);
    let mut param_map = serde_json::Map::new();
    if factor_size != 8 {
        param_map.insert(
            "factorSize".to_string(),
            serde_json::json!(factor_size as i64),
        );
    }
    param_map.insert(
        "featuresCol".to_string(),
        serde_json::Value::String(features_col.to_string()),
    );
    param_map.insert(
        "labelCol".to_string(),
        serde_json::Value::String(label_col.to_string()),
    );
    param_map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String(prediction_col.to_string()),
    );
    let mut default_map = serde_json::Map::new();
    default_map.insert("factorSize".to_string(), serde_json::json!(8_i64));
    default_map.insert(
        "featuresCol".to_string(),
        serde_json::Value::String("features".to_string()),
    );
    default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
    default_map.insert("fitLinear".to_string(), serde_json::Value::Bool(true));
    default_map.insert("initStd".to_string(), serde_json::json!(0.01_f64));
    default_map.insert(
        "labelCol".to_string(),
        serde_json::Value::String("label".to_string()),
    );
    default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
    default_map.insert("miniBatchFraction".to_string(), serde_json::json!(1.0_f64));
    default_map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String("prediction".to_string()),
    );
    if classification {
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
    }
    default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
    default_map.insert("seed".to_string(), serde_json::json!(0_i64));
    default_map.insert(
        "solver".to_string(),
        serde_json::Value::String("adamW".to_string()),
    );
    default_map.insert("stepSize".to_string(), serde_json::json!(1.0_f64));
    default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
    let _ = (probability_col, raw_prediction_col, default_output);
    crate::spark_ml_write_metadata(root, class, uid, param_map, default_map)
        .map_err(FmError::Persistence)?;

    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| FmError::Persistence(format!("create data dir: {e}")))?;
    let dimension = linear.len();
    let vector_fields: Vec<Field> = vec![
        Field::new("type", DataType::Int8, false),
        Field::new("size", DataType::Int32, true),
        Field::new(
            "indices",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            true,
        ),
        Field::new(
            "values",
            DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
            true,
        ),
    ];
    let matrix_fields: Vec<Field> = vec![
        Field::new("type", DataType::Int8, false),
        Field::new("numRows", DataType::Int32, false),
        Field::new("numCols", DataType::Int32, false),
        Field::new(
            "colPtrs",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            true,
        ),
        Field::new(
            "rowIndices",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            true,
        ),
        Field::new(
            "values",
            DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
            true,
        ),
        Field::new("isTransposed", DataType::Boolean, false),
    ];
    let vector_sql = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
            {"name": "size", "type": "integer", "nullable": true, "metadata": {}},
            {"name": "indices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
            {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}}
        ]
    });
    let matrix_sql = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
            {"name": "numRows", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "numCols", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "colPtrs", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
            {"name": "rowIndices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
            {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
            {"name": "isTransposed", "type": "boolean", "nullable": false, "metadata": {}}
        ]
    });
    let udt = |class: &str, py_class: &str, sql: serde_json::Value, name: &str| {
        serde_json::json!({
            "name": name,
            "type": {"type": "udt", "class": class, "pyClass": py_class, "sqlType": sql},
            "nullable": true,
            "metadata": {}
        })
    };
    let (ml_class, ml_py) = if classification {
        (
            "org.apache.spark.ml.linalg.MatrixUDT",
            "pyspark.ml.linalg.MatrixUDT",
        )
    } else {
        (
            "org.apache.spark.ml.linalg.MatrixUDT",
            "pyspark.ml.linalg.MatrixUDT",
        )
    };
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "intercept", "type": "double", "nullable": false, "metadata": {}},
            udt("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT", vector_sql, "linear"),
            udt(ml_class, ml_py, matrix_sql, "factors")
        ]
    });
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let fields = vec![
        Field::new("intercept", DataType::Float64, false),
        Field::new(
            "linear",
            DataType::Struct(vector_fields.clone().into()),
            true,
        ),
        Field::new(
            "factors",
            DataType::Struct(matrix_fields.clone().into()),
            true,
        ),
    ];
    let schema = Schema::new_with_metadata(fields, schema_metadata);
    let make_list = |values: &[f64]| {
        ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, values.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(values.to_vec())) as ArrayRef,
            None,
        )
    };
    let null_i32_list = ListArray::new(
        Arc::new(Field::new("element", DataType::Int32, false)),
        OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
        Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
    );
    let linear_array = StructArray::new(
        vector_fields.clone().into(),
        vec![
            Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
            Arc::new(Int32Array::new_null(1)) as ArrayRef,
            Arc::new(null_i32_list.clone()) as ArrayRef,
            Arc::new(make_list(linear)) as ArrayRef,
        ],
        None,
    );
    let factors_flat: Vec<f64> = factors.iter().flat_map(|row| row.iter().copied()).collect();
    let factors_array = StructArray::new(
        matrix_fields.clone().into(),
        vec![
            Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
            Arc::new(Int32Array::from(vec![dimension as i32])) as ArrayRef,
            Arc::new(Int32Array::from(vec![factor_size as i32])) as ArrayRef,
            Arc::new(null_i32_list.clone()) as ArrayRef,
            Arc::new(null_i32_list) as ArrayRef,
            Arc::new(make_list(&factors_flat)) as ArrayRef,
            Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
        ],
        None,
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Float64Array::from(vec![intercept])) as ArrayRef,
            Arc::new(linear_array) as ArrayRef,
            Arc::new(factors_array) as ArrayRef,
        ],
    )
    .map_err(|e| FmError::Persistence(format!("build data batch: {e}")))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| FmError::Persistence(format!("create data file: {e}")))?;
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
        .map_err(|e| FmError::Persistence(format!("create parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| FmError::Persistence(format!("write parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| FmError::Persistence(format!("close parquet writer: {e}")))?;
    std::fs::write(data_dir.join("_SUCCESS"), [])
        .map_err(|e| FmError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

fn read_fm(root: &std::path::Path, classification: bool) -> Result<LoadedFm, FmError> {
    use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

    let class = if classification {
        "org.apache.spark.ml.classification.FMClassificationModel"
    } else {
        "org.apache.spark.ml.regression.FMRegressionModel"
    };
    let (uid, params) = crate::spark_ml_read_metadata(root, class).map_err(FmError::Persistence)?;
    let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
    let data_dir = root.join("data");
    let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
        .map_err(|e| FmError::Persistence(format!("read data dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    data_files.sort();
    let data_path = data_files
        .first()
        .ok_or_else(|| FmError::Persistence("no data part file found".to_string()))?;
    let file = std::fs::File::open(data_path)
        .map_err(|e| FmError::Persistence(format!("open data file: {e}")))?;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| FmError::Persistence(format!("open parquet: {e}")))?;
    let batch = reader
        .build()
        .map_err(|e| FmError::Persistence(format!("build parquet reader: {e}")))?
        .next()
        .ok_or_else(|| FmError::Persistence("no data rows".to_string()))?
        .map_err(|e| FmError::Persistence(format!("read parquet: {e}")))?;
    if batch.num_rows() == 0 {
        return Err(FmError::Persistence("no data rows".to_string()));
    }
    let column = |name: &str| -> Result<arrow::array::ArrayRef, FmError> {
        let index = batch
            .schema()
            .index_of(name)
            .map_err(|e| FmError::Persistence(format!("missing {name} column: {e}")))?;
        Ok(batch.column(index).clone())
    };
    let intercept = column("intercept")?
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| FmError::Persistence("intercept is not Float64".to_string()))?
        .value(0);
    let decode_vector = |name: &str| -> Result<Vec<f64>, FmError> {
        let array = column(name)?;
        let struct_array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| FmError::Persistence(format!("{name} is not a VectorUDT struct")))?;
        let kind = struct_array
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| FmError::Persistence(format!("{name} type is not Int8")))?
            .value(0);
        let values_list = struct_array
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| FmError::Persistence(format!("{name} values is not a list")))?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| FmError::Persistence(format!("{name} values are not Float64")))?
            .values()
            .to_vec();
        if kind == 1 {
            return Ok(values);
        }
        let size = struct_array
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| FmError::Persistence(format!("{name} size is not Int32")))?
            .value(0) as usize;
        let indices_list = struct_array
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| FmError::Persistence(format!("{name} indices is not a list")))?;
        let indices_array = indices_list.value(0);
        let indices = indices_array
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| FmError::Persistence(format!("{name} indices are not Int32")))?;
        let mut dense = vec![0.0_f64; size];
        for (position, &value) in values.iter().enumerate() {
            dense[indices.value(position) as usize] = value;
        }
        Ok(dense)
    };
    let linear = decode_vector("linear")?;
    let dimension = linear.len();
    let factors_array = column("factors")?;
    let factors_struct = factors_array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| FmError::Persistence("factors is not a MatrixUDT struct".to_string()))?;
    let matrix_type = factors_struct
        .column(0)
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| FmError::Persistence("factors type is not Int8".to_string()))?
        .value(0);
    let num_rows = factors_struct
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| FmError::Persistence("factors numRows is not Int32".to_string()))?
        .value(0) as usize;
    let num_cols = factors_struct
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| FmError::Persistence("factors numCols is not Int32".to_string()))?
        .value(0) as usize;
    let transposed = factors_struct
        .column(6)
        .as_any()
        .downcast_ref::<arrow::array::BooleanArray>()
        .ok_or_else(|| FmError::Persistence("factors isTransposed is not Boolean".to_string()))?
        .value(0);
    let values_list = factors_struct
        .column(5)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| FmError::Persistence("factors values is not a list".to_string()))?;
    let values_array = values_list.value(0);
    let values = values_array
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| FmError::Persistence("factors values are not Float64".to_string()))?
        .values()
        .to_vec();
    let factors: Vec<Vec<f64>> = if matrix_type == 1 {
        if transposed {
            (0..num_rows)
                .map(|row| values[row * num_cols..(row + 1) * num_cols].to_vec())
                .collect()
        } else {
            (0..num_rows)
                .map(|row| {
                    (0..num_cols)
                        .map(|col| values[col * num_rows + row])
                        .collect()
                })
                .collect()
        }
    } else {
        let col_ptrs_list = factors_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| FmError::Persistence("factors colPtrs is not a list".to_string()))?;
        let row_indices_list = factors_struct
            .column(4)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| FmError::Persistence("factors rowIndices is not a list".to_string()))?;
        let col_ptrs_array = col_ptrs_list.value(0);
        let col_ptrs = col_ptrs_array
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| FmError::Persistence("factors colPtrs are not Int32".to_string()))?
            .values()
            .to_vec();
        let row_indices_array = row_indices_list.value(0);
        let row_indices = row_indices_array
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| FmError::Persistence("factors rowIndices are not Int32".to_string()))?
            .values()
            .to_vec();
        let mut rows: Vec<Vec<f64>> = vec![vec![0.0; num_cols]; num_rows];
        for col in 0..num_cols {
            let start = col_ptrs[col] as usize;
            let end = col_ptrs[col + 1] as usize;
            for position in start..end {
                rows[row_indices[position] as usize][col] = values[position];
            }
        }
        rows
    };
    Ok(LoadedFm {
        uid: if uid.is_empty() {
            crate::string_indexer::generate_ml_uid(if classification {
                "FMClassifier"
            } else {
                "FMRegressor"
            })
        } else {
            uid
        },
        features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
        label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
        prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
        probability_col: text("probabilityCol").unwrap_or_else(|| "probability".to_string()),
        raw_prediction_col: text("rawPredictionCol").unwrap_or_else(|| "rawPrediction".to_string()),
        factor_size: num_cols,
        intercept,
        linear,
        factors,
        dimension,
    })
}
