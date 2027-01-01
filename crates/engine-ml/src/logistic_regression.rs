//! Local binomial logistic regression over Spark ML vectors.
//!
//! The trainer uses batch L-BFGS with a backtracking Armijo line search and
//! optional L2 regularization. It does not implement Spark's DataFrame
//! estimator, standardization, elastic net/L1, multinomial family, persistence,
//! or Spark's distributed aggregation and solver behavior.

use crate::{MlVector, SparseVector};
use std::fmt;

const LBFGS_MEMORY: usize = 10;
const MAX_LINE_SEARCH: usize = 50;

/// Configuration for the local binomial logistic-regression core.
#[derive(Clone, Debug, PartialEq)]
pub struct LogisticRegressionConfig {
    reg_param: f64,
    max_iter: usize,
    tol: f64,
    fit_intercept: bool,
    threshold: f64,
    standardization: bool,
}

impl Default for LogisticRegressionConfig {
    fn default() -> Self {
        Self {
            reg_param: 0.0,
            max_iter: 100,
            tol: 1e-6,
            fit_intercept: true,
            threshold: 0.5,
            standardization: true,
        }
    }
}

impl LogisticRegressionConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_reg_param(mut self, reg_param: f64) -> Result<Self, LogisticRegressionError> {
        if !reg_param.is_finite() || reg_param < 0.0 {
            return Err(LogisticRegressionError::InvalidRegParam(reg_param));
        }
        self.reg_param = reg_param;
        Ok(self)
    }

    pub fn with_max_iter(mut self, max_iter: usize) -> Result<Self, LogisticRegressionError> {
        if max_iter == 0 {
            return Err(LogisticRegressionError::InvalidMaxIter);
        }
        self.max_iter = max_iter;
        Ok(self)
    }

    pub fn with_tolerance(mut self, tol: f64) -> Result<Self, LogisticRegressionError> {
        if !tol.is_finite() || tol <= 0.0 {
            return Err(LogisticRegressionError::InvalidTolerance(tol));
        }
        self.tol = tol;
        Ok(self)
    }

    /// Spark's `standardization`: whether the L2 penalty applies to the
    /// standardized coefficients (training always standardizes).
    pub fn with_standardization(mut self, standardization: bool) -> Self {
        self.standardization = standardization;
        self
    }

    pub fn with_fit_intercept(mut self, fit_intercept: bool) -> Self {
        self.fit_intercept = fit_intercept;
        self
    }

    pub fn with_threshold(mut self, threshold: f64) -> Result<Self, LogisticRegressionError> {
        if !threshold.is_finite() || !(0.0..=1.0).contains(&threshold) {
            return Err(LogisticRegressionError::InvalidThreshold(threshold));
        }
        self.threshold = threshold;
        Ok(self)
    }

    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }

    pub fn max_iter(&self) -> usize {
        self.max_iter
    }

    pub fn tolerance(&self) -> f64 {
        self.tol
    }

    pub fn fit_intercept(&self) -> bool {
        self.fit_intercept
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }
}

/// Errors from the local logistic-regression trainer and model.
#[derive(Clone, Debug, PartialEq)]
pub enum LogisticRegressionError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    WeightCountMismatch {
        samples: usize,
        weights: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteFeature {
        sample: usize,
        index: usize,
    },
    InvalidLabel {
        sample: usize,
        label: f64,
    },
    InvalidWeight {
        sample: usize,
        weight: f64,
    },
    ZeroTotalWeight,
    InvalidRegParam(f64),
    InvalidMaxIter,
    InvalidTolerance(f64),
    InvalidThreshold(f64),
    NumericalFailure,
    TooFewClasses {
        classes: usize,
    },
    Persistence(String),
}

impl fmt::Display for LogisticRegressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "LogisticRegression requires at least one sample"),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "received {samples} samples but {labels} labels")
            }
            Self::WeightCountMismatch { samples, weights } => {
                write!(f, "received {samples} samples but {weights} weights")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteFeature { sample, index } => {
                write!(f, "feature {index} in sample {sample} is not finite")
            }
            Self::InvalidLabel { sample, label } => {
                write!(f, "label {label} in sample {sample} is not 0.0 or 1.0")
            }
            Self::InvalidWeight { sample, weight } => write!(
                f,
                "weight {weight} in sample {sample} is not finite and non-negative"
            ),
            Self::ZeroTotalWeight => write!(f, "sum of sample weights must be positive"),
            Self::InvalidRegParam(value) => {
                write!(f, "regParam must be finite and non-negative, got {value}")
            }
            Self::InvalidMaxIter => write!(f, "maxIter must be greater than zero"),
            Self::InvalidTolerance(value) => {
                write!(f, "tol must be finite and positive, got {value}")
            }
            Self::InvalidThreshold(value) => {
                write!(f, "threshold must be finite and in [0, 1], got {value}")
            }
            Self::NumericalFailure => write!(f, "logistic-regression optimization diverged"),
            Self::TooFewClasses { classes } => write!(
                f,
                "multinomial logistic regression requires at least 2 classes, got {classes}"
            ),
            Self::Persistence(detail) => {
                write!(f, "logistic regression persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for LogisticRegressionError {}

/// Local batch binomial logistic-regression trainer.
pub struct LogisticRegression;

impl LogisticRegression {
    /// Fits a binary model from dense or sparse feature vectors.
    ///
    /// Labels must be exactly `0.0` or `1.0`; all features and optional weights
    /// must be finite, and weights must be non-negative. The L2 penalty is
    /// normalized by total sample weight and is not applied to the intercept.
    pub fn fit(
        samples: &[MlVector],
        labels: &[f64],
        weights: Option<&[f64]>,
        config: LogisticRegressionConfig,
    ) -> Result<LogisticRegressionModel, LogisticRegressionError> {
        validate_inputs(samples, labels, weights, &config)?;
        let feature_count = samples[0].size();
        let weight_sum = weights.map_or(samples.len() as f64, |values| values.iter().sum());
        if !weight_sum.is_finite() || weight_sum <= 0.0 {
            return Err(LogisticRegressionError::ZeroTotalWeight);
        }

        let positive_weight = samples
            .iter()
            .enumerate()
            .filter(|(index, _)| labels[*index] == 1.0)
            .map(|(index, _)| weights.map_or(1.0, |values| values[index]))
            .sum::<f64>();
        if positive_weight == 0.0 || positive_weight == weight_sum {
            if config.fit_intercept {
                return Ok(LogisticRegressionModel {
                    uid: crate::string_indexer::generate_ml_uid("LogisticRegression"),
                    features_col: "features".to_string(),
                    label_col: "label".to_string(),
                    prediction_col: "prediction".to_string(),
                    coefficients: vec![0.0; feature_count],
                    intercept: if positive_weight == 0.0 {
                        f64::NEG_INFINITY
                    } else {
                        f64::INFINITY
                    },
                    threshold: config.threshold,
                    iterations: 0,
                    converged: true,
                    objective_history: Vec::new(),
                });
            }
        }

        // Spark's `LogisticRegression.trainImpl` (binomial, L2 only): the
        // features are standardized by their weighted sample deviation and,
        // with an intercept, centered (`fitWithMean`); Breeze's L-BFGS
        // minimizes the weighted log loss over the weight sum.
        let weight_of = |i: usize| weights.map_or(1.0, |values| values[i]);
        let dense: Vec<Vec<f64>> = samples.iter().map(MlVector::to_dense).collect();
        let mut mean = vec![0.0; feature_count];
        let mut square_weights = 0.0;
        for (i, row) in dense.iter().enumerate() {
            let w = weight_of(i);
            square_weights += w * w;
            for (m, x) in mean.iter_mut().zip(row) {
                *m += w * x;
            }
        }
        for m in &mut mean {
            *m /= weight_sum;
        }
        let mut m2 = vec![0.0; feature_count];
        for (i, row) in dense.iter().enumerate() {
            let w = weight_of(i);
            for ((v, x), m) in m2.iter_mut().zip(row).zip(&mean) {
                *v += w * (x - m) * (x - m);
            }
        }
        let denominator = weight_sum - square_weights / weight_sum;
        let inverse_std: Vec<f64> = m2
            .iter()
            .map(|v| {
                let std = if denominator > 0.0 { (v / denominator).max(0.0).sqrt() } else { 0.0 };
                if std != 0.0 { 1.0 / std } else { 0.0 }
            })
            .collect();
        let fit_with_mean = config.fit_intercept;
        let scaled_mean: Vec<f64> = mean.iter().zip(&inverse_std).map(|(m, s)| m * s).collect();
        let scaled: Vec<Vec<f64>> = dense
            .iter()
            .map(|row| {
                row.iter()
                    .zip(&inverse_std)
                    .zip(&scaled_mean)
                    .map(|((x, s), m)| if fit_with_mean { x * s - m } else { x * s })
                    .collect()
            })
            .collect();
        drop(dense);
        let parameter_count = feature_count + usize::from(config.fit_intercept);
        let mut initial = vec![0.0; parameter_count];
        if config.fit_intercept {
            initial[feature_count] = (positive_weight / (weight_sum - positive_weight)).ln();
        }
        let reg_param = config.reg_param;
        let standardization = config.standardization;
        let fit_intercept = config.fit_intercept;
        let mut cost = |parameters: &[f64]| {
            let mut loss = 0.0;
            let mut gradient = vec![0.0; parameter_count];
            for (i, row) in scaled.iter().enumerate() {
                let w = weight_of(i);
                if w == 0.0 {
                    continue;
                }
                let mut dot = 0.0;
                for (c, x) in parameters.iter().zip(row) {
                    dot += c * x;
                }
                if fit_intercept {
                    dot += parameters[feature_count];
                }
                let margin = -dot;
                let log1p_exp =
                    if margin > 0.0 { margin + (-margin).exp().ln_1p() } else { margin.exp().ln_1p() };
                loss += if labels[i] > 0.0 { w * log1p_exp } else { w * (log1p_exp - margin) };
                let multiplier = w * (1.0 / (1.0 + margin.exp()) - labels[i]);
                for (g, x) in gradient.iter_mut().zip(row) {
                    *g += multiplier * x;
                }
                if fit_intercept {
                    gradient[feature_count] += multiplier;
                }
            }
            let mut value = loss / weight_sum;
            for g in &mut gradient {
                *g /= weight_sum;
            }
            if reg_param != 0.0 {
                let mut penalty = 0.0;
                for j in 0..feature_count {
                    let c = parameters[j];
                    if standardization {
                        gradient[j] += reg_param * c;
                        penalty += c * c;
                    } else if inverse_std[j] != 0.0 {
                        let temp = c * inverse_std[j] * inverse_std[j];
                        gradient[j] += reg_param * temp;
                        penalty += c * temp;
                    }
                }
                value += 0.5 * reg_param * penalty;
            }
            (value, gradient)
        };
        let result = crate::lbfgs::minimize(&mut cost, initial, config.max_iter, config.tol);
        let mut parameters = result.x;
        if fit_with_mean {
            let shift: f64 =
                parameters[..feature_count].iter().zip(&scaled_mean).map(|(c, m)| c * m).sum();
            parameters[feature_count] -= shift;
        }
        for (c, s) in parameters[..feature_count].iter_mut().zip(&inverse_std) {
            *c *= s;
        }
        let iterations = result.history.len().saturating_sub(1);
        let converged = iterations < config.max_iter;
        let objective_history = result.history;
        let intercept_index = config.fit_intercept.then_some(feature_count);
        if parameters.iter().any(|parameter| !parameter.is_finite()) {
            return Err(LogisticRegressionError::NumericalFailure);
        }
        let intercept = intercept_index.map_or(0.0, |index| parameters[index]);
        Ok(LogisticRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("LogisticRegression"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            coefficients: parameters[..feature_count].to_vec(),
            intercept,
            threshold: config.threshold,
            iterations,
            converged,
            objective_history,
        })
    }
}

/// Fitted local binomial model with class-1 probabilities and thresholded labels.
#[derive(Clone, Debug, PartialEq)]
pub struct LogisticRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    coefficients: Vec<f64>,
    intercept: f64,
    threshold: f64,
    iterations: usize,
    converged: bool,
    /// Spark's `objectiveHistory`: the loss at each L-BFGS state.
    objective_history: Vec<f64>,
}

impl LogisticRegressionModel {
    /// The training loss at each optimizer state (Spark's summary
    /// `objectiveHistory`; `totalIterations` is its length minus one).
    pub fn objective_history(&self) -> &[f64] {
        &self.objective_history
    }

    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    pub fn intercept(&self) -> f64 {
        self.intercept
    }

    pub fn threshold(&self) -> f64 {
        self.threshold
    }

    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn converged(&self) -> bool {
        self.converged
    }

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

    /// Write in Spark 4.3.0's binary `LogisticRegressionModel` layout:
    /// `numClasses`/`numFeatures` ints, `interceptVector`,
    /// `coefficientMatrix` (1 x numFeatures, transposed storage) and
    /// `isMultinomial=false` columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LogisticRegressionError> {
        use arrow::array::{
            ArrayRef, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        if self.threshold != 0.5 {
            param_map.insert("threshold".to_string(), serde_json::json!(self.threshold));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
        default_map.insert("elasticNetParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "family".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("standardization".to_string(), serde_json::Value::Bool(true));
        default_map.insert("threshold".to_string(), serde_json::json!(0.5_f64));
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.classification.LogisticRegressionModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LogisticRegressionError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LogisticRegressionError::Persistence(format!("create data dir: {e}")))?;

        let f64_list = |values: &[f64]| {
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
        let null_i32_list = || {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, false)),
                OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
            )
        };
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
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "numClasses", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "numFeatures", "type": "integer", "nullable": false, "metadata": {}},
                udt("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT", vector_sql, "interceptVector"),
                udt("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT", matrix_sql, "coefficientMatrix"),
                {"name": "isMultinomial", "type": "boolean", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let fields = vec![
            Field::new("numClasses", DataType::Int32, false),
            Field::new("numFeatures", DataType::Int32, false),
            Field::new(
                "interceptVector",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new(
                "coefficientMatrix",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            ),
            Field::new("isMultinomial", DataType::Boolean, false),
        ];
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let intercept_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&[self.intercept])) as ArrayRef,
            ],
            None,
        );
        let matrix_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![1_i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.coefficients.len() as i32])) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&self.coefficients)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(vec![2_i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.coefficients.len() as i32])) as ArrayRef,
                Arc::new(intercept_array) as ArrayRef,
                Arc::new(matrix_array) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
            ],
        )
        .map_err(|e| LogisticRegressionError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LogisticRegressionError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| {
                LogisticRegressionError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| LogisticRegressionError::Persistence(format!("write parquet: {e}")))?;
        writer.close().map_err(|e| {
            LogisticRegressionError::Persistence(format!("close parquet writer: {e}"))
        })?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LogisticRegressionError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a Spark-written binary model. Multinomial models are rejected
    /// because this local core is binomial-only.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LogisticRegressionError> {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.classification.LogisticRegressionModel",
        )
        .map_err(LogisticRegressionError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LogisticRegressionError::Persistence(format!("read data dir: {e}")))?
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
        let data_path = data_files.first().ok_or_else(|| {
            LogisticRegressionError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LogisticRegressionError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| LogisticRegressionError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| {
                LogisticRegressionError::Persistence(format!("build parquet reader: {e}"))
            })?
            .next()
            .ok_or_else(|| LogisticRegressionError::Persistence("no data rows".to_string()))?
            .map_err(|e| LogisticRegressionError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LogisticRegressionError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, LogisticRegressionError> {
            let index = batch.schema().index_of(name).map_err(|e| {
                LogisticRegressionError::Persistence(format!("missing {name}: {e}"))
            })?;
            Ok(batch.column(index).clone())
        };
        let int_value = |name: &str| -> Result<i32, LogisticRegressionError> {
            let array = column(name)?;
            Ok(array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(format!("{name} is not Int32"))
                })?
                .value(0))
        };
        let num_classes = int_value("numClasses")?;
        if num_classes != 2 {
            return Err(LogisticRegressionError::Persistence(format!(
                "only binary logistic regression models are supported, found numClasses={num_classes}"
            )));
        }
        let is_multinomial = column("isMultinomial")?;
        let is_multinomial = is_multinomial
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence("isMultinomial is not Boolean".to_string())
            })?
            .value(0);
        if is_multinomial {
            return Err(LogisticRegressionError::Persistence(
                "multinomial logistic regression models are not supported by this binary core"
                    .to_string(),
            ));
        }
        let decode_vector =
            |array: &arrow::array::ArrayRef| -> Result<Vec<f64>, LogisticRegressionError> {
                let struct_array =
                    array
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| {
                            LogisticRegressionError::Persistence(
                                "column is not a VectorUDT struct".to_string(),
                            )
                        })?;
                let kind = struct_array
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence("vector type is not Int8".to_string())
                    })?
                    .value(0);
                let values_list = struct_array
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector values is not a list".to_string(),
                        )
                    })?;
                let values_array = values_list.value(0);
                let values = values_array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector values are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .to_vec();
                if kind == 1 {
                    return Ok(values);
                }
                let size = struct_array
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence("vector size is not Int32".to_string())
                    })?
                    .value(0) as usize;
                let indices_list = struct_array
                    .column(2)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector indices is not a list".to_string(),
                        )
                    })?;
                let indices_array = indices_list.value(0);
                let indices = indices_array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector indices are not Int32".to_string(),
                        )
                    })?;
                let mut dense = vec![0.0_f64; size];
                for (position, &value) in values.iter().enumerate() {
                    dense[indices.value(position) as usize] = value;
                }
                Ok(dense)
            };
        let intercept_values = decode_vector(&column("interceptVector")?)?;
        let intercept = intercept_values.first().copied().unwrap_or(0.0);
        let matrix_array = column("coefficientMatrix")?;
        let matrix_struct = matrix_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix is not a MatrixUDT struct".to_string(),
                )
            })?;
        let matrix_type = matrix_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix type is not Int8".to_string(),
                )
            })?
            .value(0);
        let num_rows = matrix_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix numRows is not Int32".to_string(),
                )
            })?
            .value(0);
        let values_list = matrix_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix values is not a list".to_string(),
                )
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix values are not Float64".to_string(),
                )
            })?
            .values()
            .to_vec();
        let coefficients = if matrix_type == 1 {
            if num_rows != 1 {
                return Err(LogisticRegressionError::Persistence(format!(
                    "expected a single coefficient row, found numRows={num_rows}"
                )));
            }
            values
        } else {
            let num_cols = matrix_struct
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(
                        "coefficientMatrix numCols is not Int32".to_string(),
                    )
                })?
                .value(0) as usize;
            let col_ptrs_list = matrix_struct
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(
                        "coefficientMatrix colPtrs is not a list".to_string(),
                    )
                })?;
            let row_indices_list = matrix_struct
                .column(4)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(
                        "coefficientMatrix rowIndices is not a list".to_string(),
                    )
                })?;
            let col_ptrs_array = col_ptrs_list.value(0);
            let col_ptrs = col_ptrs_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(
                        "coefficientMatrix colPtrs are not Int32".to_string(),
                    )
                })?
                .values()
                .to_vec();
            let row_indices_array = row_indices_list.value(0);
            let row_indices = row_indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(
                        "coefficientMatrix rowIndices are not Int32".to_string(),
                    )
                })?
                .values()
                .to_vec();
            let mut first_row = vec![0.0_f64; num_cols];
            for col in 0..num_cols {
                let start = col_ptrs[col] as usize;
                let end = col_ptrs[col + 1] as usize;
                for position in start..end {
                    if row_indices[position] == 0 {
                        first_row[col] = values[position];
                    }
                }
            }
            first_row
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("LogisticRegression")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            coefficients,
            intercept,
            threshold: params
                .get("threshold")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.5),
            iterations: 0,
            converged: false,
            objective_history: Vec::new(),
        })
    }

    pub fn predict_probability(&self, vector: &MlVector) -> Result<f64, LogisticRegressionError> {
        if vector.size() != self.coefficients.len() {
            return Err(LogisticRegressionError::DimensionMismatch {
                sample: 0,
                expected: self.coefficients.len(),
                actual: vector.size(),
            });
        }
        validate_vector(vector, 0)?;
        let margin = dot_vector(vector, &self.coefficients) + self.intercept;
        Ok(sigmoid(margin))
    }

    /// Returns `[P(class 0), P(class 1)]`.
    pub fn predict_proba(&self, vector: &MlVector) -> Result<Vec<f64>, LogisticRegressionError> {
        let positive = self.predict_probability(vector)?;
        Ok(vec![1.0 - positive, positive])
    }

    /// Returns numeric class label `0.0` or `1.0`; equality with the threshold
    /// predicts class 0, matching Spark's strict probability comparison.
    pub fn predict(&self, vector: &MlVector) -> Result<f64, LogisticRegressionError> {
        Ok(if self.predict_probability(vector)? > self.threshold {
            1.0
        } else {
            0.0
        })
    }
}

/// Fitted multinomial (softmax) logistic regression model, mirroring
/// Spark's `LogisticRegressionModel` with `isMultinomial=true`:
/// `coefficientMatrix` is classes x features (row-major
/// `[class][feature]` here, Spark's transposed storage) and
/// `interceptVector` holds one intercept
/// per class. Class labels are the sorted distinct training labels
/// mapped to indices `0..num_classes` (Spark requires labels already
/// encoded `0..k-1`; prediction returns the original label value).
#[derive(Clone, Debug, PartialEq)]
pub struct MulticlassLogisticRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    num_classes: usize,
    classes: Vec<f64>,
    coefficients: Vec<f64>,
    intercepts: Vec<f64>,
    iterations: usize,
    converged: bool,
}

impl MulticlassLogisticRegressionModel {
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    pub fn intercepts(&self) -> &[f64] {
        &self.intercepts
    }

    pub fn num_classes(&self) -> usize {
        self.num_classes
    }

    pub fn classes(&self) -> &[f64] {
        &self.classes
    }

    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn converged(&self) -> bool {
        self.converged
    }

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

    fn num_features(&self) -> usize {
        if self.num_classes == 0 {
            0
        } else {
            self.coefficients.len() / self.num_classes
        }
    }

    pub fn margins(&self, vector: &MlVector) -> Result<Vec<f64>, LogisticRegressionError> {
        let num_features = self.num_features();
        if vector.size() != num_features {
            return Err(LogisticRegressionError::DimensionMismatch {
                sample: 0,
                expected: num_features,
                actual: vector.size(),
            });
        }
        validate_vector(vector, 0)?;
        let dense = vector.to_dense();
        let mut margins = self.intercepts.clone();
        for f in 0..num_features {
            let x = dense[f];
            if x != 0.0 {
                for k in 0..self.num_classes {
                    margins[k] += x * self.coefficients[k * num_features + f];
                }
            }
        }
        Ok(margins)
    }

    pub fn probabilities(&self, vector: &MlVector) -> Result<Vec<f64>, LogisticRegressionError> {
        let margins = self.margins(vector)?;
        let max_margin = margins.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let exps: Vec<f64> = margins.iter().map(|m| (m - max_margin).exp()).collect();
        let sum: f64 = exps.iter().sum();
        Ok(exps.iter().map(|e| e / sum).collect())
    }

    pub fn predict(&self, vector: &MlVector) -> Result<f64, LogisticRegressionError> {
        let margins = self.margins(vector)?;
        let mut best = 0_usize;
        for k in 1..self.num_classes {
            if margins[k] > margins[best] {
                best = k;
            }
        }
        Ok(self.classes[best])
    }

    /// Write in Spark 4.3.0's multinomial `LogisticRegressionModel`
    /// layout (`isMultinomial=true`, transposed dense coefficient
    /// matrix `numClasses x numFeatures`).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LogisticRegressionError> {
        use arrow::array::{
            ArrayRef, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
        default_map.insert("elasticNetParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "family".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert(
            "rawPredictionCol".to_string(),
            serde_json::Value::String("rawPrediction".to_string()),
        );
        default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("standardization".to_string(), serde_json::Value::Bool(true));
        default_map.insert("threshold".to_string(), serde_json::json!(0.5_f64));
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.classification.LogisticRegressionModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LogisticRegressionError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LogisticRegressionError::Persistence(format!("create data dir: {e}")))?;
        let f64_list = |values: &[f64]| {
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
        let null_i32_list = || {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, false)),
                OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
            )
        };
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
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "numClasses", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "numFeatures", "type": "integer", "nullable": false, "metadata": {}},
                udt("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT", vector_sql, "interceptVector"),
                udt("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT", matrix_sql, "coefficientMatrix"),
                {"name": "isMultinomial", "type": "boolean", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let fields = vec![
            Field::new("numClasses", DataType::Int32, false),
            Field::new("numFeatures", DataType::Int32, false),
            Field::new(
                "interceptVector",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new(
                "coefficientMatrix",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            ),
            Field::new("isMultinomial", DataType::Boolean, false),
        ];
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let intercept_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&self.intercepts)) as ArrayRef,
            ],
            None,
        );
        let matrix_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.num_classes as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.num_features() as i32])) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&self.coefficients)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(vec![self.num_classes as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.num_features() as i32])) as ArrayRef,
                Arc::new(intercept_array) as ArrayRef,
                Arc::new(matrix_array) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ],
        )
        .map_err(|e| LogisticRegressionError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LogisticRegressionError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| {
                LogisticRegressionError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| LogisticRegressionError::Persistence(format!("write parquet: {e}")))?;
        writer.close().map_err(|e| {
            LogisticRegressionError::Persistence(format!("close parquet writer: {e}"))
        })?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LogisticRegressionError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a Spark-written multinomial model (`isMultinomial=true`).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LogisticRegressionError> {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.classification.LogisticRegressionModel",
        )
        .map_err(LogisticRegressionError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LogisticRegressionError::Persistence(format!("read data dir: {e}")))?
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
        let data_path = data_files.first().ok_or_else(|| {
            LogisticRegressionError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LogisticRegressionError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| LogisticRegressionError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| {
                LogisticRegressionError::Persistence(format!("build parquet reader: {e}"))
            })?
            .next()
            .ok_or_else(|| LogisticRegressionError::Persistence("no data rows".to_string()))?
            .map_err(|e| LogisticRegressionError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LogisticRegressionError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, LogisticRegressionError> {
            let index = batch.schema().index_of(name).map_err(|e| {
                LogisticRegressionError::Persistence(format!("missing {name}: {e}"))
            })?;
            Ok(batch.column(index).clone())
        };
        let int_value = |name: &str| -> Result<i32, LogisticRegressionError> {
            let array = column(name)?;
            Ok(array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LogisticRegressionError::Persistence(format!("{name} is not Int32"))
                })?
                .value(0))
        };
        let num_classes = int_value("numClasses")?;
        let num_features = int_value("numFeatures")?;
        if num_classes < 2 {
            return Err(LogisticRegressionError::Persistence(format!(
                "invalid numClasses={num_classes} for multinomial model"
            )));
        }
        let is_multinomial = column("isMultinomial")?
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence("isMultinomial is not Boolean".to_string())
            })?
            .value(0);
        if !is_multinomial {
            return Err(LogisticRegressionError::Persistence(
                "expected a multinomial model (isMultinomial=true); use LogisticRegressionModel::load for binary models".to_string(),
            ));
        }
        let decode_dense_vector =
            |array: &arrow::array::ArrayRef| -> Result<Vec<f64>, LogisticRegressionError> {
                let struct_array =
                    array
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| {
                            LogisticRegressionError::Persistence(
                                "column is not a VectorUDT struct".to_string(),
                            )
                        })?;
                let kind = struct_array
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence("vector type is not Int8".to_string())
                    })?
                    .value(0);
                if kind != 1 {
                    return Err(LogisticRegressionError::Persistence(format!(
                        "expected dense vector (type=1), found type={kind}"
                    )));
                }
                let values_list = struct_array
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector values is not a list".to_string(),
                        )
                    })?;
                let values_array = values_list.value(0);
                Ok(values_array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        LogisticRegressionError::Persistence(
                            "vector values are not Float64".to_string(),
                        )
                    })?
                    .values()
                    .to_vec())
            };
        let intercepts = decode_dense_vector(&column("interceptVector")?)?;
        if intercepts.len() != num_classes as usize {
            return Err(LogisticRegressionError::Persistence(format!(
                "interceptVector length {} != numClasses {num_classes}",
                intercepts.len()
            )));
        }
        let matrix_struct = column("coefficientMatrix")?;
        let matrix_struct = matrix_struct
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix is not a MatrixUDT struct".to_string(),
                )
            })?;
        let matrix_type = matrix_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix type is not Int8".to_string(),
                )
            })?
            .value(0);
        if matrix_type != 1 {
            return Err(LogisticRegressionError::Persistence(format!(
                "expected dense coefficientMatrix (type=1), found type={matrix_type}"
            )));
        }
        let num_rows = matrix_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix numRows is not Int32".to_string(),
                )
            })?
            .value(0);
        let num_cols = matrix_struct
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix numCols is not Int32".to_string(),
                )
            })?
            .value(0);
        if num_rows != num_classes || num_cols != num_features {
            return Err(LogisticRegressionError::Persistence(format!(
                "coefficientMatrix is {num_rows}x{num_cols}, expected {num_classes}x{num_features} (transposed)"
            )));
        }
        let values_list = matrix_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix values is not a list".to_string(),
                )
            })?;
        let values_array = values_list.value(0);
        let coefficients = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LogisticRegressionError::Persistence(
                    "coefficientMatrix values are not Float64".to_string(),
                )
            })?
            .values()
            .to_vec();
        if coefficients.len() != num_classes as usize * num_features as usize {
            return Err(LogisticRegressionError::Persistence(format!(
                "coefficientMatrix values length {} != numClasses*numFeatures",
                coefficients.len()
            )));
        }
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("LogisticRegression")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            num_classes: num_classes as usize,
            classes: (0..num_classes).map(|k| k as f64).collect(),
            coefficients,
            intercepts,
            iterations: 0,
            converged: false,
        })
    }
}

impl LogisticRegression {
    /// Fit multinomial (softmax) logistic regression. Labels are mapped
    /// from their sorted distinct values to class indices `0..k-1`.
    pub fn fit_multiclass(
        samples: &[MlVector],
        labels: &[f64],
        weights: Option<&[f64]>,
        config: LogisticRegressionConfig,
    ) -> Result<MulticlassLogisticRegressionModel, LogisticRegressionError> {
        validate_inputs_inner(samples, labels, weights, &config, false)?;
        let feature_count = samples[0].size();
        let weight_sum = weights.map_or(samples.len() as f64, |values| values.iter().sum());
        if !weight_sum.is_finite() || weight_sum <= 0.0 {
            return Err(LogisticRegressionError::ZeroTotalWeight);
        }
        let mut classes: Vec<f64> = labels.to_vec();
        classes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        classes.dedup();
        let num_classes = classes.len();
        if num_classes < 2 {
            return Err(LogisticRegressionError::TooFewClasses {
                classes: num_classes,
            });
        }
        let class_indexes: Vec<usize> = labels
            .iter()
            .map(|label| {
                classes
                    .iter()
                    .position(|c| c == label)
                    .expect("label from distinct set")
            })
            .collect();
        let fit_intercept = config.fit_intercept;
        let parameter_count =
            feature_count * num_classes + if fit_intercept { num_classes } else { 0 };
        let mut parameters = vec![0.0; parameter_count];
        if fit_intercept {
            let mut freq = vec![0.0; num_classes];
            for (i, &k) in class_indexes.iter().enumerate() {
                freq[k] += weights.map_or(1.0, |values| values[i]);
            }
            for k in 0..num_classes {
                parameters[feature_count * num_classes + k] = (freq[k] / weight_sum).ln();
            }
        }
        let dense_samples: Vec<Vec<f64>> = samples.iter().map(|v| v.to_dense()).collect();
        let (mut objective, mut gradient) = multiclass_objective_and_gradient(
            &dense_samples,
            &class_indexes,
            weights,
            weight_sum,
            config.reg_param,
            feature_count,
            num_classes,
            fit_intercept,
            &parameters,
        )?;
        let mut history = Vec::<(Vec<f64>, Vec<f64>, f64)>::new();
        let mut converged =
            gradient_norm(&gradient) <= config.tol * parameter_norm(&parameters).max(1.0);
        let mut iterations = 0;
        while !converged && iterations < config.max_iter {
            let mut direction = lbfgs_direction(&gradient, &history);
            if !dot(&gradient, &direction).is_finite() || dot(&gradient, &direction) >= 0.0 {
                direction = gradient.iter().map(|value| -value).collect();
            }
            let descent = dot(&gradient, &direction);
            let mut step = 1.0;
            let mut candidate = None;
            for _ in 0..MAX_LINE_SEARCH {
                let trial = parameters
                    .iter()
                    .zip(&direction)
                    .map(|(parameter, delta)| parameter + step * delta)
                    .collect::<Vec<_>>();
                match multiclass_objective_and_gradient(
                    &dense_samples,
                    &class_indexes,
                    weights,
                    weight_sum,
                    config.reg_param,
                    feature_count,
                    num_classes,
                    fit_intercept,
                    &trial,
                ) {
                    Ok((trial_objective, trial_gradient))
                        if trial_objective <= objective + 1e-4 * step * descent =>
                    {
                        candidate = Some((trial, trial_objective, trial_gradient));
                        break;
                    }
                    _ => step *= 0.5,
                }
            }
            let Some((next_parameters, next_objective, next_gradient)) = candidate else {
                break;
            };
            let s = subtract(&next_parameters, &parameters);
            let y = subtract(&next_gradient, &gradient);
            let sy = dot(&s, &y);
            if sy > 0.0 && sy.is_finite() {
                if history.len() == LBFGS_MEMORY {
                    history.remove(0);
                }
                history.push((s, y, 1.0 / sy));
            }
            parameters = next_parameters;
            objective = next_objective;
            gradient = next_gradient;
            iterations += 1;
            converged =
                gradient_norm(&gradient) <= config.tol * parameter_norm(&parameters).max(1.0);
        }
        if parameters.iter().any(|parameter| !parameter.is_finite()) {
            return Err(LogisticRegressionError::NumericalFailure);
        }
        let coefficients = parameters[..feature_count * num_classes].to_vec();
        let intercepts = if fit_intercept {
            parameters[feature_count * num_classes..].to_vec()
        } else {
            vec![0.0; num_classes]
        };
        Ok(MulticlassLogisticRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("LogisticRegression"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            num_classes,
            classes,
            coefficients,
            intercepts,
            iterations,
            converged,
        })
    }
}

fn multiclass_objective_and_gradient(
    dense_samples: &[Vec<f64>],
    class_indexes: &[usize],
    weights: Option<&[f64]>,
    weight_sum: f64,
    reg_param: f64,
    feature_count: usize,
    num_classes: usize,
    fit_intercept: bool,
    parameters: &[f64],
) -> Result<(f64, Vec<f64>), LogisticRegressionError> {
    let coefficients = &parameters[..feature_count * num_classes];
    let mut objective = 0.0;
    let mut gradient = vec![0.0; parameters.len()];
    for sample in 0..dense_samples.len() {
        let weight = weights.map_or(1.0, |values| values[sample]);
        if weight == 0.0 {
            continue;
        }
        let x = &dense_samples[sample];
        let mut margins = vec![0.0_f64; num_classes];
        for f in 0..feature_count {
            if x[f] != 0.0 {
                for k in 0..num_classes {
                    margins[k] += x[f] * coefficients[k * feature_count + f];
                }
            }
        }
        if fit_intercept {
            for k in 0..num_classes {
                margins[k] += parameters[feature_count * num_classes + k];
            }
        }
        let max_margin = margins.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let exps: Vec<f64> = margins.iter().map(|m| (m - max_margin).exp()).collect();
        let sum: f64 = exps.iter().sum();
        let target = class_indexes[sample];
        objective += weight * (max_margin + sum.ln() - margins[target]) / weight_sum;
        for k in 0..num_classes {
            let residual =
                weight * (exps[k] / sum - if k == target { 1.0 } else { 0.0 }) / weight_sum;
            for f in 0..feature_count {
                gradient[k * feature_count + f] += residual * x[f];
            }
            if fit_intercept {
                gradient[feature_count * num_classes + k] += residual;
            }
        }
    }
    for index in 0..feature_count * num_classes {
        objective += 0.5 * reg_param * coefficients[index] * coefficients[index];
        gradient[index] += reg_param * coefficients[index];
    }
    if !objective.is_finite() || gradient.iter().any(|value| !value.is_finite()) {
        return Err(LogisticRegressionError::NumericalFailure);
    }
    Ok((objective, gradient))
}

fn validate_inputs(
    samples: &[MlVector],
    labels: &[f64],
    weights: Option<&[f64]>,
    config: &LogisticRegressionConfig,
) -> Result<(), LogisticRegressionError> {
    validate_inputs_inner(samples, labels, weights, config, true)
}

fn validate_inputs_inner(
    samples: &[MlVector],
    labels: &[f64],
    weights: Option<&[f64]>,
    config: &LogisticRegressionConfig,
    require_binary_labels: bool,
) -> Result<(), LogisticRegressionError> {
    if samples.is_empty() {
        return Err(LogisticRegressionError::EmptyInput);
    }
    if samples.len() != labels.len() {
        return Err(LogisticRegressionError::LabelCountMismatch {
            samples: samples.len(),
            labels: labels.len(),
        });
    }
    if let Some(weights) = weights {
        if weights.len() != samples.len() {
            return Err(LogisticRegressionError::WeightCountMismatch {
                samples: samples.len(),
                weights: weights.len(),
            });
        }
    }
    if !config.reg_param.is_finite() || config.reg_param < 0.0 {
        return Err(LogisticRegressionError::InvalidRegParam(config.reg_param));
    }
    if config.max_iter == 0 {
        return Err(LogisticRegressionError::InvalidMaxIter);
    }
    if !config.tol.is_finite() || config.tol <= 0.0 {
        return Err(LogisticRegressionError::InvalidTolerance(config.tol));
    }
    if !config.threshold.is_finite() || !(0.0..=1.0).contains(&config.threshold) {
        return Err(LogisticRegressionError::InvalidThreshold(config.threshold));
    }
    let expected = samples[0].size();
    for (sample, vector) in samples.iter().enumerate() {
        if vector.size() != expected {
            return Err(LogisticRegressionError::DimensionMismatch {
                sample,
                expected,
                actual: vector.size(),
            });
        }
        validate_vector(vector, sample)?;
        if require_binary_labels && labels[sample] != 0.0 && labels[sample] != 1.0 {
            return Err(LogisticRegressionError::InvalidLabel {
                sample,
                label: labels[sample],
            });
        }
        if let Some(weights) = weights {
            if !weights[sample].is_finite() || weights[sample] < 0.0 {
                return Err(LogisticRegressionError::InvalidWeight {
                    sample,
                    weight: weights[sample],
                });
            }
        }
    }
    Ok(())
}

fn validate_vector(vector: &MlVector, sample: usize) -> Result<(), LogisticRegressionError> {
    let values = match vector {
        MlVector::Dense(values) => values.as_slice(),
        MlVector::Sparse(vector) => vector.values.as_slice(),
    };
    if let Some(index) = values.iter().position(|value| !value.is_finite()) {
        let index = match vector {
            MlVector::Dense(_) => index,
            MlVector::Sparse(vector) => vector.indices[index],
        };
        return Err(LogisticRegressionError::NonFiniteFeature { sample, index });
    }
    Ok(())
}

fn dot_vector(vector: &MlVector, coefficients: &[f64]) -> f64 {
    match vector {
        MlVector::Dense(values) => values.iter().zip(coefficients).map(|(x, w)| x * w).sum(),
        MlVector::Sparse(vector) => sparse_dot(vector, coefficients),
    }
}

fn sparse_dot(vector: &SparseVector, coefficients: &[f64]) -> f64 {
    vector
        .indices
        .iter()
        .zip(&vector.values)
        .map(|(&index, value)| coefficients[index] * value)
        .sum()
}

#[allow(dead_code)]
fn add_scaled_vector(vector: &MlVector, scale: f64, gradient: &mut [f64]) {
    match vector {
        MlVector::Dense(values) => {
            for (gradient, value) in gradient.iter_mut().zip(values) {
                *gradient += scale * value;
            }
        }
        MlVector::Sparse(vector) => {
            for (&index, value) in vector.indices.iter().zip(&vector.values) {
                gradient[index] += scale * value;
            }
        }
    }
}

#[allow(dead_code)]
fn objective_and_gradient(
    samples: &[MlVector],
    labels: &[f64],
    weights: Option<&[f64]>,
    weight_sum: f64,
    reg_param: f64,
    intercept_index: Option<usize>,
    parameters: &[f64],
) -> Result<(f64, Vec<f64>), LogisticRegressionError> {
    let feature_count = samples[0].size();
    let coefficients = &parameters[..feature_count];
    let mut objective = 0.0;
    let mut gradient = vec![0.0; parameters.len()];
    for sample in 0..samples.len() {
        let weight = weights.map_or(1.0, |values| values[sample]);
        if weight == 0.0 {
            continue;
        }
        let margin = dot_vector(&samples[sample], coefficients)
            + intercept_index.map_or(0.0, |index| parameters[index]);
        let probability = sigmoid(margin);
        let loss = if margin >= 0.0 {
            margin + (-margin).exp().ln_1p() - labels[sample] * margin
        } else {
            // softplus(margin) = ln(1 + exp(margin)) for margin < 0.
            margin.exp().ln_1p() - labels[sample] * margin
        };
        objective += weight * loss / weight_sum;
        let residual = weight * (probability - labels[sample]) / weight_sum;
        add_scaled_vector(&samples[sample], residual, &mut gradient[..feature_count]);
        if let Some(index) = intercept_index {
            gradient[index] += residual;
        }
    }
    for index in 0..feature_count {
        objective += 0.5 * reg_param * coefficients[index] * coefficients[index];
        gradient[index] += reg_param * coefficients[index];
    }
    if !objective.is_finite() || gradient.iter().any(|value| !value.is_finite()) {
        return Err(LogisticRegressionError::NumericalFailure);
    }
    Ok((objective, gradient))
}

fn sigmoid(value: f64) -> f64 {
    if value >= 0.0 {
        1.0 / (1.0 + (-value).exp())
    } else {
        let exp = value.exp();
        exp / (1.0 + exp)
    }
}

fn lbfgs_direction(gradient: &[f64], history: &[(Vec<f64>, Vec<f64>, f64)]) -> Vec<f64> {
    if history.is_empty() {
        return gradient.iter().map(|value| -value).collect();
    }
    let mut q = gradient.to_vec();
    let mut alphas = Vec::with_capacity(history.len());
    for (s, y, rho) in history.iter().rev() {
        let alpha = rho * dot(s, &q);
        alphas.push(alpha);
        for (q, y) in q.iter_mut().zip(y) {
            *q -= alpha * y;
        }
    }
    let (last_s, last_y, _) = history.last().expect("history is not empty");
    let yy = dot(last_y, last_y);
    let gamma = if yy > 0.0 {
        dot(last_s, last_y) / yy
    } else {
        1.0
    };
    let mut r = q.into_iter().map(|value| gamma * value).collect::<Vec<_>>();
    for ((s, y, rho), alpha) in history.iter().zip(alphas.iter().rev()) {
        let beta = rho * dot(y, &r);
        for (r, s) in r.iter_mut().zip(s) {
            *r += s * (alpha - beta);
        }
    }
    r.into_iter().map(|value| -value).collect()
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(left, right)| left * right)
        .sum()
}

fn subtract(left: &[f64], right: &[f64]) -> Vec<f64> {
    left.iter()
        .zip(right)
        .map(|(left, right)| left - right)
        .collect()
}

fn gradient_norm(gradient: &[f64]) -> f64 {
    gradient
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt()
}

fn parameter_norm(parameters: &[f64]) -> f64 {
    parameters
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt()
}
