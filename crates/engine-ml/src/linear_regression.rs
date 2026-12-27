//! Local batch linear regression over Spark ML dense and sparse vectors.
//!
//! The solver uses incremental Givens QR, so it keeps only an upper-triangular
//! factor rather than a design matrix. L2 regularization is implemented by
//! augmenting the system with diagonal rows; the intercept is not regularized.
//! This is an algorithm core only: Spark's DataFrame API, distributed solvers,
//! elastic net, standardization, bounds, and persistence are not implemented.

use std::fmt;

use crate::MlVector;

/// Upper bound for local normal-system storage (`features^2` f64 values).
/// This protects a notebook from accidental high-dimensional dense fitting.
pub(crate) const MAX_FEATURES: usize = 2048;

/// Local Spark-style linear-regression estimator core.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LinearRegression {
    fit_intercept: bool,
    reg_param: f64,
    standardization: bool,
}

impl Default for LinearRegression {
    fn default() -> Self {
        Self::new()
    }
}

impl LinearRegression {
    pub fn new() -> Self {
        Self {
            fit_intercept: true,
            reg_param: 0.0,
            standardization: true,
        }
    }

    pub fn with_fit_intercept(mut self, fit_intercept: bool) -> Self {
        self.fit_intercept = fit_intercept;
        self
    }

    /// Whether to standardize features before applying L2 regularization
    /// (matches Spark MLlib `LinearRegression.standardization`, default `true`).
    pub fn with_standardization(mut self, standardization: bool) -> Self {
        self.standardization = standardization;
        self
    }

    /// Set the local L2 coefficient. `reg_param` must be finite and nonnegative.
    pub fn with_reg_param(mut self, reg_param: f64) -> Result<Self, LinearRegressionError> {
        if !reg_param.is_finite() || reg_param < 0.0 {
            return Err(LinearRegressionError::InvalidRegParam(reg_param));
        }
        self.reg_param = reg_param;
        Ok(self)
    }

    pub fn fit_intercept(&self) -> bool {
        self.fit_intercept
    }

    pub fn standardization(&self) -> bool {
        self.standardization
    }

    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }

    /// Fit a local batch of feature vectors and numeric labels.
    ///
    /// Optional weights must be finite and nonnegative. The default objective
    /// is weighted least squares; a positive `reg_param` adds an L2 penalty to
    /// feature coefficients while leaving the intercept unpenalized.
    pub fn fit(
        &self,
        features: &[MlVector],
        labels: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<LinearRegressionModel, LinearRegressionError> {
        if features.is_empty() {
            return Err(LinearRegressionError::EmptyInput);
        }
        if features.len() != labels.len() {
            return Err(LinearRegressionError::LengthMismatch {
                features: features.len(),
                labels: labels.len(),
            });
        }
        if let Some(weights) = weights {
            if weights.len() != features.len() {
                return Err(LinearRegressionError::WeightLengthMismatch {
                    rows: features.len(),
                    weights: weights.len(),
                });
            }
        }
        let feature_count = features[0].size();
        if feature_count > MAX_FEATURES {
            return Err(LinearRegressionError::TooManyFeatures {
                features: feature_count,
                max: MAX_FEATURES,
            });
        }
        let mut dimension = feature_count;
        if self.fit_intercept {
            dimension += 1;
        }
        let mut qr = GivensQr::new(dimension);
        let intercept_index = self.fit_intercept.then_some(feature_count);
        let mut total_weight = 0.0;
        let mut usable_rows = 0usize;
        let mut x_mean = vec![0.0_f64; feature_count];
        let mut x_m2 = vec![0.0_f64; feature_count];
        let mut y_mean = 0.0_f64;
        let mut y_m2 = 0.0_f64;

        for row in 0..features.len() {
            let vector = &features[row];
            if vector.size() != feature_count {
                return Err(LinearRegressionError::DimensionMismatch {
                    row,
                    expected: feature_count,
                    actual: vector.size(),
                });
            }
            if !labels[row].is_finite() {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "label",
                    row,
                    index: None,
                });
            }
            let weight = weights.map_or(1.0, |values| values[row]);
            if !weight.is_finite() || weight < 0.0 {
                return Err(LinearRegressionError::InvalidWeight { row, weight });
            }
            let non_finite_index = match vector {
                MlVector::Dense(values) => values.iter().position(|value| !value.is_finite()),
                MlVector::Sparse(sparse) => sparse
                    .indices()
                    .iter()
                    .zip(sparse.values())
                    .find_map(|(&index, value)| (!value.is_finite()).then_some(index)),
            };
            if let Some(index) = non_finite_index {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "feature",
                    row,
                    index: Some(index),
                });
            }
            let prev_weight = total_weight;
            total_weight += weight;
            if weight == 0.0 {
                continue;
            }
            let dy = labels[row] - y_mean;
            y_mean += (weight / total_weight) * dy;
            y_m2 += weight * dy * (labels[row] - y_mean);
            let dense_vals = vector.to_dense();
            for j in 0..feature_count {
                let dx = dense_vals[j] - x_mean[j];
                x_mean[j] += (weight / total_weight) * dx;
                x_m2[j] += weight * dx * (dense_vals[j] - x_mean[j]);
            }
            let _ = prev_weight;
            let scale = weight.sqrt();
            let mut design_row = vec![0.0; dimension];
            for (index, value) in dense_vals.iter().enumerate() {
                design_row[index] = value * scale;
            }
            if let Some(intercept) = intercept_index {
                design_row[intercept] = scale;
            }
            let scaled_label = labels[row] * scale;
            if !scaled_label.is_finite() || design_row.iter().any(|value| !value.is_finite()) {
                return Err(LinearRegressionError::NumericalOverflow);
            }
            qr.push_row(&mut design_row, scaled_label);
            usable_rows += 1;
        }

        if !total_weight.is_finite() {
            return Err(LinearRegressionError::WeightSumOverflow);
        }
        if total_weight == 0.0 || usable_rows == 0 {
            return Err(LinearRegressionError::ZeroTotalWeight);
        }

        if self.reg_param > 0.0 {
            let y_std = (y_m2 / total_weight).max(0.0).sqrt();
            let effective_reg = if y_std > 0.0 {
                self.reg_param / y_std
            } else {
                self.reg_param
            };
            let base_penalty = (total_weight * effective_reg).sqrt();
            for feature in 0..feature_count {
                let feat_scale = if self.standardization {
                    (x_m2[feature] / total_weight).max(0.0).sqrt()
                } else {
                    1.0
                };
                let penalty = base_penalty * feat_scale;
                if penalty > 0.0 {
                    let mut row = vec![0.0; dimension];
                    row[feature] = penalty;
                    qr.push_row(&mut row, 0.0);
                }
            }
        }

        let solution = qr.solve()?;
        if solution.iter().any(|value| !value.is_finite()) {
            return Err(LinearRegressionError::NumericalOverflow);
        }
        let coefficients = solution[..feature_count].to_vec();
        let intercept = intercept_index.map_or(0.0, |index| solution[index]);
        Ok(LinearRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("LinearRegression"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            coefficients,
            intercept,
        })
    }
}

/// Fitted local linear-regression model.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    coefficients: Vec<f64>,
    intercept: f64,
}

impl LinearRegressionModel {
    pub(crate) fn from_solved(coefficients: Vec<f64>, intercept: f64) -> Self {
        Self {
            uid: crate::string_indexer::generate_ml_uid("LinearRegression"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            coefficients,
            intercept,
        }
    }

    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
    }

    pub fn intercept(&self) -> f64 {
        self.intercept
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

    /// Write in Spark 4.3.0's `LinearRegressionModel` layout: `intercept`
    /// double, `coefficients` VectorUDT and `scale` double columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), LinearRegressionError> {
        use arrow::array::{ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StructArray};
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
        default_map.insert("epsilon".to_string(), serde_json::json!(1.35_f64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "loss".to_string(),
            serde_json::Value::String("squaredError".to_string()),
        );
        default_map.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "solver".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert("standardization".to_string(), serde_json::Value::Bool(true));
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.regression.LinearRegressionModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(LinearRegressionError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| LinearRegressionError::Persistence(format!("create data dir: {e}")))?;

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
        let fields = vec![
            Field::new("intercept", DataType::Float64, false),
            Field::new(
                "coefficients",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new("scale", DataType::Float64, false),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "intercept", "type": "double", "nullable": false, "metadata": {}},
                {
                    "name": "coefficients",
                    "type": {
                        "type": "udt",
                        "class": "org.apache.spark.ml.linalg.VectorUDT",
                        "pyClass": "pyspark.ml.linalg.VectorUDT",
                        "sqlType": {
                            "type": "struct",
                            "fields": [
                                {"name": "type", "type": "byte", "nullable": false, "metadata": {}},
                                {"name": "size", "type": "integer", "nullable": true, "metadata": {}},
                                {"name": "indices", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}},
                                {"name": "values", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}}
                            ]
                        }
                    },
                    "nullable": true,
                    "metadata": {}
                },
                {"name": "scale", "type": "double", "nullable": false, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.coefficients.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(self.coefficients.clone())) as ArrayRef,
            None,
        );
        let null_indices = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let coefficients = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_indices) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Float64Array::from(vec![self.intercept])) as ArrayRef,
                Arc::new(coefficients) as ArrayRef,
                Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
            ],
        )
        .map_err(|e| LinearRegressionError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| LinearRegressionError::Persistence(format!("create data file: {e}")))?;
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
                LinearRegressionError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| LinearRegressionError::Persistence(format!("write parquet: {e}")))?;
        writer.close().map_err(|e| {
            LinearRegressionError::Persistence(format!("close parquet writer: {e}"))
        })?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| LinearRegressionError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, LinearRegressionError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.regression.LinearRegressionModel",
        )
        .map_err(LinearRegressionError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| LinearRegressionError::Persistence(format!("read data dir: {e}")))?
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
            LinearRegressionError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| LinearRegressionError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| LinearRegressionError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| LinearRegressionError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| LinearRegressionError::Persistence("no data rows".to_string()))?
            .map_err(|e| LinearRegressionError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(LinearRegressionError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, LinearRegressionError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| LinearRegressionError::Persistence(format!("missing {name}: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let intercept = column("intercept")?;
        let intercept = intercept
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LinearRegressionError::Persistence("intercept is not Float64".to_string())
            })?
            .value(0);
        let coefficients_array = column("coefficients")?;
        let coefficients_struct = coefficients_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                LinearRegressionError::Persistence(
                    "coefficients is not a VectorUDT struct".to_string(),
                )
            })?;
        let kind = coefficients_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                LinearRegressionError::Persistence("coefficients type is not Int8".to_string())
            })?
            .value(0);
        let values_list = coefficients_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                LinearRegressionError::Persistence("coefficients values is not a list".to_string())
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                LinearRegressionError::Persistence(
                    "coefficients values are not Float64".to_string(),
                )
            })?
            .values()
            .to_vec();
        let coefficients = if kind == 1 {
            values
        } else {
            let size = coefficients_struct
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LinearRegressionError::Persistence("coefficients size is not Int32".to_string())
                })?
                .value(0) as usize;
            let indices_list = coefficients_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    LinearRegressionError::Persistence(
                        "coefficients indices is not a list".to_string(),
                    )
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    LinearRegressionError::Persistence(
                        "coefficients indices are not Int32".to_string(),
                    )
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("LinearRegression")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            coefficients,
            intercept,
        })
    }

    pub fn predict(&self, features: &MlVector) -> Result<f64, LinearRegressionError> {
        if features.size() != self.coefficients.len() {
            return Err(LinearRegressionError::PredictionDimensionMismatch {
                expected: self.coefficients.len(),
                actual: features.size(),
            });
        }
        for (index, value) in features.values_iter().enumerate() {
            if !value.is_finite() {
                return Err(LinearRegressionError::NonFiniteValue {
                    field: "feature",
                    row: 0,
                    index: Some(index),
                });
            }
        }
        let coefficients = MlVector::Dense(self.coefficients.clone());
        Ok(features.dot(&coefficients)? + self.intercept)
    }
}

/// Errors from the local linear-regression core.
#[derive(Clone, Debug, PartialEq)]
pub enum LinearRegressionError {
    EmptyInput,
    LengthMismatch {
        features: usize,
        labels: usize,
    },
    WeightLengthMismatch {
        rows: usize,
        weights: usize,
    },
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    PredictionDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    NonFiniteValue {
        field: &'static str,
        row: usize,
        index: Option<usize>,
    },
    InvalidWeight {
        row: usize,
        weight: f64,
    },
    InvalidRegParam(f64),
    TooManyFeatures {
        features: usize,
        max: usize,
    },
    ZeroTotalWeight,
    WeightSumOverflow,
    NumericalOverflow,
    SingularSystem {
        pivot: usize,
    },
    Vector(crate::VectorError),
    Persistence(String),
}

impl fmt::Display for LinearRegressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "linear regression requires at least one row"),
            Self::LengthMismatch { features, labels } => write!(
                f,
                "feature row count ({features}) differs from label count ({labels})"
            ),
            Self::WeightLengthMismatch { rows, weights } => write!(
                f,
                "row count ({rows}) differs from weight count ({weights})"
            ),
            Self::DimensionMismatch {
                row,
                expected,
                actual,
            } => write!(
                f,
                "feature vector at row {row} has dimension {actual}, expected {expected}"
            ),
            Self::PredictionDimensionMismatch { expected, actual } => write!(
                f,
                "prediction vector has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteValue { field, row, index } => match index {
                Some(index) => write!(f, "non-finite {field} at row {row}, index {index}"),
                None => write!(f, "non-finite {field} at row {row}"),
            },
            Self::InvalidWeight { row, weight } => write!(
                f,
                "invalid weight {weight} at row {row}; expected finite non-negative value"
            ),
            Self::InvalidRegParam(value) => {
                write!(f, "reg_param must be finite and non-negative, got {value}")
            }
            Self::TooManyFeatures { features, max } => write!(
                f,
                "feature dimension {features} exceeds local solver limit {max}"
            ),
            Self::ZeroTotalWeight => write!(f, "sum of weights must be positive"),
            Self::WeightSumOverflow => write!(f, "sum of weights overflowed f64"),
            Self::NumericalOverflow => {
                write!(
                    f,
                    "linear regression intermediate or solution overflowed f64"
                )
            }
            Self::SingularSystem { pivot } => {
                write!(
                    f,
                    "linear regression design is rank deficient at pivot {pivot}"
                )
            }
            Self::Vector(error) => write!(f, "{error}"),
            Self::Persistence(detail) => {
                write!(f, "linear regression persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for LinearRegressionError {}

impl From<crate::VectorError> for LinearRegressionError {
    fn from(error: crate::VectorError) -> Self {
        Self::Vector(error)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GivensQr {
    r: Vec<Vec<f64>>,
    qty: Vec<f64>,
}

impl GivensQr {
    pub(crate) fn new(dimension: usize) -> Self {
        Self {
            r: vec![vec![0.0; dimension]; dimension],
            qty: vec![0.0; dimension],
        }
    }

    pub(crate) fn push_row(&mut self, row: &mut [f64], mut target: f64) {
        for pivot in 0..self.r.len() {
            let diagonal = self.r[pivot][pivot];
            let value = row[pivot];
            let radius = diagonal.hypot(value);
            if radius == 0.0 {
                continue;
            }
            let cosine = diagonal / radius;
            let sine = value / radius;
            self.r[pivot][pivot] = radius;
            for column in (pivot + 1)..self.r.len() {
                let existing = self.r[pivot][column];
                let incoming = row[column];
                self.r[pivot][column] = cosine * existing + sine * incoming;
                row[column] = -sine * existing + cosine * incoming;
            }
            let existing_target = self.qty[pivot];
            self.qty[pivot] = cosine * existing_target + sine * target;
            target = -sine * existing_target + cosine * target;
            row[pivot] = 0.0;
        }
    }

    /// Merge another upper-triangular QR factor (Tall-Skinny QR reduction).
    pub(crate) fn merge(&mut self, other: &Self) {
        for row_idx in 0..other.r.len() {
            let mut row = other.r[row_idx].clone();
            self.push_row(&mut row, other.qty[row_idx]);
        }
    }

    pub(crate) fn solve(&self) -> Result<Vec<f64>, LinearRegressionError> {
        let dimension = self.r.len();
        let scale = (0..dimension)
            .map(|index| self.r[index][index].abs())
            .fold(0.0_f64, f64::max);
        let threshold = f64::EPSILON * scale * dimension as f64;
        let mut solution = vec![0.0; dimension];
        for row in (0..dimension).rev() {
            let diagonal = self.r[row][row];
            if !diagonal.is_finite() || diagonal.abs() <= threshold {
                return Err(LinearRegressionError::SingularSystem { pivot: row });
            }
            let known = ((row + 1)..dimension)
                .map(|column| self.r[row][column] * solution[column])
                .sum::<f64>();
            solution[row] = (self.qty[row] - known) / diagonal;
        }
        Ok(solution)
    }
}
