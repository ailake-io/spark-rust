use crate::MlVector;
use std::fmt;

pub const MAX_LOCAL_GMM_ROWS: usize = 50_000;
pub const MAX_LOCAL_GMM_DIMENSIONS: usize = 32;
pub const MAX_LOCAL_GMM_ITERATIONS: usize = 100;
pub const MAX_LOCAL_GMM_CELLS: usize = 5_000_000;
const COVARIANCE_FLOOR: f64 = 1e-9;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GaussianCovariance {
    Full,
    Diagonal,
}

#[derive(Clone, Debug)]
pub struct GaussianMixtureConfig {
    pub k: usize,
    pub max_iter: usize,
    pub tol: f64,
    pub seed: u64,
    pub covariance: GaussianCovariance,
}
impl Default for GaussianMixtureConfig {
    fn default() -> Self {
        Self {
            k: 2,
            max_iter: 100,
            tol: 0.01,
            seed: 0,
            covariance: GaussianCovariance::Full,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum GaussianMixtureError {
    InvalidK(usize),
    InvalidIterations(usize),
    InvalidTolerance,
    EmptyInput,
    TooManyRows(usize),
    TooManyDimensions(usize),
    TooManyCells(usize),
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        row: usize,
        feature: usize,
    },
    InvalidWeight {
        row: usize,
    },
    SingularCovariance,
    NonFiniteResult,
    Persistence(String),
}
impl fmt::Display for GaussianMixtureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for GaussianMixtureError {}

/// Local batch EM over Spark-compatible dense/sparse vectors. Optional row weights are
/// nonnegative frequencies; omitted weights are one.
pub struct GaussianMixture;
impl GaussianMixture {
    pub fn fit(
        vectors: &[MlVector],
        config: GaussianMixtureConfig,
    ) -> Result<GaussianMixtureModel, GaussianMixtureError> {
        Self::fit_weighted(vectors, None, config)
    }
    pub fn fit_weighted(
        vectors: &[MlVector],
        row_weights: Option<&[f64]>,
        config: GaussianMixtureConfig,
    ) -> Result<GaussianMixtureModel, GaussianMixtureError> {
        let n = vectors.len();
        if config.k < 2 {
            return Err(GaussianMixtureError::InvalidK(config.k));
        }
        if config.max_iter == 0 || config.max_iter > MAX_LOCAL_GMM_ITERATIONS {
            return Err(GaussianMixtureError::InvalidIterations(config.max_iter));
        }
        if !config.tol.is_finite() || config.tol < 0.0 {
            return Err(GaussianMixtureError::InvalidTolerance);
        }
        if n == 0 {
            return Err(GaussianMixtureError::EmptyInput);
        }
        if n > MAX_LOCAL_GMM_ROWS {
            return Err(GaussianMixtureError::TooManyRows(n));
        }
        if let Some(w) = row_weights {
            if w.len() != n {
                return Err(GaussianMixtureError::InvalidWeight { row: w.len() });
            }
        }
        let d = vectors[0].size();
        if d == 0 || d > MAX_LOCAL_GMM_DIMENSIONS {
            return Err(GaussianMixtureError::TooManyDimensions(d));
        }
        let cells = n
            .checked_mul(d)
            .and_then(|x| x.checked_mul(config.k))
            .unwrap_or(usize::MAX);
        if cells > MAX_LOCAL_GMM_CELLS {
            return Err(GaussianMixtureError::TooManyCells(cells));
        }
        let mut x = Vec::with_capacity(n);
        let mut weights = Vec::with_capacity(n);
        for (i, v) in vectors.iter().enumerate() {
            if v.size() != d {
                return Err(GaussianMixtureError::DimensionMismatch {
                    row: i,
                    expected: d,
                    actual: v.size(),
                });
            }
            let row = v.to_dense();
            if let Some(j) = row.iter().position(|z| !z.is_finite()) {
                return Err(GaussianMixtureError::InvalidValue { row: i, feature: j });
            }
            let w = row_weights.map_or(1.0, |ws| ws[i]);
            if !w.is_finite() || w < 0.0 {
                return Err(GaussianMixtureError::InvalidWeight { row: i });
            }
            x.push(row);
            weights.push(w);
        }
        let total: f64 = weights.iter().sum();
        if total <= 0.0 {
            return Err(GaussianMixtureError::InvalidWeight { row: 0 });
        }
        let mut rng = config.seed ^ 0x9e3779b97f4a7c15;
        let mut means = Vec::with_capacity(config.k);
        for _ in 0..config.k {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            means.push(x[(rng as usize) % n].clone());
        }
        let mut global = vec![0.0; d];
        for (row, &w) in x.iter().zip(&weights) {
            for j in 0..d {
                global[j] += w * row[j] / total;
            }
        }
        let mut variance = vec![COVARIANCE_FLOOR; d];
        for (row, &w) in x.iter().zip(&weights) {
            for j in 0..d {
                let z = row[j] - global[j];
                variance[j] += w * z * z / total;
            }
        }
        let mut covs = vec![initial_cov(&variance, d, config.covariance); config.k];
        let mut mix = vec![1.0 / config.k as f64; config.k];
        let mut last_ll = f64::NEG_INFINITY;
        let mut iterations = 0;
        for iter in 0..config.max_iter {
            let mut resp = vec![vec![0.0; config.k]; n];
            let mut ll = 0.0;
            for i in 0..n {
                let logs: Vec<f64> = (0..config.k)
                    .map(|c| {
                        Ok(mix[c].max(COVARIANCE_FLOOR).ln()
                            + log_pdf(&x[i], &means[c], &covs[c], d)?)
                    })
                    .collect::<Result<_, GaussianMixtureError>>()?;
                let max = logs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                let sum: f64 = logs.iter().map(|v| (v - max).exp()).sum();
                if !sum.is_finite() || sum <= 0.0 {
                    return Err(GaussianMixtureError::NonFiniteResult);
                }
                ll += weights[i] * (max + sum.ln());
                for c in 0..config.k {
                    resp[i][c] = (logs[c] - max).exp() / sum;
                }
            }
            let mut nk = vec![0.0; config.k];
            let mut newmeans = vec![vec![0.0; d]; config.k];
            for i in 0..n {
                for c in 0..config.k {
                    let r = weights[i] * resp[i][c];
                    nk[c] += r;
                    for j in 0..d {
                        newmeans[c][j] += r * x[i][j];
                    }
                }
            }
            for c in 0..config.k {
                if nk[c] <= COVARIANCE_FLOOR {
                    return Err(GaussianMixtureError::SingularCovariance);
                }
                for j in 0..d {
                    newmeans[c][j] /= nk[c];
                }
            }
            let mut newcovs = vec![vec![0.0; d * d]; config.k];
            for i in 0..n {
                for c in 0..config.k {
                    let r = weights[i] * resp[i][c] / nk[c];
                    for a in 0..d {
                        let da = x[i][a] - newmeans[c][a];
                        let upto = if config.covariance == GaussianCovariance::Diagonal {
                            a + 1
                        } else {
                            d
                        };
                        for b in 0..upto {
                            newcovs[c][a * d + b] += r * da * (x[i][b] - newmeans[c][b]);
                        }
                    }
                }
            }
            for c in 0..config.k {
                if config.covariance == GaussianCovariance::Diagonal {
                    for a in 0..d {
                        for b in 0..d {
                            if a != b {
                                newcovs[c][a * d + b] = 0.0;
                            }
                        }
                    }
                } else {
                    for a in 0..d {
                        for b in 0..a {
                            newcovs[c][b * d + a] = newcovs[c][a * d + b];
                        }
                    }
                }
                for a in 0..d {
                    newcovs[c][a * d + a] =
                        (newcovs[c][a * d + a] + COVARIANCE_FLOOR).max(COVARIANCE_FLOOR);
                }
            }
            mix = nk.iter().map(|v| v / total).collect();
            means = newmeans;
            covs = newcovs;
            iterations = iter + 1;
            if last_ll.is_finite() && (ll - last_ll).abs() <= config.tol {
                break;
            }
            last_ll = ll;
        }
        Ok(GaussianMixtureModel {
            uid: crate::string_indexer::generate_ml_uid("GaussianMixture"),
            features_col: "features".to_string(),
            prediction_col: "prediction".to_string(),
            seed: config.seed,
            weights: mix,
            means,
            covariances: covs,
            covariance: config.covariance,
            log_likelihood: last_ll,
            iterations,
        })
    }
}

#[derive(Clone, Debug)]
pub struct GaussianMixtureModel {
    uid: String,
    features_col: String,
    prediction_col: String,
    seed: u64,
    weights: Vec<f64>,
    means: Vec<Vec<f64>>,
    covariances: Vec<Vec<f64>>,
    covariance: GaussianCovariance,
    log_likelihood: f64,
    iterations: usize,
}
impl GaussianMixtureModel {
    pub fn covariance_type(&self) -> GaussianCovariance {
        self.covariance
    }

    pub fn weights(&self) -> &[f64] {
        &self.weights
    }
    pub fn means(&self) -> &[Vec<f64>] {
        &self.means
    }
    /// Covariances in row-major `dimension × dimension` matrices.
    pub fn covariances(&self) -> &[Vec<f64>] {
        &self.covariances
    }
    pub fn log_likelihood(&self) -> f64 {
        self.log_likelihood
    }
    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn features_col(&self) -> &str {
        &self.features_col
    }

    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }

    pub fn with_columns(
        mut self,
        features_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        self.features_col = features_col.into();
        self.prediction_col = prediction_col.into();
        self
    }

    /// Write in Spark 4.3.0's `GaussianMixtureModel` layout: `weights`
    /// array<double>, `mus` array<VectorUDT> and `sigmas`
    /// array<MatrixUDT> (full covariances, column-major values) columns.
    /// Spark 4.3 supports full covariance only; diagonal models are
    /// written as equivalent full matrices.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), GaussianMixtureError> {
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
        let k = self.weights.len();
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert("k".to_string(), serde_json::json!(k as i64));
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        param_map.insert("seed".to_string(), serde_json::json!(self.seed as i64));
        let mut default_map = serde_json::Map::new();
        default_map.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("k".to_string(), serde_json::json!(2_i64));
        default_map.insert("maxIter".to_string(), serde_json::json!(100_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert(
            "probabilityCol".to_string(),
            serde_json::Value::String("probability".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(self.seed as i64));
        default_map.insert("tol".to_string(), serde_json::json!(0.01_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.clustering.GaussianMixtureModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(GaussianMixtureError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| GaussianMixtureError::Persistence(format!("create data dir: {e}")))?;

        let dimension = self.means.first().map(|mean| mean.len()).unwrap_or(0);
        let list_offsets = |count: usize| {
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, count as i32].into(), 0, 2))
        };
        let multi_f64_list = |rows: &[Vec<f64>]| {
            let mut flat: Vec<f64> = Vec::new();
            let mut offsets: Vec<i32> = vec![0];
            for row in rows {
                flat.extend_from_slice(row);
                offsets.push(flat.len() as i32);
            }
            ListArray::new(
                Arc::new(Field::new("element", DataType::Float64, false)),
                OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, rows.len() + 1)),
                Arc::new(Float64Array::from(flat)) as ArrayRef,
                None,
            )
        };
        let null_i32_lists = |rows: usize| {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, false)),
                OffsetBuffer::new(ScalarBuffer::new(vec![0_i32; rows + 1].into(), 0, rows + 1)),
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Some(NullBuffer::new(BooleanBuffer::from(vec![false; rows]))),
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
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "weights", "type": {"type": "array", "elementType": "double", "containsNull": false}, "nullable": true, "metadata": {}},
                {
                    "name": "mus",
                    "type": {"type": "array", "elementType": {"type": "udt", "class": "org.apache.spark.mllib.linalg.VectorUDT", "pyClass": "pyspark.mllib.linalg.VectorUDT", "sqlType": vector_sql}, "containsNull": true},
                    "nullable": true,
                    "metadata": {}
                },
                {
                    "name": "sigmas",
                    "type": {"type": "array", "elementType": {"type": "udt", "class": "org.apache.spark.mllib.linalg.MatrixUDT", "pyClass": "pyspark.mllib.linalg.MatrixUDT", "sqlType": matrix_sql}, "containsNull": true},
                    "nullable": true,
                    "metadata": {}
                }
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let fields = vec![
            Field::new(
                "weights",
                DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
                true,
            ),
            Field::new(
                "mus",
                DataType::List(Arc::new(Field::new(
                    "element",
                    DataType::Struct(vector_fields.clone().into()),
                    true,
                ))),
                true,
            ),
            Field::new(
                "sigmas",
                DataType::List(Arc::new(Field::new(
                    "element",
                    DataType::Struct(matrix_fields.clone().into()),
                    true,
                ))),
                true,
            ),
        ];
        let schema = Schema::new_with_metadata(fields, schema_metadata);

        let weights = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            list_offsets(k),
            Arc::new(Float64Array::from(self.weights.clone())) as ArrayRef,
            None,
        );
        let mus_struct = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8; k])) as ArrayRef,
                Arc::new(Int32Array::new_null(k)) as ArrayRef,
                Arc::new(null_i32_lists(k)) as ArrayRef,
                Arc::new(multi_f64_list(&self.means)) as ArrayRef,
            ],
            None,
        );
        let mus = ListArray::new(
            Arc::new(Field::new(
                "element",
                DataType::Struct(vector_fields.clone().into()),
                true,
            )),
            list_offsets(k),
            Arc::new(mus_struct) as ArrayRef,
            None,
        );
        // Covariances are stored row-major; Spark writes column-major values.
        let sigma_rows: Vec<Vec<f64>> = self
            .covariances
            .iter()
            .map(|cov| {
                let mut values = vec![0.0_f64; dimension * dimension];
                for row in 0..dimension {
                    for col in 0..dimension {
                        values[col * dimension + row] = cov[row * dimension + col];
                    }
                }
                values
            })
            .collect();
        let sigmas_struct = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8; k])) as ArrayRef,
                Arc::new(Int32Array::from(vec![dimension as i32; k])) as ArrayRef,
                Arc::new(Int32Array::from(vec![dimension as i32; k])) as ArrayRef,
                Arc::new(null_i32_lists(k)) as ArrayRef,
                Arc::new(null_i32_lists(k)) as ArrayRef,
                Arc::new(multi_f64_list(&sigma_rows)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false; k])) as ArrayRef,
            ],
            None,
        );
        let sigmas = ListArray::new(
            Arc::new(Field::new(
                "element",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            )),
            list_offsets(k),
            Arc::new(sigmas_struct) as ArrayRef,
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(weights) as ArrayRef,
                Arc::new(mus) as ArrayRef,
                Arc::new(sigmas) as ArrayRef,
            ],
        )
        .map_err(|e| GaussianMixtureError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| GaussianMixtureError::Persistence(format!("create data file: {e}")))?;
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
                GaussianMixtureError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| GaussianMixtureError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| GaussianMixtureError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| GaussianMixtureError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Spark 4.3
    /// models are full-covariance; log-likelihood/iterations are not
    /// persisted and load as zero.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, GaussianMixtureError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.clustering.GaussianMixtureModel",
        )
        .map_err(GaussianMixtureError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| GaussianMixtureError::Persistence(format!("read data dir: {e}")))?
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
            GaussianMixtureError::Persistence("no data part file found".to_string())
        })?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| GaussianMixtureError::Persistence(format!("open data file: {e}")))?;
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| GaussianMixtureError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| GaussianMixtureError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| GaussianMixtureError::Persistence("no data rows".to_string()))?
            .map_err(|e| GaussianMixtureError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(GaussianMixtureError::Persistence(
                "no data rows".to_string(),
            ));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, GaussianMixtureError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| GaussianMixtureError::Persistence(format!("missing {name}: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let weights_array = column("weights")?;
        let weights_list = weights_array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("weights is not a list".to_string())
            })?;
        let weights_values = weights_list.value(0);
        let weights = weights_values
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("weights entries are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let k = weights.len();

        let mus_array = column("mus")?;
        let mus_list = mus_array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| GaussianMixtureError::Persistence("mus is not a list".to_string()))?;
        let mus_struct = mus_list
            .value(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("mus entries are not structs".to_string())
            })?
            .clone();
        let mus_kinds = mus_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| GaussianMixtureError::Persistence("mu type is not Int8".to_string()))?;
        let mus_values_list = mus_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("mu values is not a list".to_string())
            })?;
        let mut means: Vec<Vec<f64>> = Vec::with_capacity(k);
        for component in 0..k {
            let values_array = mus_values_list.value(component);
            let values = values_array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    GaussianMixtureError::Persistence("mu values are not Float64".to_string())
                })?
                .values()
                .to_vec();
            if mus_kinds.value(component) == 1 {
                means.push(values);
            } else {
                let size = mus_struct
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("mu size is not Int32".to_string())
                    })?
                    .value(component) as usize;
                let indices_list = mus_struct
                    .column(2)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("mu indices is not a list".to_string())
                    })?;
                let indices_array = indices_list.value(component);
                let indices = indices_array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("mu indices are not Int32".to_string())
                    })?;
                let mut dense = vec![0.0_f64; size];
                for (position, &value) in values.iter().enumerate() {
                    dense[indices.value(position) as usize] = value;
                }
                means.push(dense);
            }
        }
        let dimension = means.first().map(|mean| mean.len()).unwrap_or(0);

        let sigmas_array = column("sigmas")?;
        let sigmas_list = sigmas_array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| GaussianMixtureError::Persistence("sigmas is not a list".to_string()))?;
        let sigmas_struct = sigmas_list
            .value(0)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("sigmas entries are not structs".to_string())
            })?
            .clone();
        let sigma_types = sigmas_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("sigma type is not Int8".to_string())
            })?;
        let sigma_values_list = sigmas_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                GaussianMixtureError::Persistence("sigma values is not a list".to_string())
            })?;
        let mut covariances: Vec<Vec<f64>> = Vec::with_capacity(k);
        for component in 0..k {
            let values_array = sigma_values_list.value(component);
            let values = values_array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    GaussianMixtureError::Persistence("sigma values are not Float64".to_string())
                })?
                .values()
                .to_vec();
            if sigma_types.value(component) == 1 {
                // Column-major dense values -> row-major covariance.
                let mut row_major = vec![0.0_f64; dimension * dimension];
                for row in 0..dimension {
                    for col in 0..dimension {
                        row_major[row * dimension + col] = values[col * dimension + row];
                    }
                }
                covariances.push(row_major);
            } else {
                let num_rows = sigmas_struct
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("sigma numRows is not Int32".to_string())
                    })?
                    .value(component) as usize;
                let num_cols = sigmas_struct
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("sigma numCols is not Int32".to_string())
                    })?
                    .value(component) as usize;
                let col_ptrs_list = sigmas_struct
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("sigma colPtrs is not a list".to_string())
                    })?;
                let row_indices_list = sigmas_struct
                    .column(4)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence(
                            "sigma rowIndices is not a list".to_string(),
                        )
                    })?;
                let col_ptrs_array = col_ptrs_list.value(component);
                let col_ptrs = col_ptrs_array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence("sigma colPtrs are not Int32".to_string())
                    })?
                    .values()
                    .to_vec();
                let row_indices_array = row_indices_list.value(component);
                let row_indices = row_indices_array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        GaussianMixtureError::Persistence(
                            "sigma rowIndices are not Int32".to_string(),
                        )
                    })?
                    .values()
                    .to_vec();
                let mut row_major = vec![0.0_f64; num_rows * num_cols];
                for col in 0..num_cols {
                    let start = col_ptrs[col] as usize;
                    let end = col_ptrs[col + 1] as usize;
                    for position in start..end {
                        row_major[row_indices[position] as usize * num_cols + col] =
                            values[position];
                    }
                }
                covariances.push(row_major);
            }
        }
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("GaussianMixture")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            seed: params.get("seed").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
            weights,
            means,
            covariances,
            covariance: GaussianCovariance::Full,
            log_likelihood: 0.0,
            iterations: 0,
        })
    }
    pub fn predict_probability(&self, vector: &MlVector) -> Result<Vec<f64>, GaussianMixtureError> {
        let x = vector.to_dense();
        let d = self.means[0].len();
        if x.len() != d {
            return Err(GaussianMixtureError::DimensionMismatch {
                row: 0,
                expected: d,
                actual: x.len(),
            });
        }
        if let Some(j) = x.iter().position(|z| !z.is_finite()) {
            return Err(GaussianMixtureError::InvalidValue { row: 0, feature: j });
        }
        let logs: Vec<f64> = (0..self.weights.len())
            .map(|c| {
                Ok(self.weights[c].max(COVARIANCE_FLOOR).ln()
                    + log_pdf(&x, &self.means[c], &self.covariances[c], d)?)
            })
            .collect::<Result<_, GaussianMixtureError>>()?;
        let max = logs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let mut p: Vec<f64> = logs.iter().map(|v| (v - max).exp()).collect();
        let sum: f64 = p.iter().sum();
        for z in &mut p {
            *z /= sum;
        }
        Ok(p)
    }
    pub fn predict(&self, vector: &MlVector) -> Result<usize, GaussianMixtureError> {
        Ok(self
            .predict_probability(vector)?
            .iter()
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(b.1))
            .map_or(0, |(i, _)| i))
    }
}
fn initial_cov(v: &[f64], d: usize, kind: GaussianCovariance) -> Vec<f64> {
    let mut c = vec![0.0; d * d];
    for i in 0..d {
        c[i * d + i] = v[i].max(COVARIANCE_FLOOR);
    }
    if kind == GaussianCovariance::Full {
        c
    } else {
        c
    }
}
fn log_pdf(x: &[f64], mu: &[f64], cov: &[f64], d: usize) -> Result<f64, GaussianMixtureError> {
    let mut l = vec![0.0; d * d];
    let mut logdet = 0.0;
    for i in 0..d {
        for j in 0..=i {
            let mut s = cov[i * d + j];
            for k in 0..j {
                s -= l[i * d + k] * l[j * d + k];
            }
            if i == j {
                if !s.is_finite() || s <= 0.0 {
                    return Err(GaussianMixtureError::SingularCovariance);
                }
                l[i * d + j] = s.sqrt();
                logdet += 2.0 * l[i * d + j].ln();
            } else {
                l[i * d + j] = s / l[j * d + j];
            }
        }
    }
    let mut y = vec![0.0; d];
    for i in 0..d {
        let mut s = x[i] - mu[i];
        for j in 0..i {
            s -= l[i * d + j] * y[j];
        }
        y[i] = s / l[i * d + i];
    }
    let q: f64 = y.iter().map(|v| v * v).sum();
    Ok(-0.5 * (d as f64 * (2.0 * std::f64::consts::PI).ln() + logdet + q))
}
