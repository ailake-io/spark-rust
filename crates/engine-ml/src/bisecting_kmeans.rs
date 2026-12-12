use crate::MlVector;
use std::fmt;

pub const MAX_LOCAL_BKM_ROWS: usize = 50_000;
pub const MAX_LOCAL_BKM_DIMENSIONS: usize = 256;
pub const MAX_LOCAL_BKM_ITERATIONS: usize = 100;
pub const MAX_LOCAL_BKM_CLUSTERS: usize = 512;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BisectingDistanceMeasure {
    Euclidean,
    Cosine,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BisectingKMeansConfig {
    pub k: usize,
    pub max_iter: usize,
    pub min_divisible_cluster_size: f64,
    pub seed: u64,
    pub distance_measure: BisectingDistanceMeasure,
}

impl Default for BisectingKMeansConfig {
    fn default() -> Self {
        Self {
            k: 4,
            max_iter: 20,
            min_divisible_cluster_size: 1.0,
            seed: 0,
            distance_measure: BisectingDistanceMeasure::Euclidean,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum BisectingKMeansError {
    EmptyInput,
    InvalidK(usize),
    InvalidIterations(usize),
    InvalidMinimumClusterSize,
    TooManyRows(usize),
    TooManyDimensions(usize),
    TooManyClusters(usize),
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        row: usize,
        feature: usize,
    },
    NonFiniteResult,
    Persistence(String),
}
impl fmt::Display for BisectingKMeansError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for BisectingKMeansError {}

#[derive(Clone, Debug)]
struct Leaf {
    rows: Vec<usize>,
    center: Vec<f64>,
    cost: f64,
    depth: usize,
}

/// Bounded, single-process bisecting k-means over native dense or sparse vectors.
pub struct BisectingKMeans;
impl BisectingKMeans {
    pub fn fit(
        points: &[MlVector],
        config: BisectingKMeansConfig,
    ) -> Result<BisectingKMeansModel, BisectingKMeansError> {
        let n = points.len();
        if n == 0 {
            return Err(BisectingKMeansError::EmptyInput);
        }
        if config.k < 2 {
            return Err(BisectingKMeansError::InvalidK(config.k));
        }
        if config.k > MAX_LOCAL_BKM_CLUSTERS {
            return Err(BisectingKMeansError::TooManyClusters(config.k));
        }
        if config.max_iter == 0 || config.max_iter > MAX_LOCAL_BKM_ITERATIONS {
            return Err(BisectingKMeansError::InvalidIterations(config.max_iter));
        }
        if !config.min_divisible_cluster_size.is_finite()
            || config.min_divisible_cluster_size <= 0.0
        {
            return Err(BisectingKMeansError::InvalidMinimumClusterSize);
        }
        if n > MAX_LOCAL_BKM_ROWS {
            return Err(BisectingKMeansError::TooManyRows(n));
        }
        let d = points[0].size();
        if d == 0 || d > MAX_LOCAL_BKM_DIMENSIONS {
            return Err(BisectingKMeansError::TooManyDimensions(d));
        }
        let mut data = Vec::with_capacity(n);
        for (row, point) in points.iter().enumerate() {
            if point.size() != d {
                return Err(BisectingKMeansError::DimensionMismatch {
                    row,
                    expected: d,
                    actual: point.size(),
                });
            }
            let values = point.to_dense();
            if let Some(feature) = values.iter().position(|x| !x.is_finite()) {
                return Err(BisectingKMeansError::InvalidValue { row, feature });
            }
            data.push(values);
        }
        let threshold = if config.min_divisible_cluster_size < 1.0 {
            (config.min_divisible_cluster_size * n as f64)
                .ceil()
                .max(1.0) as usize
        } else {
            config.min_divisible_cluster_size.ceil() as usize
        };
        let mut leaves = vec![leaf_for((0..n).collect(), &data, config.distance_measure)];
        let mut rng = config.seed ^ 0x9e3779b97f4a7c15;
        let mut iterations = 0;
        while leaves.len() < config.k {
            // Spark prioritizes divisible clusters at the bottom level and then larger clusters.
            let candidate = leaves
                .iter()
                .enumerate()
                .filter(|(_, leaf)| leaf.rows.len() >= threshold.max(2))
                .max_by(|(_, a), (_, b)| {
                    a.depth.cmp(&b.depth).then(a.rows.len().cmp(&b.rows.len()))
                })
                .map(|(i, _)| i);
            let Some(index) = candidate else { break };
            let old = leaves.remove(index);
            let (left, right, used) = split(
                &old.rows,
                &data,
                config.max_iter,
                &mut rng,
                config.distance_measure,
            );
            iterations += used;
            if left.is_empty() || right.is_empty() {
                leaves.insert(index, old);
                break;
            }
            leaves.push(leaf_for(left, &data, config.distance_measure).with_depth(old.depth + 1));
            leaves.push(leaf_for(right, &data, config.distance_measure).with_depth(old.depth + 1));
        }
        leaves.sort_by_key(|leaf| leaf.rows.iter().copied().min().unwrap_or(usize::MAX));
        let mut assignments = vec![0; n];
        for (cluster, leaf) in leaves.iter().enumerate() {
            for &row in &leaf.rows {
                assignments[row] = cluster;
            }
        }
        let centers: Vec<MlVector> = leaves
            .iter()
            .map(|l| MlVector::Dense(l.center.clone()))
            .collect();
        let training_cost = leaves.iter().map(|l| l.cost).sum::<f64>();
        if !training_cost.is_finite() {
            return Err(BisectingKMeansError::NonFiniteResult);
        }
        Ok(BisectingKMeansModel {
            uid: crate::string_indexer::generate_ml_uid("BisectingKMeans"),
            features_col: "features".to_string(),
            prediction_col: "prediction".to_string(),
            seed: config.seed,
            centers,
            assignments,
            training_cost,
            iterations,
            distance_measure: config.distance_measure,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BisectingKMeansModel {
    uid: String,
    features_col: String,
    prediction_col: String,
    seed: u64,
    centers: Vec<MlVector>,
    assignments: Vec<usize>,
    training_cost: f64,
    iterations: usize,
    distance_measure: BisectingDistanceMeasure,
}
impl BisectingKMeansModel {
    pub fn cluster_centers(&self) -> &[MlVector] {
        &self.centers
    }
    pub fn assignments(&self) -> &[usize] {
        &self.assignments
    }
    pub fn training_cost(&self) -> f64 {
        self.training_cost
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

    fn distance_measure_name(&self) -> &'static str {
        match self.distance_measure {
            BisectingDistanceMeasure::Euclidean => "euclidean",
            BisectingDistanceMeasure::Cosine => "cosine",
        }
    }

    /// Write in Spark 4.3.0's `BisectingKMeansModel` layout: ML metadata
    /// at the root and a nested mllib model under `data/` (metadata JSON
    /// plus a node-tree parquet). This local model retains only flat
    /// centers, so the tree is synthesized as root + leaf centers.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), BisectingKMeansError> {
        use arrow::array::{
            ArrayRef, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StructArray,
        };
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let k = self.centers.len();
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
        default_map.insert(
            "distanceMeasure".to_string(),
            serde_json::Value::String(self.distance_measure_name().to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("k".to_string(), serde_json::json!(4_i64));
        default_map.insert("maxIter".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "minDivisibleClusterSize".to_string(),
            serde_json::json!(1.0_f64),
        );
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(self.seed as i64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.clustering.BisectingKMeansModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(BisectingKMeansError::Persistence)?;

        // Nested mllib model under data/.
        let nested_root = root.join("data");
        let nested_meta_dir = nested_root.join("metadata");
        std::fs::create_dir_all(&nested_meta_dir).map_err(|e| {
            BisectingKMeansError::Persistence(format!("create nested metadata dir: {e}"))
        })?;
        let nested_metadata = serde_json::json!({
            "class": "org.apache.spark.mllib.clustering.BisectingKMeansModel",
            "version": "3.0",
            "rootId": -1,
            "distanceMeasure": self.distance_measure_name(),
            "trainingCost": self.training_cost,
        });
        std::fs::write(
            nested_meta_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.txt"),
            format!("{}\n", nested_metadata.to_string()),
        )
        .map_err(|e| BisectingKMeansError::Persistence(format!("write nested metadata: {e}")))?;
        std::fs::write(nested_meta_dir.join("_SUCCESS"), [])
            .map_err(|e| BisectingKMeansError::Persistence(format!("write _SUCCESS: {e}")))?;
        let nested_data_dir = nested_root.join("data");
        std::fs::create_dir_all(&nested_data_dir).map_err(|e| {
            BisectingKMeansError::Persistence(format!("create nested data dir: {e}"))
        })?;

        // Leaf sizes from assignments when available.
        let mut sizes = vec![0_i64; k];
        if self.assignments.is_empty() {
            sizes.iter_mut().for_each(|size| *size = 1);
        } else {
            for &assignment in &self.assignments {
                if assignment < k {
                    sizes[assignment] += 1;
                }
            }
        }
        let dimension = self.centers.first().map(|c| c.size()).unwrap_or(0);
        let dense_centers: Vec<Vec<f64>> = self.centers.iter().map(|c| c.to_dense()).collect();
        // Weighted root center.
        let total_size: i64 = sizes.iter().sum();
        let mut root_center = vec![0.0_f64; dimension];
        if total_size > 0 {
            for (index, center) in dense_centers.iter().enumerate() {
                for (component, value) in center.iter().enumerate() {
                    root_center[component] += value * sizes[index] as f64;
                }
            }
            for value in &mut root_center {
                *value /= total_size as f64;
            }
        }
        let norm_of = |values: &[f64]| values.iter().map(|v| v * v).sum::<f64>().sqrt();
        let root_height = dense_centers
            .iter()
            .map(|center| {
                center
                    .iter()
                    .zip(&root_center)
                    .map(|(a, b)| (a - b) * (a - b))
                    .sum::<f64>()
                    .sqrt()
            })
            .fold(0.0_f64, f64::max);

        // Node rows: leaves first, then the root (Spark writes any order).
        let node_count = k + 1;
        let mut indices: Vec<i32> = (0..k as i32).collect();
        indices.push(-1);
        let mut node_sizes: Vec<i64> = sizes.clone();
        node_sizes.push(total_size);
        let mut all_centers: Vec<Vec<f64>> = dense_centers.clone();
        all_centers.push(root_center.clone());
        let norms: Vec<f64> = all_centers.iter().map(|c| norm_of(c)).collect();
        let mut costs: Vec<f64> = vec![0.0; k];
        costs.push(self.training_cost);
        let mut heights: Vec<f64> = vec![0.0; k];
        heights.push(root_height);
        // children lists
        let mut children_offsets: Vec<i32> = Vec::with_capacity(node_count + 1);
        let mut children_flat: Vec<i32> = Vec::new();
        for index in 0..k {
            let _ = index;
            children_offsets.push(children_flat.len() as i32);
        }
        children_offsets.push(children_flat.len() as i32);
        for index in 0..k as i32 {
            children_flat.push(index);
        }
        children_offsets.push(children_flat.len() as i32);

        let multi_f64_list = {
            let mut flat: Vec<f64> = Vec::new();
            let mut offsets: Vec<i32> = vec![0];
            for row in &all_centers {
                flat.extend_from_slice(row);
                offsets.push(flat.len() as i32);
            }
            ListArray::new(
                Arc::new(Field::new("element", DataType::Float64, false)),
                OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, node_count + 1)),
                Arc::new(Float64Array::from(flat)) as ArrayRef,
                None,
            )
        };
        let null_i32_lists = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32; node_count + 1].into(),
                0,
                node_count + 1,
            )),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![
                false;
                node_count
            ]))),
        );
        let children_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                children_offsets.into(),
                0,
                node_count + 1,
            )),
            Arc::new(Int32Array::from(children_flat)) as ArrayRef,
            None,
        );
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
            Field::new("index", DataType::Int32, false),
            Field::new("size", DataType::Int64, false),
            Field::new(
                "center",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
            Field::new("norm", DataType::Float64, false),
            Field::new("cost", DataType::Float64, false),
            Field::new("height", DataType::Float64, false),
            Field::new(
                "children",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
                true,
            ),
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
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "index", "type": "integer", "nullable": false, "metadata": {}},
                {"name": "size", "type": "long", "nullable": false, "metadata": {}},
                {
                    "name": "center",
                    "type": {"type": "udt", "class": "org.apache.spark.mllib.linalg.VectorUDT", "pyClass": "pyspark.mllib.linalg.VectorUDT", "sqlType": vector_sql},
                    "nullable": true,
                    "metadata": {}
                },
                {"name": "norm", "type": "double", "nullable": false, "metadata": {}},
                {"name": "cost", "type": "double", "nullable": false, "metadata": {}},
                {"name": "height", "type": "double", "nullable": false, "metadata": {}},
                {"name": "children", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}}
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let center_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8; node_count])) as ArrayRef,
                Arc::new(Int32Array::new_null(node_count)) as ArrayRef,
                Arc::new(null_i32_lists) as ArrayRef,
                Arc::new(multi_f64_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(indices)) as ArrayRef,
                Arc::new(Int64Array::from(node_sizes)) as ArrayRef,
                Arc::new(center_array) as ArrayRef,
                Arc::new(Float64Array::from(norms)) as ArrayRef,
                Arc::new(Float64Array::from(costs)) as ArrayRef,
                Arc::new(Float64Array::from(heights)) as ArrayRef,
                Arc::new(children_list) as ArrayRef,
            ],
        )
        .map_err(|e| BisectingKMeansError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            nested_data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| BisectingKMeansError::Persistence(format!("create data file: {e}")))?;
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
                BisectingKMeansError::Persistence(format!("create parquet writer: {e}"))
            })?;
        writer
            .write(&batch)
            .map_err(|e| BisectingKMeansError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| BisectingKMeansError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(nested_data_dir.join("_SUCCESS"), [])
            .map_err(|e| BisectingKMeansError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Only the
    /// leaf centers are retained; assignments are not persisted by Spark.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, BisectingKMeansError> {
        use arrow::array::{
            Array, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StructArray,
        };

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.clustering.BisectingKMeansModel",
        )
        .map_err(BisectingKMeansError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);

        // Nested mllib metadata: trainingCost + distanceMeasure.
        let nested_meta_dir = root.join("data").join("metadata");
        let mut meta_files: Vec<_> = std::fs::read_dir(&nested_meta_dir)
            .map_err(|e| {
                BisectingKMeansError::Persistence(format!("read nested metadata dir: {e}"))
            })?
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension().is_some_and(|ext| ext == "txt")
                    && path
                        .file_name()
                        .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
            })
            .collect();
        meta_files.sort();
        let meta_path = meta_files.first().ok_or_else(|| {
            BisectingKMeansError::Persistence("no nested metadata part file found".to_string())
        })?;
        let meta_text = std::fs::read_to_string(meta_path)
            .map_err(|e| BisectingKMeansError::Persistence(format!("read nested metadata: {e}")))?;
        let nested: serde_json::Value = serde_json::from_str(meta_text.trim()).map_err(|e| {
            BisectingKMeansError::Persistence(format!("parse nested metadata: {e}"))
        })?;
        let training_cost = nested
            .get("trainingCost")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let distance_measure =
            if nested.get("distanceMeasure").and_then(|v| v.as_str()) == Some("cosine") {
                BisectingDistanceMeasure::Cosine
            } else {
                BisectingDistanceMeasure::Euclidean
            };

        // Nested node-tree parquet under data/data/.
        let nested_data_dir = root.join("data").join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&nested_data_dir)
            .map_err(|e| BisectingKMeansError::Persistence(format!("read nested data dir: {e}")))?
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
        if data_files.is_empty() {
            return Err(BisectingKMeansError::Persistence(
                "no nested data part file found".to_string(),
            ));
        }
        let mut nodes: Vec<(i32, Vec<f64>, Vec<i32>)> = Vec::new();
        for data_path in &data_files {
            let file = std::fs::File::open(data_path)
                .map_err(|e| BisectingKMeansError::Persistence(format!("open data file: {e}")))?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| BisectingKMeansError::Persistence(format!("open parquet: {e}")))?;
            for batch in reader.build().map_err(|e| {
                BisectingKMeansError::Persistence(format!("build parquet reader: {e}"))
            })? {
                let batch = batch
                    .map_err(|e| BisectingKMeansError::Persistence(format!("read parquet: {e}")))?;
                let column = |name: &str| -> Result<arrow::array::ArrayRef, BisectingKMeansError> {
                    let index = batch.schema().index_of(name).map_err(|e| {
                        BisectingKMeansError::Persistence(format!("missing {name}: {e}"))
                    })?;
                    Ok(batch.column(index).clone())
                };
                let indices = column("index")?;
                let indices = indices
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        BisectingKMeansError::Persistence("index is not Int32".to_string())
                    })?;
                let center_array = column("center")?;
                let center_struct = center_array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        BisectingKMeansError::Persistence(
                            "center is not a VectorUDT struct".to_string(),
                        )
                    })?;
                let children_array = column("children")?;
                let children_list = children_array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        BisectingKMeansError::Persistence("children is not a list".to_string())
                    })?;
                let kinds = center_struct
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| {
                        BisectingKMeansError::Persistence("center type is not Int8".to_string())
                    })?;
                let values_list = center_struct
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        BisectingKMeansError::Persistence("center values is not a list".to_string())
                    })?;
                for row in 0..batch.num_rows() {
                    let values_array = values_list.value(row);
                    let values = values_array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| {
                            BisectingKMeansError::Persistence(
                                "center values are not Float64".to_string(),
                            )
                        })?
                        .values()
                        .to_vec();
                    let dense = if kinds.value(row) == 1 {
                        values
                    } else {
                        let size = center_struct
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| {
                                BisectingKMeansError::Persistence(
                                    "center size is not Int32".to_string(),
                                )
                            })?
                            .value(row) as usize;
                        let indices_list = center_struct
                            .column(2)
                            .as_any()
                            .downcast_ref::<ListArray>()
                            .ok_or_else(|| {
                                BisectingKMeansError::Persistence(
                                    "center indices is not a list".to_string(),
                                )
                            })?;
                        let indices_array = indices_list.value(row);
                        let sparse_indices = indices_array
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| {
                                BisectingKMeansError::Persistence(
                                    "center indices are not Int32".to_string(),
                                )
                            })?;
                        let mut dense = vec![0.0_f64; size];
                        for (position, &value) in values.iter().enumerate() {
                            dense[sparse_indices.value(position) as usize] = value;
                        }
                        dense
                    };
                    let children_values = children_list.value(row);
                    let children: Vec<i32> = children_values
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| {
                            BisectingKMeansError::Persistence(
                                "children entries are not Int32".to_string(),
                            )
                        })?
                        .values()
                        .to_vec();
                    nodes.push((indices.value(row), dense, children));
                }
            }
        }
        // Leaves are the childless nodes (internal nodes have children).
        let mut leaves: Vec<(i32, Vec<f64>)> = nodes
            .into_iter()
            .filter(|(_, _, children)| children.is_empty())
            .map(|(index, center, _)| (index, center))
            .collect();
        leaves.sort_by_key(|(index, _)| *index);
        let centers: Vec<MlVector> = leaves
            .into_iter()
            .map(|(_, values)| MlVector::Dense(values))
            .collect();
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("BisectingKMeans")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            seed: params.get("seed").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
            centers,
            assignments: Vec::new(),
            training_cost,
            iterations: 0,
            distance_measure,
        })
    }
    pub fn predict(&self, point: &MlVector) -> Result<usize, BisectingKMeansError> {
        let d = self.centers[0].size();
        if point.size() != d {
            return Err(BisectingKMeansError::DimensionMismatch {
                row: 0,
                expected: d,
                actual: point.size(),
            });
        }
        let x = point.to_dense();
        if let Some(feature) = x.iter().position(|v| !v.is_finite()) {
            return Err(BisectingKMeansError::InvalidValue { row: 0, feature });
        }
        Ok(self
            .centers
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                distance(&x, &a.to_dense(), self.distance_measure).total_cmp(&distance(
                    &x,
                    &b.to_dense(),
                    self.distance_measure,
                ))
            })
            .map(|(i, _)| i)
            .unwrap_or(0))
    }
    pub fn predict_all(&self, points: &[MlVector]) -> Result<Vec<usize>, BisectingKMeansError> {
        points.iter().map(|p| self.predict(p)).collect()
    }
    pub fn compute_cost(&self, points: &[MlVector]) -> Result<f64, BisectingKMeansError> {
        let mut cost = 0.0;
        for p in points {
            let c = self.predict(p)?;
            cost += distance(
                &p.to_dense(),
                &self.centers[c].to_dense(),
                self.distance_measure,
            );
        }
        if !cost.is_finite() {
            return Err(BisectingKMeansError::NonFiniteResult);
        }
        Ok(cost)
    }
}

impl Leaf {
    fn with_depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }
}
fn leaf_for(rows: Vec<usize>, data: &[Vec<f64>], measure: BisectingDistanceMeasure) -> Leaf {
    let d = data[0].len();
    let mut center = vec![0.0; d];
    for &i in &rows {
        for (c, x) in center.iter_mut().zip(&data[i]) {
            *c += x;
        }
    }
    for c in &mut center {
        *c /= rows.len() as f64;
    }
    if measure == BisectingDistanceMeasure::Cosine {
        normalize(&mut center);
    }
    let cost = rows
        .iter()
        .map(|&i| distance(&data[i], &center, measure))
        .sum();
    Leaf {
        rows,
        center,
        cost,
        depth: 0,
    }
}
fn split(
    rows: &[usize],
    data: &[Vec<f64>],
    max_iter: usize,
    rng: &mut u64,
    measure: BisectingDistanceMeasure,
) -> (Vec<usize>, Vec<usize>, usize) {
    let a = rows[(next(rng) as usize) % rows.len()];
    let b = rows
        .iter()
        .copied()
        .max_by(|&i, &j| {
            distance(&data[i], &data[a], measure).total_cmp(&distance(&data[j], &data[a], measure))
        })
        .unwrap_or(a);
    let mut centers = [data[a].clone(), data[b].clone()];
    let mut labels = vec![0; rows.len()];
    let mut used = 0;
    for it in 0..max_iter {
        let mut sums = [vec![0.0; data[0].len()], vec![0.0; data[0].len()]];
        let mut counts = [0usize; 2];
        for (j, &i) in rows.iter().enumerate() {
            let label = usize::from(
                distance(&data[i], &centers[1], measure) < distance(&data[i], &centers[0], measure),
            );
            labels[j] = label;
            counts[label] += 1;
            for (s, x) in sums[label].iter_mut().zip(&data[i]) {
                *s += x;
            }
        }
        if counts.contains(&0) {
            break;
        }
        let prev = centers.clone();
        for c in 0..2 {
            for j in 0..data[0].len() {
                centers[c][j] = sums[c][j] / counts[c] as f64;
            }
            if measure == BisectingDistanceMeasure::Cosine {
                normalize(&mut centers[c]);
            }
        }
        used = it + 1;
        if (0..2).all(|c| distance(&centers[c], &prev[c], measure) <= 1e-12) {
            break;
        }
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    for (j, &i) in rows.iter().enumerate() {
        if labels[j] == 0 {
            left.push(i);
        } else {
            right.push(i);
        }
    }
    (left, right, used)
}
fn distance(a: &[f64], b: &[f64], measure: BisectingDistanceMeasure) -> f64 {
    match measure {
        BisectingDistanceMeasure::Euclidean => {
            a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum()
        }
        BisectingDistanceMeasure::Cosine => {
            let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
            let norm_a = a.iter().map(|x| x * x).sum::<f64>().sqrt();
            let norm_b = b.iter().map(|x| x * x).sum::<f64>().sqrt();
            if norm_a == 0.0 || norm_b == 0.0 {
                1.0
            } else {
                (1.0 - (dot / (norm_a * norm_b)).clamp(-1.0, 1.0)).max(0.0)
            }
        }
    }
}
fn normalize(v: &mut [f64]) {
    let norm = v.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > 0.0 {
        for x in v {
            *x /= norm;
        }
    }
}
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}
