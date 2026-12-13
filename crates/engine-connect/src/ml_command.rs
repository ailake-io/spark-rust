//! Server-side Spark Connect `MLCommand` subset: `Fit` / `Transform` /
//! `Delete` / `CleanCache` for `LinearRegression` and
//! `LogisticRegression`, fitted models held in a session registry keyed
//! by `ObjectRef` id. Other estimators, transformer operators, and the
//! remaining MLCommand variants (Write/Read/Evaluate/CreateSummary/
//! GetModelSize) return a clear unsupported error.

use super::{ConnectError, ConnectSession, NativeQuery, connect_literal_scalar, proto};
use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StringArray,
    StructArray,
};
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_ml::{
    LinearRegression, LinearRegressionModel, LogisticRegression, LogisticRegressionConfig,
    LogisticRegressionModel, MlVector, SparseVector,
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum FittedMlModel {
    LinearRegression(LinearRegressionModel),
    LogisticRegression(LogisticRegressionModel),
}

fn param_scalar(params: Option<&proto::MlParams>, key: &str) -> Option<ScalarValue> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref() {
        Some(proto::expression::literal::LiteralType::Null(_)) => None,
        _ => connect_literal_scalar(literal).ok(),
    }
}

fn param_string(params: Option<&proto::MlParams>, key: &str) -> Option<String> {
    match param_scalar(params, key) {
        Some(ScalarValue::Utf8(Some(value))) => Some(value),
        _ => None,
    }
}

fn param_f64(params: Option<&proto::MlParams>, key: &str) -> Option<f64> {
    match param_scalar(params, key) {
        Some(ScalarValue::Float64(Some(v))) => Some(v),
        Some(ScalarValue::Float32(Some(v))) => Some(f64::from(v)),
        Some(ScalarValue::Int32(Some(v))) => Some(f64::from(v)),
        Some(ScalarValue::Int64(Some(v))) => Some(v as f64),
        _ => None,
    }
}

fn param_bool(params: Option<&proto::MlParams>, key: &str) -> Option<bool> {
    match param_scalar(params, key) {
        Some(ScalarValue::Boolean(Some(v))) => Some(v),
        _ => None,
    }
}

fn param_usize(params: Option<&proto::MlParams>, key: &str) -> Option<usize> {
    match param_scalar(params, key) {
        Some(ScalarValue::Int32(Some(v))) if v >= 0 => Some(v as usize),
        Some(ScalarValue::Int64(Some(v))) if v >= 0 => usize::try_from(v).ok(),
        _ => None,
    }
}

fn arrow_row_to_ml_vector(array: &ArrayRef, row: usize) -> Result<MlVector, ConnectError> {
    let unsupported = |detail: &str| {
        ConnectError::UnsupportedPlan(format!(
            "MLCommand dataset features: {detail} is not supported yet"
        ))
    };
    match array.data_type() {
        ArrowDataType::Struct(fields) => {
            // VectorUDT struct: type (int8), size (int32), indices, values.
            let st = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| unsupported("expected VectorUDT struct"))?;
            if fields.len() < 4 {
                return Err(unsupported("VectorUDT struct with fewer than 4 fields"));
            }
            let kind = st
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| unsupported("VectorUDT.type is not Int8"))?
                .value(row);
            let size = st
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| unsupported("VectorUDT.size is not Int32"))?
                .value(row);
            let values = extract_f64_list(st.column(3), row)?;
            if kind == 0 {
                Ok(MlVector::Dense(values))
            } else {
                let indices = extract_i32_list(st.column(2), row)?;
                let sparse = SparseVector::new(
                    size.max(0) as usize,
                    indices.iter().map(|v| *v as usize).collect(),
                    values,
                )
                .map_err(|e| {
                    ConnectError::UnsupportedPlan(format!("invalid sparse vector: {e}"))
                })?;
                Ok(MlVector::Sparse(sparse))
            }
        }
        ArrowDataType::List(_) | ArrowDataType::FixedSizeList(_, _) => {
            Ok(MlVector::Dense(extract_f64_list(array, row)?))
        }
        other => Err(unsupported(&format!(
            "features column type {other:?} (expected VectorUDT struct or list<double>)"
        ))),
    }
}

fn extract_f64_list(array: &ArrayRef, row: usize) -> Result<Vec<f64>, ConnectError> {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| ConnectError::UnsupportedPlan("expected list array".into()))?;
    if list.is_null(row) {
        return Ok(Vec::new());
    }
    let values = list.value(row);
    let values = values
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| ConnectError::UnsupportedPlan("expected list<double>".into()))?;
    Ok(values.values().to_vec())
}

fn extract_i32_list(array: &ArrayRef, row: usize) -> Result<Vec<i32>, ConnectError> {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| ConnectError::UnsupportedPlan("expected list array".into()))?;
    if list.is_null(row) {
        return Ok(Vec::new());
    }
    let values = list.value(row);
    let values = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| ConnectError::UnsupportedPlan("expected list<int>".into()))?;
    Ok(values.values().to_vec())
}

fn extract_features(
    schema: &std::sync::Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<MlVector>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(arrow_row_to_ml_vector(batch.column(index), row)?);
        }
    }
    Ok(out)
}

fn extract_labels(
    schema: &std::sync::Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<f64>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let scalar =
                ScalarValue::try_from_array(batch.column(index), row).map_err(ConnectError::Sql)?;
            let value = match scalar {
                ScalarValue::Float64(Some(v)) => v,
                ScalarValue::Float32(Some(v)) => f64::from(v),
                ScalarValue::Int32(Some(v)) => f64::from(v),
                ScalarValue::Int64(Some(v)) => v as f64,
                ScalarValue::Null | _ => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "ML label column {column:?} must be numeric and non-null"
                    )));
                }
            };
            out.push(value);
        }
    }
    Ok(out)
}

impl ConnectSession {
    pub(crate) async fn execute_ml_fit(
        &self,
        fit: &proto::ml_command::Fit,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let estimator = fit
            .estimator
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Fit has no estimator".into()))?;
        let dataset = fit
            .dataset
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Fit has no dataset".into()))?;
        let params = fit.params.as_ref();
        let features_col = param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
        let label_col = param_string(params, "labelCol").unwrap_or_else(|| "label".into());
        let query = self.plan_relation(dataset).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let features = extract_features(&schema, &batches, &features_col)?;
        let labels = extract_labels(&schema, &batches, &label_col)?;
        let model = match estimator.name.as_str() {
            "org.apache.spark.ml.regression.LinearRegression" => {
                let mut lr = LinearRegression::new();
                if let Some(reg) = param_f64(params, "regParam") {
                    lr = lr.with_reg_param(reg).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?;
                }
                if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                    lr = lr.with_fit_intercept(fit_intercept);
                }
                FittedMlModel::LinearRegression(lr.fit(&features, &labels, None).map_err(|e| {
                    ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                        e.to_string(),
                    ))
                })?)
            }
            "org.apache.spark.ml.classification.LogisticRegression" => {
                let mut config = LogisticRegressionConfig::default();
                if let Some(reg) = param_f64(params, "regParam") {
                    config = config.with_reg_param(reg).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    if max_iter > 0 {
                        config = config.with_max_iter(max_iter).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?;
                    }
                }
                if let Some(tol) = param_f64(params, "tol") {
                    config = config.with_tolerance(tol).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?;
                }
                if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                    config = config.with_fit_intercept(fit_intercept);
                }
                if let Some(threshold) = param_f64(params, "threshold") {
                    config = config.with_threshold(threshold).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?;
                }
                FittedMlModel::LogisticRegression(
                    LogisticRegression::fit(&features, &labels, None, config).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?,
                )
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML estimator {other:?} is not supported by the native engine yet (LinearRegression/LogisticRegression only)"
                )));
            }
        };
        let object_id = uuid::Uuid::new_v4().to_string();
        self.ml_models
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
            })?
            .insert(object_id.clone(), model);
        Ok(proto::MlCommandResult {
            result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                proto::ml_command_result::MlOperatorInfo {
                    uid: if estimator.uid.is_empty() {
                        None
                    } else {
                        Some(estimator.uid.clone())
                    },
                    params: fit.params.clone(),
                    warning_message: None,
                    r#type: Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(
                        proto::ObjectRef { id: object_id },
                    )),
                },
            )),
        })
    }

    pub(crate) fn ml_delete(&self, refs: &[proto::ObjectRef]) -> Result<(), ConnectError> {
        let mut registry = self.ml_models.write().map_err(|_| {
            ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
        })?;
        for reference in refs {
            registry.remove(&reference.id);
        }
        Ok(())
    }

    pub(crate) fn ml_clean_cache(&self) -> Result<(), ConnectError> {
        self.ml_models
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
            })?
            .clear();
        Ok(())
    }

    pub(crate) async fn ml_transform_query(
        &self,
        transform: &proto::ml_relation::Transform,
    ) -> Result<NativeQuery, ConnectError> {
        let input = transform.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML Transform has no input relation".into())
        })?;
        let query = self.plan_relation(input).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let params = transform.params.as_ref();
        let features_col = param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
        let prediction_col =
            param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
        let operator = transform
            .operator
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Transform has no operator".into()))?;
        let model = match operator {
            proto::ml_relation::transform::Operator::ObjRef(reference) => {
                let registry = self.ml_models.read().map_err(|_| {
                    ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
                })?;
                registry.get(&reference.id).cloned().ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "unknown ML model object id {:?}",
                        reference.id
                    ))
                })?
            }
            proto::ml_relation::transform::Operator::Transformer(operator) => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML transformer operator {:?} is not supported by the native engine yet (fitted models via MLCommand Fit only)",
                    operator.name
                )));
            }
        };
        let features_index = schema.index_of(&features_col)?;
        let mut out_fields: Vec<Field> =
            schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut new_batches = Vec::with_capacity(batches.len());
        match &model {
            FittedMlModel::LinearRegression(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::LogisticRegression(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(
                    probability_col.clone(),
                    vector_udt_field_type(),
                    true,
                ));
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                let coefficients = model.coefficients().to_vec();
                let intercept = model.intercept();
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut margins = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?);
                        let dense = vector.to_dense();
                        margins.push(
                            coefficients
                                .iter()
                                .zip(&dense)
                                .map(|(w, x)| w * x)
                                .sum::<f64>()
                                + intercept,
                        );
                    }
                    let raw_col_data = dense_vector_udt_array(
                        &margins.iter().map(|m| vec![-m, *m]).collect::<Vec<_>>(),
                    );
                    let prob_col_data = dense_vector_udt_array(
                        &margins
                            .iter()
                            .map(|m| {
                                let p = 1.0 / (1.0 + (-m).exp());
                                vec![1.0 - p, p]
                            })
                            .collect::<Vec<_>>(),
                    );
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(raw_col_data);
                    columns.push(prob_col_data);
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        self.sql
            .read_batches(out_schema, vec![new_batches])
            .map_err(ConnectError::Sql)
    }
}

fn vector_udt_field_type() -> ArrowDataType {
    ArrowDataType::Struct(
        vec![
            Field::new("type", ArrowDataType::Int8, false),
            Field::new("size", ArrowDataType::Int32, false),
            Field::new(
                "indices",
                ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, true))),
                true,
            ),
            Field::new(
                "values",
                ArrowDataType::List(Arc::new(Field::new(
                    "element",
                    ArrowDataType::Float64,
                    true,
                ))),
                true,
            ),
        ]
        .into(),
    )
}

fn dense_vector_udt_array(rows: &[Vec<f64>]) -> ArrayRef {
    use datafusion::arrow::array::{Int8Array, Int32Array, ListArray, StringArray};
    let n = rows.len();
    let types = Int8Array::from(vec![0_i8; n]);
    let sizes = Int32Array::from(vec![rows.first().map(|r| r.len() as i32).unwrap_or(0); n]);
    let indices_offsets = datafusion::arrow::buffer::OffsetBuffer::new(
        datafusion::arrow::buffer::ScalarBuffer::new(vec![0_i32; n + 1].into(), 0, n + 1),
    );
    let indices = ListArray::new(
        Arc::new(Field::new("element", ArrowDataType::Int32, true)),
        indices_offsets,
        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
        None,
    );
    let mut values_flat = Vec::new();
    let mut values_offsets = vec![0_i32];
    for row in rows {
        values_flat.extend(row.iter().copied());
        values_offsets.push(values_flat.len() as i32);
    }
    let values =
        ListArray::new(
            Arc::new(Field::new("element", ArrowDataType::Float64, true)),
            datafusion::arrow::buffer::OffsetBuffer::new(
                datafusion::arrow::buffer::ScalarBuffer::new(values_offsets.into(), 0, n + 1),
            ),
            Arc::new(Float64Array::from(values_flat)) as ArrayRef,
            None,
        );
    let struct_array = datafusion::arrow::array::StructArray::from(vec![
        (
            Arc::new(Field::new("type", ArrowDataType::Int8, false)),
            Arc::new(types) as ArrayRef,
        ),
        (
            Arc::new(Field::new("size", ArrowDataType::Int32, false)),
            Arc::new(sizes) as ArrayRef,
        ),
        (
            Arc::new(Field::new(
                "indices",
                ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, true))),
                true,
            )),
            Arc::new(indices) as ArrayRef,
        ),
        (
            Arc::new(Field::new(
                "values",
                ArrowDataType::List(Arc::new(Field::new(
                    "element",
                    ArrowDataType::Float64,
                    true,
                ))),
                true,
            )),
            Arc::new(values) as ArrayRef,
        ),
    ]);
    Arc::new(struct_array)
}
