//! Server-side Spark Connect MLCommand support for native estimators,
//! fitted-model operations, summaries, evaluation and persistence. Fitted
//! objects are held in a session registry keyed by `ObjectRef` id; features
//! without a local implementation return a clear unsupported error.

use super::{
    ConnectError, ConnectSession, NativeQuery, connect_literal_scalar, proto,
    scalar_to_connect_literal,
};
use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int8Array, Int32Array, Int64Array, ListArray, StringArray,
    StructArray, new_empty_array,
};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_ml::{
    ALS, ALSModel, Binarizer, BisectingDistanceMeasure, BisectingKMeans, BisectingKMeansConfig,
    CountVectorizer, CountVectorizerModel,
    BisectingKMeansModel, DecisionTreeClassificationModel, DecisionTreeClassifier, DecisionTreeImpurity,
    DecisionTreeRegressionModel, DecisionTreeRegressor, FMClassificationModel, FMClassifier,
    FMRegressionModel, FMRegressor, FittedStandardScaler, GBTClassificationModel, GBTClassifier,
    DCT, ElementwiseProduct, GaussianCovariance, GaussianMixture, GaussianMixtureConfig,
    GaussianMixtureModel,
    GBTRegressionModel, GBTRegressor, KMeans, KMeansConfig, KMeansModel, LinearRegression,
    LinearRegressionModel, LinearSVC, LinearSVCModel, LocalLDAModel, LogisticRegression,
    LogisticRegressionConfig, LogisticRegressionModel, MaxAbsScaler, MaxAbsScalerModel, MlVector,
    MulticlassLogisticRegressionModel, MultilayerPerceptronClassificationModel,
    FittedMinMaxScaler, HashingTF, IDF, IDFModel, MinMaxScaler, MultilayerPerceptronClassifier,
    NGram, NaiveBayes, NaiveBayesConfig, NaiveBayesModel,
    Normalizer, OneVsRest, PCA, PCAModel, QuantileDiscretizer, QuantileDiscretizerHandleInvalid,
    QuantileDiscretizerModel,
    OneVsRestModel, PicInitMode, PowerIterationClustering,
    RandomForestClassificationModel, RandomForestClassifier,
    PolynomialExpansion, RandomForestRegressionModel, RandomForestRegressor, Rating, RegexTokenizer,
    SparseVector, StandardScaler, StopWordsRemover, StringIndexer, StringIndexerHandleInvalid,
    StringIndexerModel, StringIndexerOrder, Tokenizer, VectorSlicer, Word2Vec, Word2VecModel,
};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum FittedMlModel {
    LinearRegression(LinearRegressionModel),
    LogisticRegression(LogisticRegressionModel),
    MulticlassLogisticRegression(MulticlassLogisticRegressionModel),
    DecisionTreeClassifier(DecisionTreeClassificationModel),
    DecisionTreeRegressor(DecisionTreeRegressionModel),
    RandomForestClassifier(RandomForestClassificationModel),
    RandomForestRegressor(RandomForestRegressionModel),
    GBTClassifier(GBTClassificationModel),
    GBTRegressor(GBTRegressionModel),
    LinearSVC(LinearSVCModel),
    NaiveBayes(NaiveBayesModel),
    KMeans(KMeansModel),
    MultilayerPerceptronClassifier(MultilayerPerceptronClassificationModel),
    FMClassifier(FMClassificationModel),
    FMRegressor(FMRegressionModel),
    ALS(ALSModel),
    LDA(LocalLDAModel),
    OneVsRest(OneVsRestModel),
    StringIndexer(StringIndexerModel),
    StandardScaler(FittedStandardScaler),
    MaxAbsScaler(MaxAbsScalerModel),
    GaussianMixture(GaussianMixtureModel),
    BisectingKMeans(BisectingKMeansModel),
    PowerIterationClustering(PicFittedModel),
    CountVectorizer(CountVectorizerModel),
    IDF(IDFModel),
    Word2Vec(Word2VecModel),
    MinMaxScaler(FittedMinMaxScaler),
    PCA(PCAModel),
    QuantileDiscretizer(QuantileDiscretizerModel),
}

/// Fitted PowerIterationClustering assignment (vertex -> cluster index),
/// kept in the session registry; persistence is not supported for this
/// model kind (the engine-ml core has no PIC model save/load).
#[derive(Clone, Debug)]
pub(crate) struct PicFittedModel {
    pub(crate) assignment: std::collections::BTreeMap<i64, usize>,
    pub(crate) src_col: String,
    pub(crate) dst_col: String,
    pub(crate) weight_col: String,
}

/// Cached model summary (Spark Connect `CreateSummary`): label and
/// prediction distributions, confusion matrix over the sorted union
/// of labels, and scalar metrics (classification accuracy/log loss or
/// regression rmse/mse/mae/r2 depending on the model kind).
#[derive(Clone, Debug)]
pub(crate) struct MlSummaryData {
    pub(crate) classes: Vec<f64>,
    pub(crate) precision_by_label: Vec<f64>,
    pub(crate) recall_by_label: Vec<f64>,
    pub(crate) f_measure_by_label: Vec<f64>,
    pub(crate) weighted_precision: Option<f64>,
    pub(crate) weighted_recall: Option<f64>,
    pub(crate) weighted_f_measure: Option<f64>,
    pub(crate) label_distribution: Vec<(f64, f64)>,
    pub(crate) prediction_distribution: Vec<(f64, f64)>,
    pub(crate) confusion_matrix: Vec<Vec<f64>>,
    pub(crate) accuracy: Option<f64>,
    pub(crate) log_loss: Option<f64>,
    pub(crate) rmse: Option<f64>,
    pub(crate) mse: Option<f64>,
    pub(crate) mae: Option<f64>,
    pub(crate) r2: Option<f64>,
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

fn sql_exec_err(detail: String) -> ConnectError {
    ConnectError::Sql(datafusion::common::DataFusionError::Execution(detail))
}

fn param_i64(params: Option<&proto::MlParams>, key: &str) -> Option<i64> {
    match param_scalar(params, key) {
        Some(ScalarValue::Int32(Some(v))) => Some(i64::from(v)),
        Some(ScalarValue::Int64(Some(v))) => Some(v),
        _ => None,
    }
}

fn param_int_list(params: Option<&proto::MlParams>, key: &str) -> Option<Vec<i64>> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref()? {
        proto::expression::literal::LiteralType::SpecializedArray(arr) => match arr.value_type.as_ref()? {
            proto::expression::literal::specialized_array::ValueType::Ints(v) => {
                Some(v.values.iter().map(|x| i64::from(*x)).collect())
            }
            proto::expression::literal::specialized_array::ValueType::Longs(v) => {
                Some(v.values.clone())
            }
            _ => None,
        },
        _ => None,
    }
}

fn param_double_list(params: Option<&proto::MlParams>, key: &str) -> Option<Vec<f64>> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref()? {
        proto::expression::literal::LiteralType::SpecializedArray(arr) => match arr.value_type.as_ref()? {
            proto::expression::literal::specialized_array::ValueType::Doubles(v) => {
                Some(v.values.clone())
            }
            proto::expression::literal::specialized_array::ValueType::Floats(v) => {
                Some(v.values.iter().map(|x| f64::from(*x)).collect())
            }
            _ => None,
        },
        _ => None,
    }
}

fn param_string_list(params: Option<&proto::MlParams>, key: &str) -> Option<Vec<String>> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref()? {
        proto::expression::literal::LiteralType::SpecializedArray(arr) => match arr.value_type.as_ref()? {
            proto::expression::literal::specialized_array::ValueType::Strings(v) => {
                Some(v.values.clone())
            }
            _ => None,
        },
        _ => None,
    }
}

fn parse_impurity(value: &str) -> Result<DecisionTreeImpurity, ConnectError> {
    match value {
        "gini" => Ok(DecisionTreeImpurity::Gini),
        "entropy" => Ok(DecisionTreeImpurity::Entropy),
        other => Err(ConnectError::UnsupportedPlan(format!(
            "impurity {other:?} is not supported by the native engine yet (gini/entropy only)"
        ))),
    }
}

fn apply_dt_classifier_params(
    mut est: DecisionTreeClassifier,
    params: Option<&proto::MlParams>,
) -> Result<DecisionTreeClassifier, ConnectError> {
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    Ok(est)
}

fn apply_dt_regressor_params(
    mut est: DecisionTreeRegressor,
    params: Option<&proto::MlParams>,
) -> Result<DecisionTreeRegressor, ConnectError> {
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    Ok(est)
}

fn apply_forest_classifier_params(
    mut est: RandomForestClassifier,
    params: Option<&proto::MlParams>,
) -> Result<RandomForestClassifier, ConnectError> {
    if let Some(v) = param_usize(params, "numTrees") {
        est = est.with_num_trees(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_string(params, "impurity") {
        est = est.with_impurity(parse_impurity(&v)?);
    }
    if let Some(v) = param_string(params, "featureSubsetStrategy") {
        est = est.with_feature_subset_strategy(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_bool(params, "bootstrap") {
        est = est.with_bootstrap(v);
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est.with_subsampling_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_i64(params, "seed") {
        est = est.with_seed(v);
    }
    Ok(est)
}

fn apply_forest_regressor_params(
    mut est: RandomForestRegressor,
    params: Option<&proto::MlParams>,
) -> Result<RandomForestRegressor, ConnectError> {
    if let Some(v) = param_usize(params, "numTrees") {
        est = est.with_num_trees(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_string(params, "featureSubsetStrategy") {
        est = est.with_feature_subset_strategy(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_bool(params, "bootstrap") {
        est = est.with_bootstrap(v);
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est.with_subsampling_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_i64(params, "seed") {
        est = est.with_seed(v);
    }
    Ok(est)
}

fn apply_gbt_classifier_params(
    mut est: GBTClassifier,
    params: Option<&proto::MlParams>,
) -> Result<GBTClassifier, ConnectError> {
    if let Some(v) = param_usize(params, "maxIter") {
        est = est.with_max_iter(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v);
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v);
    }
    if let Some(v) = param_f64(params, "learningRate") {
        est = est.with_learning_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est.with_subsampling_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v);
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v);
    }
    if let Some(v) = param_i64(params, "seed") {
        est = est.with_seed(v);
    }
    Ok(est)
}

fn apply_gbt_regressor_params(
    mut est: GBTRegressor,
    params: Option<&proto::MlParams>,
) -> Result<GBTRegressor, ConnectError> {
    if let Some(v) = param_usize(params, "maxIter") {
        est = est.with_max_iter(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v);
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v);
    }
    if let Some(v) = param_f64(params, "learningRate") {
        est = est.with_learning_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est.with_subsampling_rate(v).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est.with_min_instances_per_node(v);
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est.with_min_info_gain(v);
    }
    if let Some(v) = param_i64(params, "seed") {
        est = est.with_seed(v);
    }
    Ok(est)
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

fn extract_pic_edges(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    params: Option<&proto::MlParams>,
) -> Result<Vec<(i64, i64, f64)>, ConnectError> {
    let src_col = param_string(params, "srcCol").unwrap_or_else(|| "src".into());
    let dst_col = param_string(params, "dstCol").unwrap_or_else(|| "dst".into());
    let weight_col = param_string(params, "weightCol").unwrap_or_else(|| "weight".into());
    let srcs = extract_labels(schema, batches, &src_col)?;
    let dsts = extract_labels(schema, batches, &dst_col)?;
    let weights = if schema.index_of(&weight_col).is_ok() {
        extract_labels(schema, batches, &weight_col)?
    } else {
        vec![1.0; srcs.len()]
    };
    Ok(srcs
        .into_iter()
        .zip(dsts)
        .zip(weights)
        .map(|((src, dst), weight)| (src.round() as i64, dst.round() as i64, weight))
        .collect())
}

fn extract_string_list_col(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<Option<Vec<String>>>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        let array = batch.column(index);
        let list = array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "ML input column {column:?} must be an array<string> list"
                ))
            })?;
        for row in 0..batch.num_rows() {
            if list.is_null(row) {
                out.push(None);
                continue;
            }
            let values = list.value(row);
            let strings = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "ML input column {column:?} must be an array<string> list"
                    ))
                })?;
            out.push(Some(
                (0..strings.len())
                    .map(|i| {
                        if strings.is_null(i) {
                            String::new()
                        } else {
                            strings.value(i).to_string()
                        }
                    })
                    .collect(),
            ));
        }
    }
    Ok(out)
}

fn string_list_array(rows: &[Option<Vec<String>>]) -> ArrayRef {
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    let mut offsets = vec![0_i32];
    let mut flat: Vec<Option<String>> = Vec::new();
    let mut validity: Vec<bool> = Vec::new();
    for row in rows {
        match row {
            None => {
                flat.push(None);
                validity.push(false);
            }
            Some(values) => {
                for value in values {
                    flat.push(Some(value.clone()));
                    validity.push(true);
                }
            }
        }
        offsets.push(flat.len() as i32);
    }
    let values_array = StringArray::from(
        flat.iter()
            .map(|v| v.as_deref())
            .collect::<Vec<_>>(),
    );
    let validity_buffer = datafusion::arrow::buffer::BooleanBuffer::from(validity);
    let null_buffer = if validity_buffer.iter().all(|v| v) {
        None
    } else {
        Some(datafusion::arrow::buffer::NullBuffer::new(validity_buffer))
    };
    Arc::new(
        ListArray::new(
            Arc::new(Field::new("element", ArrowDataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Arc::new(values_array) as ArrayRef,
            null_buffer,
        ),
    )
}

fn extract_optional_doubles(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<Option<f64>>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let scalar =
                ScalarValue::try_from_array(batch.column(index), row).map_err(ConnectError::Sql)?;
            out.push(match scalar {
                ScalarValue::Float64(Some(v)) => Some(v),
                ScalarValue::Float32(Some(v)) => Some(f64::from(v)),
                ScalarValue::Int64(Some(v)) => Some(v as f64),
                ScalarValue::Int32(Some(v)) => Some(f64::from(v)),
                ScalarValue::Null => None,
                _ => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "ML input column {column:?} must be numeric"
                    )))
                }
            });
        }
    }
    Ok(out)
}

fn extract_concat_features(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    columns: &[String],
) -> Result<Vec<MlVector>, ConnectError> {
    let mut per_col: Vec<Vec<MlVector>> = Vec::with_capacity(columns.len());
    for column in columns {
        per_col.push(extract_features(schema, batches, column)?);
    }
    let rows = per_col.first().map_or(0, |v| v.len());
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let mut dense = Vec::new();
        for col_values in &per_col {
            dense.extend(col_values[row].to_dense());
        }
        out.push(MlVector::Dense(dense));
    }
    Ok(out)
}

fn extract_string_col(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<Option<String>>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        let array = batch.column(index);
        let strings = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "ML StringIndexer input column {column:?} must be Utf8"
                ))
            })?;
        for row in 0..batch.num_rows() {
            out.push(if strings.is_null(row) {
                None
            } else {
                Some(strings.value(row).to_string())
            });
        }
    }
    Ok(out)
}

fn extract_ratings(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    params: Option<&proto::MlParams>,
) -> Result<Vec<Rating>, ConnectError> {
    let user_col = param_string(params, "userCol").unwrap_or_else(|| "user".into());
    let item_col = param_string(params, "itemCol").unwrap_or_else(|| "item".into());
    let rating_col = param_string(params, "ratingCol").unwrap_or_else(|| "rating".into());
    extract_ratings_cols(schema, batches, &user_col, &item_col, &rating_col)
}

fn extract_ratings_cols(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    user_col: &str,
    item_col: &str,
    rating_col: &str,
) -> Result<Vec<Rating>, ConnectError> {
    let users = extract_labels(schema, batches, user_col)?;
    let items = extract_labels(schema, batches, item_col)?;
    let ratings = extract_labels(schema, batches, rating_col)?;
    let mut out = Vec::with_capacity(ratings.len());
    for ((user, item), rating) in users.into_iter().zip(items).zip(ratings) {
        out.push(Rating::new(user as i32, item as i32, rating));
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
        let is_als = estimator.name == "org.apache.spark.ml.recommendation.ALS";
        let is_pic =
            estimator.name == "org.apache.spark.ml.clustering.PowerIterationClustering";
        let is_string_indexer = estimator.name == "org.apache.spark.ml.feature.StringIndexer";
        let als_ratings: Vec<Rating> = if is_als {
            extract_ratings(&schema, &batches, params)?
        } else {
            Vec::new()
        };
        let pic_edges: Vec<(i64, i64, f64)> = if is_pic {
            extract_pic_edges(&schema, &batches, params)?
        } else {
            Vec::new()
        };
        let string_values: Vec<Option<String>> = if is_string_indexer {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
            extract_string_col(&schema, &batches, &input_col)?
        } else {
            Vec::new()
        };
        let features = if is_als
            || is_string_indexer
            || is_pic
            || estimator.name == "org.apache.spark.ml.feature.CountVectorizer"
            || estimator.name == "org.apache.spark.ml.feature.Word2Vec"
            || estimator.name == "org.apache.spark.ml.feature.QuantileDiscretizer"
        {
            Vec::new()
        } else if estimator.name == "org.apache.spark.ml.classification.FMClassifier"
            || estimator.name == "org.apache.spark.ml.regression.FMRegressor"
        {
            let cols = param_string_list(params, "featuresCols")
                .filter(|cols| !cols.is_empty())
                .unwrap_or_else(|| vec![features_col.clone()]);
            extract_concat_features(&schema, &batches, &cols)?
        } else {
            extract_features(&schema, &batches, &features_col)?
        };
        let documents: Vec<Vec<String>> =
            if estimator.name == "org.apache.spark.ml.feature.CountVectorizer"
                || estimator.name == "org.apache.spark.ml.feature.Word2Vec"
            {
                let input_col =
                    param_string(params, "inputCol").unwrap_or_else(|| "words".into());
                extract_string_list_col(&schema, &batches, &input_col)?
                    .into_iter()
                    .map(|list| list.unwrap_or_default())
                    .collect()
            } else {
                Vec::new()
            };
        let quantile_values: Vec<Option<f64>> =
            if estimator.name == "org.apache.spark.ml.feature.QuantileDiscretizer" {
                let input_col =
                    param_string(params, "inputCol").unwrap_or_else(|| "input".into());
                extract_optional_doubles(&schema, &batches, &input_col)?
            } else {
                Vec::new()
            };
        let labels = if estimator.name == "org.apache.spark.ml.clustering.KMeans"
            || estimator.name == "org.apache.spark.ml.clustering.GaussianMixture"
            || estimator.name == "org.apache.spark.ml.clustering.BisectingKMeans"
            || is_pic
            || estimator.name == "org.apache.spark.ml.clustering.LDA"
            || estimator.name == "org.apache.spark.ml.feature.IDF"
            || estimator.name == "org.apache.spark.ml.feature.Word2Vec"
            || estimator.name == "org.apache.spark.ml.feature.CountVectorizer"
            || estimator.name == "org.apache.spark.ml.feature.MinMaxScaler"
            || estimator.name == "org.apache.spark.ml.feature.PCA"
            || estimator.name == "org.apache.spark.ml.feature.QuantileDiscretizer"
            || estimator.name == "org.apache.spark.ml.feature.StandardScaler"
            || estimator.name == "org.apache.spark.ml.feature.MaxAbsScaler"
            || is_als
            || is_string_indexer
        {
            Vec::new()
        } else {
            extract_labels(&schema, &batches, &label_col)?
        };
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
                let mut distinct_labels: Vec<f64> = labels.clone();
                distinct_labels.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                distinct_labels.dedup();
                if distinct_labels.len() > 2 {
                    FittedMlModel::MulticlassLogisticRegression(
                        LogisticRegression::fit_multiclass(&features, &labels, None, config)
                            .map_err(|e| {
                                ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                    e.to_string(),
                                ))
                            })?,
                    )
                } else {
                    FittedMlModel::LogisticRegression(
                        LogisticRegression::fit(&features, &labels, None, config).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?,
                    )
                }
            }
            "org.apache.spark.ml.classification.DecisionTreeClassifier" => {
                let mut est = DecisionTreeClassifier::new();
                est = apply_dt_classifier_params(est, params)?;
                if let Some(impurity) = param_string(params, "impurity") {
                    est = est.with_impurity(parse_impurity(&impurity)?);
                }
                FittedMlModel::DecisionTreeClassifier(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.DecisionTreeRegressor" => {
                let mut est = DecisionTreeRegressor::new();
                est = apply_dt_regressor_params(est, params)?;
                FittedMlModel::DecisionTreeRegressor(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.RandomForestClassifier" => {
                let mut est = RandomForestClassifier::new();
                est = apply_forest_classifier_params(est, params)?;
                FittedMlModel::RandomForestClassifier(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.RandomForestRegressor" => {
                let mut est = RandomForestRegressor::new();
                est = apply_forest_regressor_params(est, params)?;
                FittedMlModel::RandomForestRegressor(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.GBTClassifier" => {
                if let Some(loss) = param_string(params, "loss") {
                    if loss != "log_loss" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "GBTClassifier loss {loss:?} is not supported by the native engine yet (log_loss only)"
                        )));
                    }
                }
                let mut est = GBTClassifier::new();
                est = apply_gbt_classifier_params(est, params)?;
                FittedMlModel::GBTClassifier(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.GBTRegressor" => {
                let mut est = GBTRegressor::new();
                est = apply_gbt_regressor_params(est, params)?;
                FittedMlModel::GBTRegressor(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.LinearSVC" => {
                if param_bool(params, "fitIntercept") == Some(false) {
                    return Err(ConnectError::UnsupportedPlan(
                        "LinearSVC fitIntercept=false is not supported by the native core (intercept always fitted)".into(),
                    ));
                }
                let mut est = LinearSVC::new();
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est.with_reg_param(reg).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(threshold) = param_f64(params, "threshold") {
                    est = est.with_threshold(threshold);
                }
                FittedMlModel::LinearSVC(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.NaiveBayes" => {
                if let Some(model_type) = param_string(params, "modelType") {
                    if model_type != "multinomial" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "NaiveBayes modelType {model_type:?} is not supported by the native engine yet (multinomial only)"
                        )));
                    }
                }
                let mut config = NaiveBayesConfig::default();
                if let Some(smoothing) = param_f64(params, "smoothing") {
                    config = config
                        .with_smoothing(smoothing)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                FittedMlModel::NaiveBayes(
                    NaiveBayes::fit(&features, &labels, config)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.KMeans" => {
                if let Some(distance) = param_string(params, "distanceMeasure") {
                    if distance != "euclidean" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "KMeans distanceMeasure {distance:?} is not supported by the native engine yet (euclidean only)"
                        )));
                    }
                }
                let k = param_usize(params, "k").unwrap_or(2);
                let mut config = KMeansConfig::new(k).map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    config = config
                        .with_max_iterations(max_iter)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(tol) = param_f64(params, "tol") {
                    config = config.with_tolerance(tol).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    config = config.with_seed(seed as u64);
                }
                FittedMlModel::KMeans(
                    KMeans::fit(&features, config).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.MultilayerPerceptronClassifier" => {
                if let Some(solver) = param_string(params, "solver") {
                    if solver != "lbfgs" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "MultilayerPerceptronClassifier solver {solver:?} is not supported by the native engine yet (lbfgs only)"
                        )));
                    }
                }
                let layers: Vec<usize> = param_int_list(params, "layers")
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "MultilayerPerceptronClassifier requires the layers param".into(),
                        )
                    })?
                    .into_iter()
                    .filter_map(|v| usize::try_from(v).ok())
                    .collect();
                let mut est = MultilayerPerceptronClassifier::new();
                est = est.with_layers(layers).map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                FittedMlModel::MultilayerPerceptronClassifier(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.FMClassifier" => {
                let mut est = FMClassifier::new();
                if let Some(factor_size) = param_usize(params, "factorSize") {
                    est = est.with_factor_size(factor_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est.with_reg_param(reg);
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                FittedMlModel::FMClassifier(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.FMRegressor" => {
                let mut est = FMRegressor::new();
                if let Some(factor_size) = param_usize(params, "factorSize") {
                    est = est.with_factor_size(factor_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est.with_reg_param(reg);
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                FittedMlModel::FMRegressor(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.recommendation.ALS" => {
                let mut est = ALS::new();
                if let Some(rank) = param_usize(params, "rank") {
                    est = est.with_rank(rank).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est.with_reg_param(reg).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(alpha) = param_f64(params, "alpha") {
                    est = est.with_alpha(alpha).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed as u64);
                }
                if let Some(implicit) = param_bool(params, "implicitPrefs") {
                    est = est.with_implicit_prefs(implicit);
                }
                if let Some(nonnegative) = param_bool(params, "nonnegative") {
                    est = est.with_nonnegative(nonnegative);
                }
                FittedMlModel::ALS(
                    est.fit(&als_ratings).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.LDA" => {
                let mut est = engine_ml::LDA::new();
                if let Some(k) = param_usize(params, "k") {
                    est = est.with_k(k).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                if let Some(decay) = param_f64(params, "learningDecay") {
                    est = est.with_learning_decay(decay);
                }
                if let Some(offset) = param_f64(params, "learningOffset") {
                    est = est.with_learning_offset(offset);
                }
                if let Some(rate) = param_f64(params, "subsamplingRate") {
                    est = est.with_subsampling_rate(rate);
                }
                if let Some(optimize) = param_bool(params, "optimizeDocConcentration") {
                    est = est.with_optimize_doc_concentration(optimize);
                }
                if let Some(doc_conc) = param_double_list(params, "docConcentration") {
                    est = est.with_doc_concentration(doc_conc);
                }
                if let Some(topic_conc) = param_f64(params, "topicConcentration") {
                    est = est.with_topic_concentration(topic_conc);
                }
                FittedMlModel::LDA(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.OneVsRest" => {
                if let Some(classifier) = param_string(params, "classifier") {
                    if !classifier.contains("LogisticRegression") {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "OneVsRest base classifier {classifier:?} is not supported by the native engine yet (LogisticRegression only)"
                        )));
                    }
                }
                let mut config = LogisticRegressionConfig::default();
                if let Some(reg) = param_f64(params, "regParam") {
                    config = config.with_reg_param(reg).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    if max_iter > 0 {
                        config = config.with_max_iter(max_iter).map_err(|e| sql_exec_err(e.to_string()))?;
                    }
                }
                if let Some(tol) = param_f64(params, "tol") {
                    config = config.with_tolerance(tol).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                    config = config.with_fit_intercept(fit_intercept);
                }
                let mut est = OneVsRest::new().with_classifier_config(config);
                if let Some(raw) = param_string(params, "rawPredictionCol") {
                    est = est.with_raw_prediction_col(raw);
                }
                FittedMlModel::OneVsRest(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.StringIndexer" => {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
                let output_col = param_string(params, "outputCol").unwrap_or_else(|| "index".into());
                let mut est = StringIndexer::new(input_col, output_col)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(handle_invalid) = param_string(params, "handleInvalid") {
                    let parsed = match handle_invalid.as_str() {
                        "error" => StringIndexerHandleInvalid::Error,
                        "skip" => StringIndexerHandleInvalid::Skip,
                        "keep" => StringIndexerHandleInvalid::Keep,
                        other => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "StringIndexer handleInvalid {other:?} is not supported (error/skip/keep only)"
                            )));
                        }
                    };
                    est = est.with_handle_invalid(parsed);
                }
                if let Some(order) = param_string(params, "stringOrderType") {
                    let parsed = match order.as_str() {
                        "frequencyDesc" => StringIndexerOrder::FrequencyDesc,
                        "frequencyAsc" => StringIndexerOrder::FrequencyAsc,
                        "alphabetDesc" => StringIndexerOrder::AlphabetDesc,
                        "alphabetAsc" => StringIndexerOrder::AlphabetAsc,
                        other => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "StringIndexer stringOrderType {other:?} is not supported"
                            )));
                        }
                    };
                    est = est.with_order(parsed);
                }
                FittedMlModel::StringIndexer(est.fit(&string_values))
            }
            "org.apache.spark.ml.feature.StandardScaler" => {
                let mut est = StandardScaler::new();
                if let Some(with_mean) = param_bool(params, "withMean") {
                    est = est.with_mean(with_mean);
                }
                if let Some(with_std) = param_bool(params, "withStd") {
                    est = est.with_std(with_std);
                }
                FittedMlModel::StandardScaler(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.MaxAbsScaler" => {
                let est = MaxAbsScaler::new();
                FittedMlModel::MaxAbsScaler(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.GaussianMixture" => {
                let covariance = match param_string(params, "covarianceType").as_deref() {
                    None | Some("full") => GaussianCovariance::Full,
                    Some("diag") => GaussianCovariance::Diagonal,
                    Some(other) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "GaussianMixture covarianceType {other:?} is not supported by the native engine yet (full/diag only)"
                        )));
                    }
                };
                let mut config = GaussianMixtureConfig {
                    k: param_usize(params, "k").unwrap_or(2),
                    covariance,
                    ..GaussianMixtureConfig::default()
                };
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    config.max_iter = max_iter;
                }
                if let Some(tol) = param_f64(params, "tol") {
                    config.tol = tol;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    config.seed = seed as u64;
                }
                FittedMlModel::GaussianMixture(
                    GaussianMixture::fit(&features, config).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.BisectingKMeans" => {
                let distance_measure = match param_string(params, "distanceMeasure").as_deref() {
                    None | Some("euclidean") => BisectingDistanceMeasure::Euclidean,
                    Some("cosine") => BisectingDistanceMeasure::Cosine,
                    Some(other) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "BisectingKMeans distanceMeasure {other:?} is not supported (euclidean/cosine only)"
                        )));
                    }
                };
                let config = BisectingKMeansConfig {
                    k: param_usize(params, "k").unwrap_or(4),
                    max_iter: param_usize(params, "maxIterations").unwrap_or(20),
                    min_divisible_cluster_size: param_f64(params, "minDivisibleClusterSize")
                        .unwrap_or(1.0),
                    seed: param_i64(params, "seed").map(|s| s as u64).unwrap_or(0),
                    distance_measure,
                };
                FittedMlModel::BisectingKMeans(
                    BisectingKMeans::fit(&features, config).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.PowerIterationClustering" => {
                let mut est = PowerIterationClustering::new();
                if let Some(k) = param_usize(params, "k") {
                    est = est.with_k(k).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(init_mode) = param_string(params, "initMode") {
                    let parsed = match init_mode.as_str() {
                        "random" => PicInitMode::Random,
                        "degree" => PicInitMode::Degree,
                        other => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "PowerIterationClustering initMode {other:?} is not supported (random/degree only)"
                            )));
                        }
                    };
                    est = est.with_init_mode(parsed);
                }
                if let Some(src) = param_string(params, "srcCol") {
                    est = est.with_src_col(src);
                }
                if let Some(dst) = param_string(params, "dstCol") {
                    est = est.with_dst_col(dst);
                }
                if let Some(weight) = param_string(params, "weightCol") {
                    est = est.with_weight_col(weight);
                }
                let assignment = est
                    .assign_clusters(&pic_edges)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                FittedMlModel::PowerIterationClustering(PicFittedModel {
                    assignment,
                    src_col: param_string(params, "srcCol").unwrap_or_else(|| "src".into()),
                    dst_col: param_string(params, "dstCol").unwrap_or_else(|| "dst".into()),
                    weight_col: param_string(params, "weightCol").unwrap_or_else(|| "weight".into()),
                })
            }
            "org.apache.spark.ml.feature.CountVectorizer" => {
                let mut est = CountVectorizer::new(
                    param_string(params, "inputCol").unwrap_or_else(|| "words".into()),
                    param_string(params, "outputCol").unwrap_or_else(|| "features".into()),
                )
                .map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(vocab_size) = param_usize(params, "vocabularySize") {
                    est = est.with_vocab_size(vocab_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_df) = param_f64(params, "minDF") {
                    est = est.with_min_df(min_df).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_df) = param_f64(params, "maxDF") {
                    est = est.with_max_df(max_df).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_tf) = param_f64(params, "minTF") {
                    est = est.with_min_tf(min_tf).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(binary) = param_bool(params, "binary") {
                    est = est.with_binary(binary);
                }
                let model = match param_string_list(params, "vocabulary") {
                    Some(vocabulary) if !vocabulary.is_empty() => {
                        CountVectorizerModel::new(vocabulary)
                            .map_err(|e| sql_exec_err(e.to_string()))?
                            .with_columns(
                                param_string(params, "inputCol")
                                    .unwrap_or_else(|| "words".into()),
                                param_string(params, "outputCol")
                                    .unwrap_or_else(|| "features".into()),
                            )
                            .map_err(|e| sql_exec_err(e.to_string()))?
                    }
                    _ => est
                        .fit(&documents)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                };
                FittedMlModel::CountVectorizer(model)
            }
            "org.apache.spark.ml.feature.IDF" => {
                let mut est = IDF::new();
                if let Some(min_doc_freq) = param_usize(params, "minDocFreq") {
                    est = est
                        .with_min_doc_freq(min_doc_freq as i32)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                FittedMlModel::IDF(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.Word2Vec" => {
                let mut est = Word2Vec::new();
                if let Some(vector_size) = param_usize(params, "vectorSize") {
                    est = est.with_vector_size(vector_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(window_size) = param_usize(params, "windowSize") {
                    est = est.with_window_size(window_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_count) = param_usize(params, "minCount") {
                    est = est.with_min_count(min_count);
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_num_iterations(max_iter);
                }
                if let Some(step_size) = param_f64(params, "stepSize") {
                    est = est.with_step_size(step_size).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed as u64);
                }
                FittedMlModel::Word2Vec(
                    est.fit(&documents).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.MinMaxScaler" => {
                let feature_min = param_f64(params, "featureMin").unwrap_or(0.0);
                let feature_max = param_f64(params, "featureMax").unwrap_or(1.0);
                let est = MinMaxScaler::new(feature_min, feature_max)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                FittedMlModel::MinMaxScaler(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.PCA" => {
                let k = param_usize(params, "k").ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "PCA requires the k param".into(),
                    )
                })?;
                let mut est = PCA::new(k).map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(input_col) = param_string(params, "inputCol") {
                    est = est.with_input_col(input_col);
                }
                if let Some(output_col) = param_string(params, "outputCol") {
                    est = est.with_output_col(output_col);
                }
                FittedMlModel::PCA(
                    est.fit(&features).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.QuantileDiscretizer" => {
                let mut est = QuantileDiscretizer::new();
                if let Some(num_buckets) = param_usize(params, "numBuckets") {
                    est = est.with_num_buckets(num_buckets).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(relative_error) = param_f64(params, "relativeError") {
                    est = est.with_relative_error(relative_error).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(handle_invalid) = param_string(params, "handleInvalid") {
                    let parsed = match handle_invalid.as_str() {
                        "error" => QuantileDiscretizerHandleInvalid::Error,
                        "skip" => QuantileDiscretizerHandleInvalid::Skip,
                        "keep" => QuantileDiscretizerHandleInvalid::Keep,
                        other => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "QuantileDiscretizer handleInvalid {other:?} is not supported (error/skip/keep only)"
                            )));
                        }
                    };
                    est = est.with_handle_invalid(parsed);
                }
                FittedMlModel::QuantileDiscretizer(
                    est.fit(&quantile_values).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML estimator {other:?} is not supported by the native engine yet (LinearRegression/LogisticRegression/DecisionTreeClassifier/DecisionTreeRegressor/RandomForestClassifier/RandomForestRegressor/GBTClassifier/GBTRegressor/LinearSVC/NaiveBayes/KMeans/MultilayerPerceptronClassifier/FMClassifier/FMRegressor/ALS/LDA/OneVsRest/StringIndexer/StandardScaler/MaxAbsScaler/GaussianMixture/BisectingKMeans/PowerIterationClustering/CountVectorizer/IDF/Word2Vec/MinMaxScaler/PCA/QuantileDiscretizer only)"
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
        drop(registry);
        let mut summaries = self.ml_summaries.write().map_err(|_| {
            ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
        })?;
        for reference in refs {
            summaries.remove(&reference.id);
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
        self.ml_summaries
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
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
                if operator.name == "org.apache.spark.ml.feature.VectorAssembler" {
                    return self.ml_transform_vector_assembler(&schema, &batches, params);
                }
                if operator.name == "org.apache.spark.ml.clustering.PowerIterationClustering" {
                    return self.ml_transform_power_iteration_clustering(&schema, &batches, params);
                }
                match operator.name.as_str() {
                    "org.apache.spark.ml.feature.Tokenizer"
                    | "org.apache.spark.ml.feature.RegexTokenizer"
                    | "org.apache.spark.ml.feature.StopWordsRemover"
                    | "org.apache.spark.ml.feature.NGram"
                    | "org.apache.spark.ml.feature.HashingTF"
                    | "org.apache.spark.ml.feature.Normalizer"
                    | "org.apache.spark.ml.feature.Binarizer"
                    | "org.apache.spark.ml.feature.ElementwiseProduct"
                    | "org.apache.spark.ml.feature.DCT"
                    | "org.apache.spark.ml.feature.PolynomialExpansion"
                    | "org.apache.spark.ml.feature.VectorSlicer" => {
                        return self.ml_transform_stateless_feature(&operator.name, &schema, &batches, params);
                    }
                    _ => {}
                }
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML transformer operator {:?} is not supported by the native engine yet (fitted models via MLCommand Fit, VectorAssembler and PowerIterationClustering only)",
                    operator.name
                )));
            }
        };
        let features_index = if param_string_list(params, "featuresCols").is_some()
            || matches!(
                model,
                FittedMlModel::ALS(_) | FittedMlModel::StringIndexer(_) | FittedMlModel::PowerIterationClustering(_) | FittedMlModel::CountVectorizer(_) | FittedMlModel::Word2Vec(_) | FittedMlModel::QuantileDiscretizer(_)
            ) {
            schema.index_of(&features_col).unwrap_or(0)
        } else {
            schema.index_of(&features_col)?
        };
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
            FittedMlModel::MulticlassLogisticRegression(model) => {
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
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?);
                        raw_rows.push(model.margins(&vector).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?);
                        prob_rows.push(model.probabilities(&vector).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::DecisionTreeClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        raw_rows.push(model.predict_raw(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        prob_rows.push(model.predict_probabilities(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::RandomForestClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        raw_rows.push(model.predict_raw(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        prob_rows.push(model.predict_probabilities(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::GBTClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        raw_rows.push(model.predict_raw(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        let p = model.predict_probability(&vector).map_err(|e| sql_exec_err(e.to_string()))?;
                        prob_rows.push(vec![1.0 - p, p]);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::NaiveBayes(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        raw_rows.push(model.predict_log_scores(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        prob_rows.push(model.predict_proba(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::LinearSVC(model) => {
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        let dense = vector.to_dense();
                        let margin: f64 = model
                            .coefficients()
                            .iter()
                            .zip(&dense)
                            .map(|(w, x)| w * x)
                            .sum::<f64>()
                            + model.intercept();
                        raw_rows.push(vec![-margin, margin]);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::DecisionTreeRegressor(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::RandomForestRegressor(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::GBTRegressor(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::KMeans(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))? as f64);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::MultilayerPerceptronClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        prob_rows.push(model.predict_proba(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::FMClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = fm_input_vector(&schema, batch, row, params, features_index)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        prob_rows.push(model.predict_proba(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::FMRegressor(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = fm_input_vector(&schema, batch, row, params, features_index)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::OneVsRest(model) => {
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                        raw_rows.push(model.raw_predictions(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::ALS(model) => {
                let user_col = param_string(params, "userCol").unwrap_or_else(|| "user".into());
                let item_col = param_string(params, "itemCol").unwrap_or_else(|| "item".into());
                let cold_start_drop =
                    param_string(params, "coldStartStrategy").as_deref() == Some("drop");
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                let users = extract_labels(&schema, &batches, &user_col)?;
                let items = extract_labels(&schema, &batches, &item_col)?;
                let mut row_cursor = 0_usize;
                for batch in &batches {
                    let mut preds = Vec::new();
                    let mut kept_rows: Vec<usize> = Vec::new();
                    for row in 0..batch.num_rows() {
                        let user = users[row_cursor] as i32;
                        let item = items[row_cursor] as i32;
                        row_cursor += 1;
                        let known = model.user_factors().contains_key(&user)
                            && model.item_factors().contains_key(&item);
                        if cold_start_drop && !known {
                            continue;
                        }
                        preds.push(model.predict(user, item));
                        kept_rows.push(row);
                    }
                    let mut columns = take_rows(batch, &kept_rows)?;
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::LDA(model) => {
                let topic_col = param_string(params, "topicDistributionCol")
                    .unwrap_or_else(|| "topicDistribution".into());
                out_fields.push(Field::new(topic_col.clone(), vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(model.transform(&vector).map_err(|e| sql_exec_err(e.to_string()))?.to_dense());
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::StringIndexer(model) => {
                let input_col = model.input_col().to_string();
                let output_col = model.output_col().to_string();
                out_fields.push(Field::new(output_col.clone(), ArrowDataType::Float64, true));
                let input_index = schema.index_of(&input_col)?;
                for batch in &batches {
                    let mut preds = Vec::new();
                    let mut kept_rows: Vec<usize> = Vec::new();
                    for row in 0..batch.num_rows() {
                        let scalar = ScalarValue::try_from_array(batch.column(input_index), row)
                            .map_err(ConnectError::Sql)?;
                        let value = match scalar {
                            ScalarValue::Utf8(Some(s)) => Some(s),
                            ScalarValue::Null => None,
                            _ => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "StringIndexer input column {input_col:?} must be Utf8"
                                )))
                            }
                        };
                        let mapped = model
                            .transform(&[value])
                            .map_err(|e| sql_exec_err(e.to_string()))?;
                        if mapped.is_empty() {
                            continue;
                        }
                        preds.push(mapped[0]);
                        kept_rows.push(row);
                    }
                    let mut columns = take_rows(batch, &kept_rows)?;
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::StandardScaler(model) => {
                let output_col = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col.clone(), vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(model.transform(&vector).map_err(|e| sql_exec_err(e.to_string()))?.to_dense());
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::MaxAbsScaler(model) => {
                let output_col = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col.clone(), vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(model.transform(&vector).map_err(|e| sql_exec_err(e.to_string()))?.to_dense());
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::GaussianMixture(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
                out_fields.push(Field::new(probability_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))? as f64);
                        prob_rows.push(model.predict_probability(&vector).map_err(|e| sql_exec_err(e.to_string()))?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::BisectingKMeans(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(model.predict(&vector).map_err(|e| sql_exec_err(e.to_string()))? as f64);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::PowerIterationClustering(model) => {
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                let srcs = extract_labels(&schema, &batches, &model.src_col)?;
                let mut cursor = 0_usize;
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for _ in 0..batch.num_rows() {
                        let src = srcs[cursor].round() as i64;
                        cursor += 1;
                        preds.push(model.assignment.get(&src).copied().map(|c| c as f64).unwrap_or(-1.0));
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::CountVectorizer(model) => {
                let input_col = model.input_col().to_string();
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, vector_udt_field_type(), true));
                let lists = extract_string_list_col(&schema, &batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for list in lists.iter().skip(offset).take(batch.num_rows()) {
                        rows.push(
                            model
                                .transform(list.as_deref().unwrap_or(&[]))
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::IDF(model) => {
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(
                            model
                                .transform(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::Word2Vec(model) => {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "sentence".into());
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| "vector".into());
                out_fields.push(Field::new(output_col_name, vector_udt_field_type(), true));
                let lists = extract_string_list_col(&schema, &batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for list in lists.iter().skip(offset).take(batch.num_rows()) {
                        rows.push(model.transform(list.as_deref().unwrap_or(&[])));
                    }
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::MinMaxScaler(model) => {
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(
                            model
                                .transform(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::PCA(model) => {
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, vector_udt_field_type(), true));
                for batch in &batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        rows.push(
                            model
                                .transform(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
            FittedMlModel::QuantileDiscretizer(model) => {
                let output_col_name =
                    param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, ArrowDataType::Float64, true));
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
                let values = extract_optional_doubles(&schema, &batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in &batches {
                    let mut preds: Vec<Option<f64>> = Vec::new();
                    let mut kept_rows: Vec<usize> = Vec::new();
                    for (row, value) in values.iter().skip(offset).take(batch.num_rows()).enumerate() {
                        match model.transform(*value).map_err(|e| sql_exec_err(e.to_string()))? {
                            Some(bucket) => {
                                preds.push(Some(bucket));
                                kept_rows.push(row);
                            }
                            None => {
                                if value.is_none() {
                                    preds.push(None);
                                    kept_rows.push(row);
                                }
                                // Skip invalid: row dropped (Spark skip semantics)
                            }
                        }
                    }
                    offset += batch.num_rows();
                    let mut columns = take_rows(batch, &kept_rows)?;
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        self.sql
            .read_batches(out_schema, vec![new_batches])
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_power_iteration_clustering(
        &self,
        schema: &Arc<Schema>,
        batches: &[RecordBatch],
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        // Spark semantics: PIC is a Transformer — clustering is computed
        // from the input edges on every transform call.
        let edges = extract_pic_edges(schema, batches, params)?;
        let mut est = PowerIterationClustering::new();
        if let Some(k) = param_usize(params, "k") {
            est = est.with_k(k).map_err(|e| sql_exec_err(e.to_string()))?;
        }
        if let Some(max_iter) = param_usize(params, "maxIter") {
            est = est.with_max_iter(max_iter);
        }
        if let Some(init_mode) = param_string(params, "initMode") {
            let parsed = match init_mode.as_str() {
                "random" => PicInitMode::Random,
                "degree" => PicInitMode::Degree,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "PowerIterationClustering initMode {other:?} is not supported (random/degree only)"
                    )));
                }
            };
            est = est.with_init_mode(parsed);
        }
        if let Some(src) = param_string(params, "srcCol") {
            est = est.with_src_col(src);
        }
        if let Some(dst) = param_string(params, "dstCol") {
            est = est.with_dst_col(dst);
        }
        if let Some(weight) = param_string(params, "weightCol") {
            est = est.with_weight_col(weight);
        }
        let assignment = est
            .assign_clusters(&edges)
            .map_err(|e| sql_exec_err(e.to_string()))?;
        let prediction_col =
            param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
        let src_col = param_string(params, "srcCol").unwrap_or_else(|| "src".into());
        let srcs = extract_labels(schema, batches, &src_col)?;
        let mut out_fields: Vec<Field> =
            schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        out_fields.push(Field::new(prediction_col, ArrowDataType::Float64, true));
        let mut new_batches = Vec::with_capacity(batches.len());
        let mut cursor = 0_usize;
        for batch in batches {
            let mut preds = Vec::with_capacity(batch.num_rows());
            for _ in 0..batch.num_rows() {
                let src = srcs[cursor].round() as i64;
                cursor += 1;
                preds.push(assignment.get(&src).copied().map(|c| c as f64).unwrap_or(-1.0));
            }
            let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
            columns.push(Arc::new(Float64Array::from(preds)));
            new_batches.push(RecordBatch::try_new(
                Arc::new(Schema::new(out_fields.clone())),
                columns,
            )?);
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        self.sql
            .read_batches(out_schema, vec![new_batches])
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_stateless_feature(
        &self,
        operator_name: &str,
        schema: &Arc<Schema>,
        batches: &[RecordBatch],
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        // (input_col, output_col, output_is_vector)
        let (input_col, output_col, kind): (String, String, &str) = match operator_name {
            "org.apache.spark.ml.feature.Tokenizer" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "words".into()),
                "tokenizer",
            ),
            "org.apache.spark.ml.feature.RegexTokenizer" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "words".into()),
                "regex_tokenizer",
            ),
            "org.apache.spark.ml.feature.StopWordsRemover" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "filtered".into()),
                "stop_words",
            ),
            "org.apache.spark.ml.feature.NGram" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "ngrams".into()),
                "ngram",
            ),
            "org.apache.spark.ml.feature.HashingTF" => (
                param_string(params, "inputCol").unwrap_or_else(|| "words".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "featuresTF".into()),
                "hashing_tf",
            ),
            "org.apache.spark.ml.feature.Normalizer" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "output".into()),
                "normalizer",
            ),
            "org.apache.spark.ml.feature.Binarizer" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "output".into()),
                "binarizer",
            ),
            "org.apache.spark.ml.feature.ElementwiseProduct" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "output".into()),
                "elementwise_product",
            ),
            "org.apache.spark.ml.feature.DCT" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "output".into()),
                "dct",
            ),
            "org.apache.spark.ml.feature.PolynomialExpansion" => (
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "output".into()),
                "polynomial_expansion",
            ),
            "org.apache.spark.ml.feature.VectorSlicer" => (
                param_string(params, "inputCol").unwrap_or_else(|| "feature".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "slicedFeatures".into()),
                "vector_slicer",
            ),
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "stateless feature transformer {other:?} is not supported by the native engine yet"
                )));
            }
        };
        let mut out_fields: Vec<Field> =
            schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let is_list_output = matches!(
            kind,
            "tokenizer" | "regex_tokenizer" | "stop_words" | "ngram"
        );
        let is_scalar_output = kind == "binarizer"
            && matches!(
                schema
                    .field_with_name(&input_col)
                    .map(|f| f.data_type())
                    .unwrap_or(&ArrowDataType::Float64),
                ArrowDataType::Float64
                    | ArrowDataType::Float32
                    | ArrowDataType::Int64
                    | ArrowDataType::Int32
            );
        if is_list_output {
            out_fields.push(Field::new(
                output_col.clone(),
                ArrowDataType::List(Arc::new(Field::new(
                    "element",
                    ArrowDataType::Utf8,
                    true,
                ))),
                true,
            ));
        } else if is_scalar_output {
            out_fields.push(Field::new(output_col.clone(), ArrowDataType::Float64, true));
        } else {
            out_fields.push(Field::new(output_col.clone(), vector_udt_field_type(), true));
        }
        let mut new_batches = Vec::with_capacity(batches.len());
        match kind {
            "tokenizer" | "regex_tokenizer" => {
                let texts = extract_string_col(schema, batches, &input_col)?;
                let mut rows: Vec<Option<Vec<String>>> = Vec::with_capacity(texts.len());
                if kind == "tokenizer" {
                    let tokenizer = Tokenizer::new();
                    for text in &texts {
                        rows.push(text.as_ref().map(|t| tokenizer.transform(t)));
                    }
                } else {
                    let mut tokenizer = RegexTokenizer::new();
                    if let Some(pattern) = param_string(params, "pattern") {
                        tokenizer = tokenizer.with_pattern(pattern);
                    }
                    if let Some(gaps) = param_bool(params, "gaps") {
                        tokenizer = tokenizer.with_gaps(gaps);
                    }
                    if let Some(min_len) = param_usize(params, "minTokenLength") {
                        tokenizer = tokenizer
                            .with_min_token_length(i32::try_from(min_len).unwrap_or(i32::MAX))
                            .map_err(|e| sql_exec_err(e.to_string()))?;
                    }
                    if let Some(lower) = param_bool(params, "toLowercase") {
                        tokenizer = tokenizer.with_to_lowercase(lower);
                    }
                    for text in &texts {
                        match text {
                            None => rows.push(None),
                            Some(t) => rows.push(Some(
                                tokenizer
                                    .transform(t)
                                    .map_err(|e| sql_exec_err(e.to_string()))?,
                            )),
                        }
                    }
                }
                let mut rebuilt = Vec::new();
                let mut offset = 0_usize;
                for batch in batches {
                    let slice_rows = &rows[offset..offset + batch.num_rows()];
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(string_list_array(slice_rows));
                    rebuilt.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
                new_batches = rebuilt;
            }
            "stop_words" | "ngram" => {
                let lists = extract_string_list_col(schema, batches, &input_col)?;
                let mut rows: Vec<Option<Vec<String>>> = Vec::with_capacity(lists.len());
                if kind == "stop_words" {
                    let mut remover = StopWordsRemover::new();
                    if let Some(words) = param_string_list(params, "stopWords") {
                        remover = remover.with_stop_words(words);
                    }
                    if let Some(case_sensitive) = param_bool(params, "caseSensitive") {
                        remover = remover.with_case_sensitive(case_sensitive);
                    }
                    for list in &lists {
                        match list {
                            None => rows.push(None),
                            Some(terms) => {
                                let as_options: Vec<Option<String>> =
                                    terms.iter().map(|t| Some(t.clone())).collect();
                                rows.push(remover.transform(Some(&as_options)).map(|v| v.into_iter().filter_map(|o| o).collect()));
                            }
                        }
                    }
                } else {
                    let mut ngram = NGram::new();
                    if let Some(n) = param_usize(params, "n") {
                        ngram = ngram.with_n(n).map_err(|e| sql_exec_err(e.to_string()))?;
                    }
                    for list in &lists {
                        let as_options: Option<Vec<Option<String>>> =
                            list.as_ref().map(|values| {
                                values.iter().map(|v| Some(v.clone())).collect()
                            });
                        rows.push(ngram.transform_nullable(as_options.as_deref()));
                    }
                }
                let mut offset = 0_usize;
                for batch in batches {
                    let slice_rows = &rows[offset..offset + batch.num_rows()];
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(string_list_array(slice_rows));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            "hashing_tf" => {
                let mut hasher = HashingTF::new();
                if let Some(num_features) = param_usize(params, "numFeatures") {
                    hasher = hasher
                        .with_num_features(num_features)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(binary) = param_bool(params, "binary") {
                    hasher = hasher.with_binary(binary);
                }
                let lists = extract_string_list_col(schema, batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in batches {
                    let mut rows = Vec::with_capacity(batch.num_rows());
                    for list in lists.iter().skip(offset).take(batch.num_rows()) {
                        let terms: Vec<engine_ml::HashingTerm<'_>> = list
                            .as_deref()
                            .unwrap_or(&[])
                            .iter()
                            .map(|t| engine_ml::HashingTerm::String(t.as_str()))
                            .collect();
                        rows.push(
                            hasher
                                .transform(&terms)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            "binarizer" if is_scalar_output => {
                let threshold = param_f64(params, "threshold").unwrap_or(0.0);
                let binarizer = Binarizer::new().with_threshold(threshold);
                let values = extract_labels(schema, batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in batches {
                    let slice = &values[offset..offset + batch.num_rows()];
                    offset += batch.num_rows();
                    let preds: Vec<f64> = slice.iter().map(|v| binarizer.transform_scalar(*v)).collect();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            _ => {
                let features = extract_features(schema, batches, &input_col)?;
                let mut offset = 0_usize;
                let mut rows: Vec<Vec<f64>> = Vec::with_capacity(features.len());
                for vector in &features {
                    let transformed: MlVector = match kind {
                        "normalizer" => {
                            let mut normalizer = Normalizer::new();
                            if let Some(p) = param_f64(params, "p") {
                                normalizer = normalizer
                                    .with_p(p)
                                    .map_err(|e| sql_exec_err(e.to_string()))?;
                            }
                            normalizer
                                .transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        "binarizer" => {
                            let threshold = param_f64(params, "threshold").unwrap_or(0.0);
                            Binarizer::new()
                                .with_threshold(threshold)
                                .transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        "elementwise_product" => {
                            let scaling = param_double_list(params, "scalingVec").ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "ElementwiseProduct requires the scalingVec param".into(),
                                )
                            })?;
                            ElementwiseProduct::new()
                                .with_scaling_vec(MlVector::Dense(scaling))
                                .transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        "dct" => {
                            let mut dct = DCT::new();
                            if let Some(inverse) = param_bool(params, "inverse") {
                                dct = dct.with_inverse(inverse);
                            }
                            dct.transform(vector).map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        "polynomial_expansion" => {
                            let mut expansion = PolynomialExpansion::new();
                            if let Some(degree) = param_usize(params, "degree") {
                                expansion = expansion
                                    .with_degree(degree)
                                    .map_err(|e| sql_exec_err(e.to_string()))?;
                            }
                            expansion
                                .transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        "vector_slicer" => {
                            let indices = param_int_list(params, "indices").ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "VectorSlicer requires the indices param (names require VectorUDT attribute metadata)"
                                        .into(),
                                )
                            })?;
                            let indices: Vec<i32> = indices
                                .into_iter()
                                .map(|v| v as i32)
                                .collect();
                            VectorSlicer::new(indices, Vec::new())
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                        }
                        _ => unreachable!(),
                    };
                    rows.push(transformed.to_dense());
                }
                for batch in batches {
                    let slice = &rows[offset..offset + batch.num_rows()];
                    offset += batch.num_rows();
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(slice));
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

    fn ml_transform_vector_assembler(
        &self,
        schema: &Arc<Schema>,
        batches: &[RecordBatch],
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_cols = param_string_list(params, "inputCols").ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "VectorAssembler requires the inputCols param".into(),
            )
        })?;
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "assembledFeatures".into());
        let mut out_fields: Vec<Field> =
            schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        out_fields.push(Field::new(output_col, vector_udt_field_type(), true));
        let mut new_batches = Vec::with_capacity(batches.len());
        for batch in batches {
            let mut rows = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                let mut dense = Vec::new();
                for col in &input_cols {
                    let index = schema.index_of(col)?;
                    let array = batch.column(index);
                    match array.data_type() {
                        ArrowDataType::Float64
                        | ArrowDataType::Float32
                        | ArrowDataType::Int32
                        | ArrowDataType::Int64
                        | ArrowDataType::Int16
                        | ArrowDataType::Int8 => {
                            let scalar =
                                ScalarValue::try_from_array(array, row).map_err(ConnectError::Sql)?;
                            let value = match scalar {
                                ScalarValue::Float64(Some(v)) => v,
                                ScalarValue::Float32(Some(v)) => f64::from(v),
                                ScalarValue::Int32(Some(v)) => f64::from(v),
                                ScalarValue::Int64(Some(v)) => v as f64,
                                ScalarValue::Int16(Some(v)) => f64::from(v),
                                ScalarValue::Int8(Some(v)) => f64::from(v),
                                _ => 0.0,
                            };
                            dense.push(value);
                        }
                        _ => {
                            dense.extend(arrow_row_to_ml_vector(array, row)?.to_dense());
                        }
                    }
                }
                rows.push(dense);
            }
            let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
            columns.push(dense_vector_udt_array(&rows));
            new_batches.push(RecordBatch::try_new(
                Arc::new(Schema::new(out_fields.clone())),
                columns,
            )?);
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        self.sql
            .read_batches(out_schema, vec![new_batches])
            .map_err(ConnectError::Sql)
    }

    fn ml_get_model(&self, id: &str) -> Result<FittedMlModel, ConnectError> {
        let registry = self.ml_models.read().map_err(|_| {
            ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
        })?;
        registry.get(id).cloned().ok_or_else(|| {
            ConnectError::UnsupportedPlan(format!("unknown ML model object id {id:?}"))
        })
    }

    pub(crate) async fn execute_ml_command(
        &self,
        cmd: &proto::MlCommand,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        match &cmd.command {
            Some(proto::ml_command::Command::Fit(fit)) => self.execute_ml_fit(fit).await,
            Some(proto::ml_command::Command::Write(write)) => self.ml_write(write),
            Some(proto::ml_command::Command::Read(read)) => self.ml_read(read),
            Some(proto::ml_command::Command::Evaluate(evaluate)) => {
                self.ml_evaluate(evaluate).await
            }
            Some(proto::ml_command::Command::CreateSummary(create)) => {
                self.ml_create_summary(create).await
            }
            Some(proto::ml_command::Command::GetModelSize(get_size)) => {
                let model = self.ml_get_model(&get_size.model_ref.as_ref().map(|r| r.id.clone()).unwrap_or_default())?;
                Ok(param_result(ScalarValue::Int64(Some(ml_model_size_bytes(&model) as i64)))?)
            }
            Some(proto::ml_command::Command::GetCacheInfo(_)) => {
                let models = self.ml_models.read().map_err(|_| {
                    ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
                })?;
                let summaries = self.ml_summaries.read().map_err(|_| {
                    ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
                })?;
                let info = serde_json::json!({
                    "models": models.iter().map(|(id, m)| (id.clone(), serde_json::Value::String(ml_model_class_name(m)))).collect::<serde_json::Map<String, serde_json::Value>>(),
                    "summaries": summaries.keys().cloned().collect::<Vec<_>>(),
                });
                Ok(param_result(ScalarValue::Utf8(Some(info.to_string())))?)
            }
            Some(proto::ml_command::Command::Fetch(fetch)) => self.ml_fetch(fetch),
            Some(proto::ml_command::Command::Delete(delete)) => {
                self.ml_delete(&delete.obj_refs)?;
                Ok(proto::MlCommandResult { result_type: None })
            }
            Some(proto::ml_command::Command::CleanCache(_)) => {
                self.ml_clean_cache()?;
                Ok(proto::MlCommandResult { result_type: None })
            }
            _ => Err(ConnectError::UnsupportedPlan(
                "unknown ML command variant".into(),
            )),
        }
    }

    fn ml_write(&self, write: &proto::ml_command::Write) -> Result<proto::MlCommandResult, ConnectError> {
        let path = std::path::Path::new(&write.path);
        let overwrite = write.should_overwrite.unwrap_or(false);
        if path.exists() && !overwrite {
            return Err(ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                format!("path {} already exists and should_overwrite is false", write.path),
            )));
        }
        if overwrite && path.exists() {
            std::fs::remove_dir_all(path).map_err(|e| {
                ConnectError::Sql(datafusion::common::DataFusionError::Execution(format!(
                    "failed to remove existing path {}: {e}",
                    write.path
                )))
            })?;
        }
        let exec_err = |e: String| {
            ConnectError::Sql(datafusion::common::DataFusionError::Execution(e))
        };
        match write.r#type.as_ref() {
            Some(proto::ml_command::write::Type::ObjRef(reference)) => {
                let model = self.ml_get_model(&reference.id)?;
                match &model {
                    FittedMlModel::LinearRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::LogisticRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::MulticlassLogisticRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::DecisionTreeClassifier(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::DecisionTreeRegressor(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::RandomForestClassifier(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::RandomForestRegressor(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::GBTClassifier(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::GBTRegressor(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::LinearSVC(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::NaiveBayes(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::KMeans(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::MultilayerPerceptronClassifier(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::FMClassifier(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::FMRegressor(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::ALS(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::LDA(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::OneVsRest(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::StringIndexer(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::StandardScaler(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::MaxAbsScaler(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::CountVectorizer(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::IDF(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::Word2Vec(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::MinMaxScaler(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::PCA(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::QuantileDiscretizer(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::GaussianMixture(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::BisectingKMeans(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::PowerIterationClustering(model) => {
                        // Spark has no PICModel (PIC is a Transformer);
                        // this persists our Fit-produced assignment in a
                        // simple metadata+JSON layout for engine roundtrip.
                        let uid = format!(
                            "PowerIterationClustering_{}",
                            uuid::Uuid::new_v4().simple().to_string().chars().take(12).collect::<String>()
                        );
                        let mut param_map = serde_json::Map::new();
                        param_map.insert("srcCol".to_string(), serde_json::Value::String(model.src_col.clone()));
                        param_map.insert("dstCol".to_string(), serde_json::Value::String(model.dst_col.clone()));
                        param_map.insert("weightCol".to_string(), serde_json::Value::String(model.weight_col.clone()));
                        engine_ml::spark_write_estimator_metadata(
                            path,
                            "org.apache.spark.ml.clustering.PowerIterationClusteringModel",
                            &uid,
                            param_map,
                            serde_json::Map::new(),
                        )
                        .map_err(|e| exec_err(e))?;
                        let data_dir = path.join("data");
                        std::fs::create_dir_all(&data_dir).map_err(|e| {
                            exec_err(format!("create PIC data dir: {e}"))
                        })?;
                        let assignment: serde_json::Map<String, serde_json::Value> = model
                            .assignment
                            .iter()
                            .map(|(vertex, cluster)| {
                                (vertex.to_string(), serde_json::Value::Number((*cluster as u64).into()))
                            })
                            .collect();
                        std::fs::write(
                            data_dir.join("assignment.json"),
                            serde_json::Value::Object(assignment).to_string(),
                        )
                        .map_err(|e| exec_err(format!("write PIC assignment: {e}")))?;
                    }
                }
                Ok(proto::MlCommandResult { result_type: None })
            }
            Some(proto::ml_command::write::Type::Operator(operator)) => {
                let (param_map, default_map) = ml_operator_write_maps(operator, write.params.as_ref());
                let uid = if operator.uid.is_empty() {
                    uuid::Uuid::new_v4().to_string()
                } else {
                    operator.uid.clone()
                };
                engine_ml::spark_write_estimator_metadata(path, &operator.name, &uid, param_map, default_map)
                    .map_err(exec_err)?;
                Ok(proto::MlCommandResult { result_type: None })
            }
            None => Err(ConnectError::UnsupportedPlan(
                "ML Write has no operator or object reference".into(),
            )),
        }
    }

    fn ml_read(&self, read: &proto::ml_command::Read) -> Result<proto::MlCommandResult, ConnectError> {
        let path = std::path::Path::new(&read.path);
        let operator = read.operator.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML Read has no operator".into())
        })?;
        let (model, uid, params) = match operator.name.as_str() {
            "org.apache.spark.ml.regression.LinearRegressionModel" => {
                let model = LinearRegressionModel::load(path).map_err(|e| {
                    ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                        e.to_string(),
                    ))
                })?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::LinearRegression(model), uid, params)
            }
            "org.apache.spark.ml.classification.LogisticRegressionModel" => {
                match LogisticRegressionModel::load(path) {
                    Ok(model) => {
                        let uid = model.uid().to_string();
                        let params = model_params_proto(
                            model.features_col(),
                            model.label_col(),
                            model.prediction_col(),
                            if model.threshold() != 0.5 {
                                Some(model.threshold())
                            } else {
                                None
                            },
                        );
                        (FittedMlModel::LogisticRegression(model), uid, params)
                    }
                    Err(binary_err) => match MulticlassLogisticRegressionModel::load(path) {
                        Ok(model) => {
                            let uid = model.uid().to_string();
                            let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                            (FittedMlModel::MulticlassLogisticRegression(model), uid, params)
                        }
                        Err(_) => {
                            return Err(ConnectError::Sql(
                                datafusion::common::DataFusionError::Execution(
                                    binary_err.to_string(),
                                ),
                            ));
                        }
                    },
                }
            }
            "org.apache.spark.ml.classification.DecisionTreeClassificationModel" => {
                let model = DecisionTreeClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::DecisionTreeClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.DecisionTreeRegressionModel" => {
                let model = DecisionTreeRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::DecisionTreeRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.RandomForestClassificationModel" => {
                let model = RandomForestClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::RandomForestClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.RandomForestRegressionModel" => {
                let model = RandomForestRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::RandomForestRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.GBTClassificationModel" => {
                let model = GBTClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::GBTClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.GBTRegressionModel" => {
                let model = GBTRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::GBTRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.LinearSVCModel" => {
                let model = LinearSVCModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::LinearSVC(model), uid, params)
            }
            "org.apache.spark.ml.classification.NaiveBayesModel" => {
                let model = NaiveBayesModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::NaiveBayes(model), uid, params)
            }
            "org.apache.spark.ml.clustering.KMeansModel" => {
                let model = KMeansModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(model.features_col().to_string()))) {
                    params_map.insert("featuresCol".to_string(), lit);
                }
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(model.prediction_col().to_string()))) {
                    params_map.insert("predictionCol".to_string(), lit);
                }
                (FittedMlModel::KMeans(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel" => {
                let model = MultilayerPerceptronClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::MultilayerPerceptronClassifier(model), uid, params)
            }
            "org.apache.spark.ml.classification.FMClassificationModel" => {
                let model = FMClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::FMClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.FMRegressionModel" => {
                let model = FMRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto("features", "label", "prediction", None);
                (FittedMlModel::FMRegressor(model), uid, params)
            }
            "org.apache.spark.ml.recommendation.ALSModel" => {
                let model = ALSModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("userCol", model.user_col().to_string()),
                    ("itemCol", model.item_col().to_string()),
                    ("predictionCol", model.prediction_col().to_string()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::ALS(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.clustering.LDAModel" => {
                let model = LocalLDAModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("featuresCol", model.features_col().to_string()),
                    ("topicDistributionCol", model.topic_distribution_col().to_string()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::LDA(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.classification.OneVsRestModel" => {
                let model = OneVsRestModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::OneVsRest(model), uid, params)
            }
            "org.apache.spark.ml.feature.StringIndexerModel" => {
                let model = StringIndexerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("inputCol", model.input_col().to_string()),
                    ("outputCol", model.output_col().to_string()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::StringIndexer(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.feature.StandardScalerModel" => {
                let model = FittedStandardScaler::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("inputCol", model.input_col().to_string()),
                    ("outputCol", model.output_col().to_string()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::StandardScaler(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.feature.MaxAbsScalerModel" => {
                let model = MaxAbsScalerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("inputCol", model.input_col().to_string()),
                    ("outputCol", model.output_col().to_string()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::MaxAbsScaler(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.clustering.GaussianMixtureModel" => {
                let model = GaussianMixtureModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), "label", model.prediction_col(), None);
                (FittedMlModel::GaussianMixture(model), uid, params)
            }
            "org.apache.spark.ml.clustering.BisectingKMeansModel" => {
                let model = BisectingKMeansModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), "label", model.prediction_col(), None);
                (FittedMlModel::BisectingKMeans(model), uid, params)
            }
            "org.apache.spark.ml.clustering.PowerIterationClusteringModel" => {
                let (uid, params) = engine_ml::spark_read_estimator_metadata(
                    path,
                    "org.apache.spark.ml.clustering.PowerIterationClusteringModel",
                )
                .map_err(|e| sql_exec_err(e))?;
                let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
                let src_col = text("srcCol").unwrap_or_else(|| "src".into());
                let dst_col = text("dstCol").unwrap_or_else(|| "dst".into());
                let weight_col = text("weightCol").unwrap_or_else(|| "weight".into());
                let assignment_text =
                    std::fs::read_to_string(path.join("data").join("assignment.json")).map_err(|e| {
                        sql_exec_err(format!("read PIC assignment: {e}"))
                    })?;
                let assignment_json: serde_json::Value =
                    serde_json::from_str(&assignment_text).map_err(|e| sql_exec_err(e.to_string()))?;
                let mut assignment = std::collections::BTreeMap::new();
                if let Some(object) = assignment_json.as_object() {
                    for (vertex, cluster) in object {
                        if let (Ok(vertex), Some(cluster)) =
                            (vertex.parse::<i64>(), cluster.as_u64())
                        {
                            assignment.insert(vertex, cluster as usize);
                        }
                    }
                }
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("srcCol", src_col.clone()),
                    ("dstCol", dst_col.clone()),
                    ("weightCol", weight_col.clone()),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                let model = PicFittedModel {
                    assignment,
                    src_col,
                    dst_col,
                    weight_col,
                };
                (
                    FittedMlModel::PowerIterationClustering(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.clustering.PowerIterationClustering" => {
                // Transformer read path (Spark PIC is a Transformer):
                // metadata-only load, params returned for transform calls.
                let (uid, params) = engine_ml::spark_read_estimator_metadata(
                    path,
                    "org.apache.spark.ml.clustering.PowerIterationClustering",
                )
                .map_err(|e| sql_exec_err(e))?;
                let mut ml_params_map = std::collections::HashMap::new();
                for (key, value) in &params {
                    let scalar = match value {
                        serde_json::Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
                        serde_json::Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
                        serde_json::Value::Number(n) => {
                            if let Some(i) = n.as_i64() {
                                ScalarValue::Int64(Some(i))
                            } else if let Some(f) = n.as_f64() {
                                ScalarValue::Float64(Some(f))
                            } else {
                                continue;
                            }
                        }
                        _ => continue,
                    };
                    if let Ok(lit) = scalar_to_connect_literal(scalar) {
                        ml_params_map.insert(key.clone(), lit);
                    }
                }
                let object_id = uuid::Uuid::new_v4().to_string();
                return Ok(proto::MlCommandResult {
                    result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                        proto::ml_command_result::MlOperatorInfo {
                            uid: Some(uid),
                            params: Some(proto::MlParams { params: ml_params_map }),
                            warning_message: None,
                            r#type: Some(proto::ml_command_result::ml_operator_info::Type::Name(
                                operator.name.clone(),
                            )),
                        },
                    )),
                });
            }
            "org.apache.spark.ml.feature.CountVectorizerModel" => {
                let model = CountVectorizerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::CountVectorizer(model), uid, params)
            }
            "org.apache.spark.ml.feature.IDFModel" => {
                let model = IDFModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::IDF(model), uid, params)
            }
            "org.apache.spark.ml.feature.Word2VecModel" => {
                let model = Word2VecModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::Word2Vec(model), uid, params)
            }
            "org.apache.spark.ml.feature.MinMaxScalerModel" => {
                let model = FittedMinMaxScaler::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::MinMaxScaler(model), uid, params)
            }
            "org.apache.spark.ml.feature.PCAModel" => {
                let model = PCAModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::PCA(model), uid, params)
            }
            "org.apache.spark.ml.feature.QuantileDiscretizerModel" => {
                let model = QuantileDiscretizerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.input_col(), "label", model.output_col(), None);
                (FittedMlModel::QuantileDiscretizer(model), uid, params)
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML Read for model {other:?} is not supported by the native engine yet (LinearRegressionModel/LogisticRegressionModel/DecisionTreeClassificationModel/DecisionTreeRegressionModel/RandomForestClassificationModel/RandomForestRegressionModel/GBTClassificationModel/GBTRegressionModel/LinearSVCModel/NaiveBayesModel/KMeansModel/MultilayerPerceptronClassificationModel/FMClassificationModel/FMRegressionModel/ALSModel/LDAModel/OneVsRestModel/StringIndexerModel/StandardScalerModel/MaxAbsScalerModel/GaussianMixtureModel/BisectingKMeansModel/CountVectorizerModel/IDFModel/Word2VecModel/MinMaxScalerModel/PCAModel/QuantileDiscretizerModel only)"
                )));
            }
        };
        let object_id = uuid::Uuid::new_v4().to_string();
        self.ml_models
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into()))?
            .insert(object_id.clone(), model);
        Ok(proto::MlCommandResult {
            result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                proto::ml_command_result::MlOperatorInfo {
                    uid: Some(uid),
                    params: Some(params),
                    warning_message: None,
                    r#type: Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(
                        proto::ObjectRef { id: object_id },
                    )),
                },
            )),
        })
    }

    async fn ml_evaluate(
        &self,
        evaluate: &proto::ml_command::Evaluate,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let evaluator = evaluate.evaluator.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML Evaluate has no evaluator".into())
        })?;
        let dataset = evaluate.dataset.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML Evaluate has no dataset".into())
        })?;
        let params = evaluate.params.as_ref();
        let query = self.plan_relation(dataset).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let label_col = param_string(params, "labelCol").unwrap_or_else(|| "label".into());
        let metric_name = param_string(params, "metricName");
        let value = match evaluator.name.as_str() {
            "org.apache.spark.ml.evaluation.BinaryClassificationEvaluator" => {
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                let score_col = if schema.index_of(&raw_col).is_ok() {
                    raw_col
                } else {
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into())
                };
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let scores = extract_scores(&schema, &batches, &score_col)?;
                let pairs: Vec<(f64, f64)> = scores.into_iter().zip(labels).collect();
                let metrics = engine_ml::RddBinaryClassificationMetrics::new(&pairs);
                match metric_name.as_deref().unwrap_or("areaUnderROC") {
                    "areaUnderROC" => metrics.area_under_roc(),
                    "areaUnderPR" => metrics.area_under_pr(),
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "BinaryClassificationEvaluator metric {other:?} is not supported (areaUnderROC/areaUnderPR only)"
                        )));
                    }
                }
            }
            "org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let predictions = extract_labels(&schema, &batches, &prediction_col)?;
                multiclass_metric(&labels, &predictions, metric_name.as_deref().unwrap_or("accuracy"))?
            }
            "org.apache.spark.ml.evaluation.RegressionEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let predictions = extract_labels(&schema, &batches, &prediction_col)?;
                regression_metric(&labels, &predictions, metric_name.as_deref().unwrap_or("rmse"))?
            }
            "org.apache.spark.ml.evaluation.MultilabelClassificationEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let labels = extract_features(&schema, &batches, &label_col)?;
                let predictions = extract_features(&schema, &batches, &prediction_col)?;
                multilabel_metric(&labels, &predictions, metric_name.as_deref().unwrap_or("f1"))?
            }
            "org.apache.spark.ml.evaluation.RankingEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let k = param_usize(params, "k").unwrap_or(20);
                let labels = extract_features(&schema, &batches, &label_col)?;
                let predictions = extract_features(&schema, &batches, &prediction_col)?;
                ranking_metric(&labels, &predictions, metric_name.as_deref().unwrap_or("ndcg"), k)?
            }
            "org.apache.spark.ml.evaluation.ClusteringEvaluator" => {
                let features_col =
                    param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let features = extract_features(&schema, &batches, &features_col)?;
                let clusters = extract_labels(&schema, &batches, &prediction_col)?;
                clustering_metric(
                    &features,
                    &clusters,
                    metric_name.as_deref().unwrap_or("squaredEuclidean"),
                )?
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML evaluator {other:?} is not supported by the native engine yet (BinaryClassificationEvaluator/MulticlassClassificationEvaluator/RegressionEvaluator/MultilabelClassificationEvaluator/RankingEvaluator/ClusteringEvaluator only)"
                )));
            }
        };
        Ok(param_result(ScalarValue::Float64(Some(value)))?)
    }

    async fn ml_create_summary(
        &self,
        create: &proto::ml_command::CreateSummary,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let model_ref = create.model_ref.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML CreateSummary has no model reference".into())
        })?;
        let model = self.ml_get_model(&model_ref.id)?;
        match &model {
            FittedMlModel::LDA(_)
            | FittedMlModel::StringIndexer(_)
            | FittedMlModel::StandardScaler(_)
            | FittedMlModel::MaxAbsScaler(_)
            | FittedMlModel::GaussianMixture(_)
            | FittedMlModel::BisectingKMeans(_)
            | FittedMlModel::PowerIterationClustering(_)
            | FittedMlModel::CountVectorizer(_)
            | FittedMlModel::IDF(_)
            | FittedMlModel::Word2Vec(_)
            | FittedMlModel::MinMaxScaler(_)
            | FittedMlModel::PCA(_)
            | FittedMlModel::QuantileDiscretizer(_) => {
                return Err(ConnectError::UnsupportedPlan(
                    "ML CreateSummary is not supported for this model kind by the native engine yet (classification/regression summaries only)"
                        .into(),
                ));
            }
            _ => {}
        }
        if let FittedMlModel::ALS(als_model) = &model {
            let dataset = create.dataset.as_ref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("ML CreateSummary has no dataset".into())
            })?;
            return self.ml_create_als_summary(als_model, dataset).await;
        }
        let dataset = create.dataset.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML CreateSummary has no dataset".into())
        })?;
        let query = self.plan_relation(dataset).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let (features_col, label_col) = match &model {
            FittedMlModel::LinearRegression(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::LogisticRegression(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::MulticlassLogisticRegression(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::DecisionTreeClassifier(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::DecisionTreeRegressor(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::RandomForestClassifier(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::RandomForestRegressor(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::GBTClassifier(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::GBTRegressor(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::LinearSVC(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::NaiveBayes(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::KMeans(m) => (m.features_col().to_string(), m.prediction_col().to_string()),
            FittedMlModel::MultilayerPerceptronClassifier(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::FMClassifier(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::FMRegressor(_) => ("features".to_string(), "label".to_string()),
            FittedMlModel::OneVsRest(m) => (m.features_col().to_string(), m.label_col().to_string()),
            FittedMlModel::ALS(_)
            | FittedMlModel::LDA(_)
            | FittedMlModel::StringIndexer(_)
            | FittedMlModel::StandardScaler(_)
            | FittedMlModel::MaxAbsScaler(_)
            | FittedMlModel::GaussianMixture(_)
            | FittedMlModel::BisectingKMeans(_)
            | FittedMlModel::PowerIterationClustering(_)
            | FittedMlModel::CountVectorizer(_)
            | FittedMlModel::IDF(_)
            | FittedMlModel::Word2Vec(_)
            | FittedMlModel::MinMaxScaler(_)
            | FittedMlModel::PCA(_)
            | FittedMlModel::QuantileDiscretizer(_) => unreachable!(),
        };
        let features = extract_features(&schema, &batches, &features_col)?;
        let labels = extract_labels(&schema, &batches, &label_col)?;
        let mut predictions = Vec::with_capacity(features.len());
        let mut log_loss_sum = 0.0_f64;
        let mut has_log_loss = true;
        for (vector, label) in features.iter().zip(&labels) {
            let exec_err = |e: String| {
                ConnectError::Sql(datafusion::common::DataFusionError::Execution(e))
            };
            match &model {
                FittedMlModel::LinearRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::LogisticRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let p1 = m.predict_probability(vector).map_err(|e| exec_err(e.to_string()))?;
                    let p_true = if *label == 1.0 { p1 } else { 1.0 - p1 };
                    log_loss_sum += -p_true.clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::MulticlassLogisticRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.probabilities(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m
                        .classes()
                        .iter()
                        .position(|c| c == label)
                        .unwrap_or(0);
                    log_loss_sum += -probs[class_index].clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::DecisionTreeClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.predict_probabilities(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m.class_labels().iter().position(|c| c == label).unwrap_or(0);
                    log_loss_sum += -probs.get(class_index).copied().unwrap_or(0.0).clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::RandomForestClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.predict_probabilities(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m.class_labels().iter().position(|c| c == label).unwrap_or(0);
                    log_loss_sum += -probs.get(class_index).copied().unwrap_or(0.0).clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::GBTClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let p1 = m.predict_probability(vector).map_err(|e| exec_err(e.to_string()))?;
                    let p_true = if *label == 1.0 { p1 } else { 1.0 - p1 };
                    log_loss_sum += -p_true.clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::NaiveBayes(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.predict_proba(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m.class_labels().iter().position(|c| c == label).unwrap_or(0);
                    log_loss_sum += -probs.get(class_index).copied().unwrap_or(0.0).clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::DecisionTreeRegressor(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::RandomForestRegressor(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::GBTRegressor(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::LinearSVC(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::KMeans(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))? as f64);
                    has_log_loss = false;
                }
                FittedMlModel::MultilayerPerceptronClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.predict_proba(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = (*label).round().max(0.0) as usize;
                    log_loss_sum += -probs.get(class_index).copied().unwrap_or(0.0).clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::FMClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m.predict_proba(vector).map_err(|e| exec_err(e.to_string()))?;
                    let class_index = (*label).round().max(0.0) as usize;
                    log_loss_sum += -probs.get(class_index).copied().unwrap_or(0.0).clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::FMRegressor(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::OneVsRest(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::ALS(_)
                | FittedMlModel::LDA(_)
                | FittedMlModel::StringIndexer(_)
                | FittedMlModel::StandardScaler(_)
                | FittedMlModel::MaxAbsScaler(_)
                | FittedMlModel::GaussianMixture(_)
                | FittedMlModel::BisectingKMeans(_)
                | FittedMlModel::PowerIterationClustering(_)
                | FittedMlModel::CountVectorizer(_)
                | FittedMlModel::IDF(_)
                | FittedMlModel::Word2Vec(_)
                | FittedMlModel::MinMaxScaler(_)
                | FittedMlModel::PCA(_)
                | FittedMlModel::QuantileDiscretizer(_) => unreachable!(),
            }
        }
        let n = labels.len().max(1) as f64;
        let accuracy_value = labels
            .iter()
            .zip(&predictions)
            .filter(|(l, p)| l == p)
            .count() as f64
            / n;
        let (rmse, mse, mae, r2) = match &model {
            FittedMlModel::LinearRegression(_)
            | FittedMlModel::DecisionTreeRegressor(_)
            | FittedMlModel::RandomForestRegressor(_)
            | FittedMlModel::FMRegressor(_)
            | FittedMlModel::GBTRegressor(_) => {
                let mse_v = labels.iter().zip(&predictions).map(|(l, p)| (l - p) * (l - p)).sum::<f64>() / n;
                let mae_v = labels.iter().zip(&predictions).map(|(l, p)| (l - p).abs()).sum::<f64>() / n;
                let mean = labels.iter().sum::<f64>() / n;
                let ss_tot: f64 = labels.iter().map(|l| (l - mean) * (l - mean)).sum();
                let ss_res: f64 = labels.iter().zip(&predictions).map(|(l, p)| (l - p) * (l - p)).sum();
                let r2_v = if ss_tot > 0.0 { 1.0 - ss_res / ss_tot } else { 0.0 };
                (Some(mse_v.sqrt()), Some(mse_v), Some(mae_v), Some(r2_v))
            }
            _ => (None, None, None, None),
        };
        let mut all_labels: Vec<f64> = labels.iter().chain(&predictions).copied().collect();
        all_labels.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        all_labels.dedup();
        let mut confusion = vec![vec![0.0; all_labels.len()]; all_labels.len()];
        for (label, prediction) in labels.iter().zip(&predictions) {
            let row = all_labels.iter().position(|v| v == label).unwrap_or(0);
            let col = all_labels.iter().position(|v| v == prediction).unwrap_or(0);
            confusion[row][col] += 1.0;
        }
        let distribution = |values: &[f64]| -> Vec<(f64, f64)> {
            let mut sorted = values.to_vec();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let mut out: Vec<(f64, f64)> = Vec::new();
            for v in sorted {
                if let Some(last) = out.last_mut().filter(|(k, _)| *k == v) {
                    last.1 += 1.0;
                } else {
                    out.push((v, 1.0));
                }
            }
            out
        };
        let num_summary_classes = all_labels.len();
        let mut precision_by_label = vec![0.0; num_summary_classes];
        let mut recall_by_label = vec![0.0; num_summary_classes];
        let mut f_measure_by_label = vec![0.0; num_summary_classes];
        let mut weighted_precision = 0.0;
        let mut weighted_recall = 0.0;
        let mut weighted_f_measure = 0.0;
        for idx in 0..num_summary_classes {
            let tp = confusion[idx][idx];
            let col_sum: f64 = confusion.iter().map(|row| row[idx]).sum();
            let row_sum: f64 = confusion[idx].iter().sum();
            let precision = if col_sum > 0.0 { tp / col_sum } else { 0.0 };
            let recall = if row_sum > 0.0 { tp / row_sum } else { 0.0 };
            let f1 = if precision + recall > 0.0 {
                2.0 * precision * recall / (precision + recall)
            } else {
                0.0
            };
            precision_by_label[idx] = precision;
            recall_by_label[idx] = recall;
            f_measure_by_label[idx] = f1;
            weighted_precision += precision * row_sum / n;
            weighted_recall += recall * row_sum / n;
            weighted_f_measure += f1 * row_sum / n;
        }
        let has_class_metrics = !matches!(
            model,
            FittedMlModel::LinearRegression(_)
                | FittedMlModel::DecisionTreeRegressor(_)
                | FittedMlModel::RandomForestRegressor(_)
                | FittedMlModel::FMRegressor(_)
                | FittedMlModel::GBTRegressor(_)
        );
        let summary = MlSummaryData {
            classes: all_labels.clone(),
            precision_by_label,
            recall_by_label,
            f_measure_by_label,
            weighted_precision: has_class_metrics.then_some(weighted_precision),
            weighted_recall: has_class_metrics.then_some(weighted_recall),
            weighted_f_measure: has_class_metrics.then_some(weighted_f_measure),
            label_distribution: distribution(&labels),
            prediction_distribution: distribution(&predictions),
            confusion_matrix: confusion,
            accuracy: match &model {
                FittedMlModel::LinearRegression(_)
                | FittedMlModel::DecisionTreeRegressor(_)
                | FittedMlModel::RandomForestRegressor(_)
                | FittedMlModel::GBTRegressor(_)
                | FittedMlModel::LinearSVC(_)
                | FittedMlModel::FMRegressor(_)
                | FittedMlModel::KMeans(_) => None,
                _ => Some(accuracy_value),
            },
            log_loss: if has_log_loss { Some(log_loss_sum / n) } else { None },
            rmse,
            mse,
            mae,
            r2,
        };
        let summary_id = uuid::Uuid::new_v4().to_string();
        self.ml_summaries
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into()))?
            .insert(summary_id.clone(), summary);
        Ok(proto::MlCommandResult {
            result_type: Some(proto::ml_command_result::ResultType::Summary(summary_id)),
        })
    }

    async fn ml_create_als_summary(
        &self,
        model: &ALSModel,
        dataset: &proto::Relation,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let query = self.plan_relation(dataset).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        // ALSModel column getters: user_col/item_col exist; rating col is
        // not exposed by the core, so fall back to the Spark default.
        let rating_col = "rating";
        let ratings = extract_ratings_cols(
            &schema,
            &batches,
            model.user_col(),
            model.item_col(),
            rating_col,
        )?;
        let predictions: Vec<f64> = ratings
            .iter()
            .map(|r| model.predict(r.user, r.item))
            .collect();
        let labels: Vec<f64> = ratings.iter().map(|r| r.rating).collect();
        let n = labels.len().max(1) as f64;
        let mse = labels
            .iter()
            .zip(&predictions)
            .map(|(l, p)| (l - p) * (l - p))
            .sum::<f64>()
            / n;
        let mae = labels
            .iter()
            .zip(&predictions)
            .map(|(l, p)| (l - p).abs())
            .sum::<f64>()
            / n;
        let mean = labels.iter().sum::<f64>() / n;
        let ss_tot: f64 = labels.iter().map(|l| (l - mean) * (l - mean)).sum();
        let ss_res: f64 = labels
            .iter()
            .zip(&predictions)
            .map(|(l, p)| (l - p) * (l - p))
            .sum();
        let r2 = if ss_tot > 0.0 { 1.0 - ss_res / ss_tot } else { 0.0 };
        let distribution = |values: &[f64]| -> Vec<(f64, f64)> {
            let mut sorted = values.to_vec();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let mut out: Vec<(f64, f64)> = Vec::new();
            for v in sorted {
                if let Some(last) = out.last_mut().filter(|(k, _)| *k == v) {
                    last.1 += 1.0;
                } else {
                    out.push((v, 1.0));
                }
            }
            out
        };
        let summary = MlSummaryData {
            classes: Vec::new(),
            precision_by_label: Vec::new(),
            recall_by_label: Vec::new(),
            f_measure_by_label: Vec::new(),
            weighted_precision: None,
            weighted_recall: None,
            weighted_f_measure: None,
            label_distribution: distribution(&labels),
            prediction_distribution: distribution(&predictions),
            confusion_matrix: Vec::new(),
            accuracy: None,
            log_loss: None,
            rmse: Some(mse.sqrt()),
            mse: Some(mse),
            mae: Some(mae),
            r2: Some(r2),
        };
        let summary_id = uuid::Uuid::new_v4().to_string();
        self.ml_summaries
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into()))?
            .insert(summary_id.clone(), summary);
        Ok(proto::MlCommandResult {
            result_type: Some(proto::ml_command_result::ResultType::Summary(summary_id)),
        })
    }

    fn ml_fetch(&self, fetch: &proto::Fetch) -> Result<proto::MlCommandResult, ConnectError> {
        let reference = fetch.obj_ref.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("ML Fetch has no object reference".into())
        })?;
        let method = fetch
            .methods
            .last()
            .map(|m| m.method.clone())
            .unwrap_or_default();
        // Summary attribute fetch.
        {
            let summaries = self.ml_summaries.read().map_err(|_| {
                ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
            })?;
            if let Some(summary) = summaries.get(&reference.id) {
                let scalar = match method.as_str() {
                    "accuracy" => summary.accuracy,
                    "logLoss" | "weightedLogLoss" => summary.log_loss,
                    "rmse" => summary.rmse,
                    "mse" => summary.mse,
                    "mae" => summary.mae,
                    "r2" => summary.r2,
                    "weightedPrecision" => summary.weighted_precision,
                    "weightedRecall" | "weightedTruePositiveRate" => summary.weighted_recall,
                    "weightedFMeasure" | "f1" => summary.weighted_f_measure,
                    "precision" => summary.precision_by_label.last().copied(),
                    "recall" => summary.recall_by_label.last().copied(),
                    "fMeasure" => summary.f_measure_by_label.last().copied(),
                    _ => None,
                };
                if let Some(value) = scalar {
                    return Ok(param_result(ScalarValue::Float64(Some(value)))?);
                }
                let json_value = match method.as_str() {
                    "classes" => serde_json::to_string(&summary.classes).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "precisionByLabel" => serde_json::to_string(&summary.precision_by_label).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "recallByLabel" => serde_json::to_string(&summary.recall_by_label).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "fMeasureByLabel" => serde_json::to_string(&summary.f_measure_by_label).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "labelDistribution" => serde_json::to_string(&summary.label_distribution).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "predictedLabelDistribution" => serde_json::to_string(&summary.prediction_distribution).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    "confusionMatrix" => serde_json::to_string(&summary.confusion_matrix).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(e.to_string()))
                    })?,
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "ML summary fetch method {method:?} is not supported (accuracy/logLoss/weightedLogLoss/weightedPrecision/weightedRecall/weightedFMeasure/precision/recall/fMeasure/rmse/mse/mae/r2/classes/labelDistribution/predictedLabelDistribution/confusionMatrix/precisionByLabel/recallByLabel/fMeasureByLabel)"
                        )));
                    }
                };
                return Ok(param_result(ScalarValue::Utf8(Some(json_value)))?);
            }
        }
        // Model attribute fetch (subset).
        let model = self.ml_get_model(&reference.id)?;
        match method.as_str() {
            "coefficients" => {
                let json_value = match &model {
                    FittedMlModel::LinearRegression(m) => serde_json::to_string(m.coefficients()).unwrap(),
                    FittedMlModel::LogisticRegression(m) => serde_json::to_string(m.coefficients()).unwrap(),
                    FittedMlModel::MulticlassLogisticRegression(m) => {
                        let num_features = m.coefficients().len() / m.num_classes().max(1);
                        let rows: Vec<Vec<f64>> = (0..m.num_classes())
                            .map(|k| m.coefficients()[k * num_features..(k + 1) * num_features].to_vec())
                            .collect();
                        serde_json::to_string(&rows).unwrap()
                    }
                    FittedMlModel::LinearSVC(m) => serde_json::to_string(m.coefficients()).unwrap(),
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(
                            "fetch method coefficients is only supported for LinearRegression/LogisticRegression/LinearSVC models".into(),
                        ));
                    }
                };
                Ok(param_result(ScalarValue::Utf8(Some(json_value)))?)
            }
            "intercept" => match &model {
                FittedMlModel::LinearRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::LogisticRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::MulticlassLogisticRegression(m) => Ok(param_result(
                    ScalarValue::Utf8(Some(serde_json::to_string(m.intercepts()).unwrap())),
                )?),
                FittedMlModel::LinearSVC(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "numClasses" => match &model {
                FittedMlModel::LogisticRegression(_) => {
                    Ok(param_result(ScalarValue::Int64(Some(2)))?)
                }
                FittedMlModel::MulticlassLogisticRegression(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.num_classes() as i64)))?)
                }
                FittedMlModel::DecisionTreeClassifier(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.num_classes() as i64)))?)
                }
                FittedMlModel::RandomForestClassifier(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.num_classes() as i64)))?)
                }
                FittedMlModel::GBTClassifier(_) => {
                    Ok(param_result(ScalarValue::Int64(Some(2)))?)
                }
                FittedMlModel::NaiveBayes(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.class_labels().len() as i64)))?)
                }
                FittedMlModel::MultilayerPerceptronClassifier(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.layers().last().copied().unwrap_or(0) as i64)))?)
                }
                FittedMlModel::FMClassifier(_) => {
                    Ok(param_result(ScalarValue::Int64(Some(2)))?)
                }
                FittedMlModel::OneVsRest(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.num_classes() as i64)))?)
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "numFeatures" => {
                let num_features = match &model {
                    FittedMlModel::LinearRegression(m) => m.coefficients().len(),
                    FittedMlModel::LogisticRegression(m) => m.coefficients().len(),
                    FittedMlModel::MulticlassLogisticRegression(m) => {
                        m.coefficients().len() / m.num_classes().max(1)
                    }
                    FittedMlModel::DecisionTreeClassifier(m) => m.num_features(),
                    FittedMlModel::DecisionTreeRegressor(m) => m.num_features(),
                    FittedMlModel::RandomForestClassifier(m) => m.num_features(),
                    FittedMlModel::RandomForestRegressor(m) => m.num_features(),
                    FittedMlModel::GBTClassifier(m) => m.num_features(),
                    FittedMlModel::GBTRegressor(m) => m.num_features(),
                    FittedMlModel::LinearSVC(m) => m.coefficients().len(),
                    FittedMlModel::NaiveBayes(m) => m.feature_count(),
                    FittedMlModel::KMeans(m) => m.centroids().first().map(|c| c.size()).unwrap_or(0),
                    FittedMlModel::MultilayerPerceptronClassifier(m) => m.layers().first().copied().unwrap_or(0),
                    FittedMlModel::FMClassifier(m) => m.linear().len(),
                    FittedMlModel::FMRegressor(m) => m.linear().len(),
                    FittedMlModel::OneVsRest(m) => m.models().first().map(|sub| sub.coefficients().len()).unwrap_or(0),
                    FittedMlModel::ALS(_) | FittedMlModel::PowerIterationClustering(_) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "fetch method {method:?} is not supported for this model kind"
                        )));
                    }
                    FittedMlModel::GaussianMixture(m) => m.means().first().map(|v| v.len()).unwrap_or(0),
                    FittedMlModel::CountVectorizer(m) => m.vocabulary().len(),
                    FittedMlModel::IDF(m) => m.idf().len(),
                    FittedMlModel::Word2Vec(m) => m.vector_size(),
                    FittedMlModel::MinMaxScaler(m) => m.minima().len(),
                    FittedMlModel::PCA(m) => m.k(),
                    FittedMlModel::QuantileDiscretizer(m) => m.num_buckets(),
                    FittedMlModel::BisectingKMeans(m) => m.cluster_centers().iter().next().map(|c| c.size()).unwrap_or(0),
                    FittedMlModel::LDA(m) => m.topics_matrix().first().map(|t| t.len()).unwrap_or(0),
                    FittedMlModel::StringIndexer(m) => m.labels().len(),
                    FittedMlModel::StandardScaler(m) => m.means().len(),
                    FittedMlModel::MaxAbsScaler(m) => m.max_abs().len(),
                };
                Ok(param_result(ScalarValue::Int64(Some(num_features as i64)))?)
            }
            "rank" => match &model {
                FittedMlModel::ALS(m) => {
                    Ok(param_result(ScalarValue::Int64(Some(m.rank() as i64)))?)
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "mean" => match &model {
                FittedMlModel::StandardScaler(m) => {
                    json_param_result(serde_json::json!(m.means()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "std" => match &model {
                FittedMlModel::StandardScaler(m) => {
                    json_param_result(serde_json::json!(m.standard_deviations()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "maxAbs" => match &model {
                FittedMlModel::MaxAbsScaler(m) => {
                    json_param_result(serde_json::json!(m.max_abs()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "labels" => match &model {
                FittedMlModel::StringIndexer(m) => {
                    json_param_result(serde_json::json!(m.labels()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "weights" => match &model {
                FittedMlModel::GaussianMixture(m) => {
                    json_param_result(serde_json::json!(m.weights()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "clusterCenters" => {
                let centers = match &model {
                    FittedMlModel::KMeans(m) => {
                        m.centroids()
                            .iter()
                            .map(MlVector::to_dense)
                            .collect::<Vec<_>>()
                    }
                    FittedMlModel::BisectingKMeans(m) => m
                        .cluster_centers()
                        .iter()
                        .map(MlVector::to_dense)
                        .collect::<Vec<_>>(),
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "fetch method {method:?} is not supported for this model kind"
                        )));
                    }
                };
                json_param_result(serde_json::json!(centers))
            }
            "topicsMatrix" => match &model {
                FittedMlModel::LDA(m) => {
                    json_param_result(serde_json::json!(m.topics_matrix()))
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            other => Err(ConnectError::UnsupportedPlan(format!(
                "ML fetch method {other:?} is not supported by the native engine yet (coefficients/intercept/numClasses/numFeatures/rank/mean/std/maxAbs/labels/weights/clusterCenters/topicsMatrix on models; summary metrics on summaries)"
            ))),
        }
    }
}

fn param_result(value: ScalarValue) -> Result<proto::MlCommandResult, ConnectError> {
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(
            scalar_to_connect_literal(value)?,
        )),
    })
}

fn json_param_result(value: serde_json::Value) -> Result<proto::MlCommandResult, ConnectError> {
    param_result(ScalarValue::Utf8(Some(value.to_string())))
}

fn model_params_proto(
    features_col: &str,
    label_col: &str,
    prediction_col: &str,
    threshold: Option<f64>,
) -> proto::MlParams {
    let mut params = std::collections::HashMap::new();
    let mut insert = |key: &str, value: ScalarValue| {
        if let Ok(literal) = scalar_to_connect_literal(value) {
            params.insert(key.to_string(), literal);
        }
    };
    insert("featuresCol", ScalarValue::Utf8(Some(features_col.to_string())));
    insert("labelCol", ScalarValue::Utf8(Some(label_col.to_string())));
    insert("predictionCol", ScalarValue::Utf8(Some(prediction_col.to_string())));
    if let Some(threshold) = threshold {
        insert("threshold", ScalarValue::Float64(Some(threshold)));
    }
    proto::MlParams { params }
}

fn ml_model_class_name(model: &FittedMlModel) -> String {
    match model {
        FittedMlModel::LinearRegression(_) => "org.apache.spark.ml.regression.LinearRegressionModel".to_string(),
        FittedMlModel::LogisticRegression(_) | FittedMlModel::MulticlassLogisticRegression(_) => {
            "org.apache.spark.ml.classification.LogisticRegressionModel".to_string()
        }
        FittedMlModel::DecisionTreeClassifier(_) => "org.apache.spark.ml.classification.DecisionTreeClassificationModel".to_string(),
        FittedMlModel::DecisionTreeRegressor(_) => "org.apache.spark.ml.regression.DecisionTreeRegressionModel".to_string(),
        FittedMlModel::RandomForestClassifier(_) => "org.apache.spark.ml.classification.RandomForestClassificationModel".to_string(),
        FittedMlModel::RandomForestRegressor(_) => "org.apache.spark.ml.regression.RandomForestRegressionModel".to_string(),
        FittedMlModel::GBTClassifier(_) => "org.apache.spark.ml.classification.GBTClassificationModel".to_string(),
        FittedMlModel::GBTRegressor(_) => "org.apache.spark.ml.regression.GBTRegressionModel".to_string(),
        FittedMlModel::LinearSVC(_) => "org.apache.spark.ml.classification.LinearSVCModel".to_string(),
        FittedMlModel::NaiveBayes(_) => "org.apache.spark.ml.classification.NaiveBayesModel".to_string(),
        FittedMlModel::KMeans(_) => "org.apache.spark.ml.clustering.KMeansModel".to_string(),
        FittedMlModel::MultilayerPerceptronClassifier(_) => "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel".to_string(),
        FittedMlModel::FMClassifier(_) => "org.apache.spark.ml.classification.FMClassificationModel".to_string(),
        FittedMlModel::FMRegressor(_) => "org.apache.spark.ml.regression.FMRegressionModel".to_string(),
        FittedMlModel::ALS(_) => "org.apache.spark.ml.recommendation.ALSModel".to_string(),
        FittedMlModel::LDA(_) => "org.apache.spark.ml.clustering.LDAModel".to_string(),
        FittedMlModel::OneVsRest(_) => "org.apache.spark.ml.classification.OneVsRestModel".to_string(),
        FittedMlModel::StringIndexer(_) => "org.apache.spark.ml.feature.StringIndexerModel".to_string(),
        FittedMlModel::StandardScaler(_) => "org.apache.spark.ml.feature.StandardScalerModel".to_string(),
        FittedMlModel::MaxAbsScaler(_) => "org.apache.spark.ml.feature.MaxAbsScalerModel".to_string(),
        FittedMlModel::GaussianMixture(_) => "org.apache.spark.ml.clustering.GaussianMixtureModel".to_string(),
        FittedMlModel::BisectingKMeans(_) => "org.apache.spark.ml.clustering.BisectingKMeansModel".to_string(),
        FittedMlModel::PowerIterationClustering(_) => "org.apache.spark.ml.clustering.PowerIterationClusteringModel".to_string(),
        FittedMlModel::CountVectorizer(_) => "org.apache.spark.ml.feature.CountVectorizerModel".to_string(),
        FittedMlModel::IDF(_) => "org.apache.spark.ml.feature.IDFModel".to_string(),
        FittedMlModel::Word2Vec(_) => "org.apache.spark.ml.feature.Word2VecModel".to_string(),
        FittedMlModel::MinMaxScaler(_) => "org.apache.spark.ml.feature.MinMaxScalerModel".to_string(),
        FittedMlModel::PCA(_) => "org.apache.spark.ml.feature.PCAModel".to_string(),
        FittedMlModel::QuantileDiscretizer(_) => "org.apache.spark.ml.feature.QuantileDiscretizerModel".to_string(),
    }
}

fn ml_model_size_bytes(model: &FittedMlModel) -> usize {
    // Estimated in-memory size (coefficient/intercept storage plus a
    // fixed per-model overhead), mirroring GetModelSize semantics.
    match model {
        FittedMlModel::LinearRegression(m) => 8 * (m.coefficients().len() + 1) + 256,
        FittedMlModel::LogisticRegression(m) => 8 * (m.coefficients().len() + 1) + 256,
        FittedMlModel::MulticlassLogisticRegression(m) => {
            8 * (m.coefficients().len() + m.intercepts().len()) + 256
        }
        FittedMlModel::DecisionTreeClassifier(m) => 4096 + m.num_nodes() * 96,
        FittedMlModel::DecisionTreeRegressor(m) => 4096 + m.num_nodes() * 96,
        FittedMlModel::RandomForestClassifier(m) => 4096 + forest_node_count(m) * 96,
        FittedMlModel::RandomForestRegressor(m) => 4096 + forest_regression_node_count(m) * 96,
        FittedMlModel::GBTClassifier(m) => 4096 + gbt_node_count(m) * 96,
        FittedMlModel::GBTRegressor(m) => 4096 + gbt_regression_node_count(m) * 96,
        FittedMlModel::LinearSVC(m) => 8 * (m.coefficients().len() + 1) + 256,
        FittedMlModel::NaiveBayes(m) => {
            8 * (m.log_feature_probabilities().iter().map(|v| v.len()).sum::<usize>() + m.log_priors().len()) + 256
        }
        FittedMlModel::KMeans(m) => {
            8 * m.centroids().iter().map(|c| c.size()).sum::<usize>() + 256
        }
        FittedMlModel::MultilayerPerceptronClassifier(m) => 8 * m.weights().len() + 4096,
        FittedMlModel::FMClassifier(m) => {
            8 * (m.linear().len() + m.factors().iter().map(|f| f.len()).sum::<usize>()) + 256
        }
        FittedMlModel::FMRegressor(m) => {
            8 * (m.linear().len() + m.factors().iter().map(|f| f.len()).sum::<usize>()) + 256
        }
        FittedMlModel::ALS(m) => {
            8 * (m.user_factors().values().map(|v| v.len()).sum::<usize>()
                + m.item_factors().values().map(|v| v.len()).sum::<usize>())
                + 256
        }
        FittedMlModel::LDA(m) => 8 * m.topics_matrix().iter().map(|t| t.len()).sum::<usize>() + 256,
        FittedMlModel::OneVsRest(m) => 4096 + m.models().len() * 1024,
        FittedMlModel::StringIndexer(m) => 8 * m.labels().iter().map(|l| l.len()).sum::<usize>() + 256,
        FittedMlModel::StandardScaler(m) => 8 * (m.means().len() + m.standard_deviations().len()) + 256,
        FittedMlModel::MaxAbsScaler(m) => 8 * m.max_abs().len() + 256,
        FittedMlModel::GaussianMixture(m) => {
            8 * (m.weights().len() + m.means().iter().map(|v| v.len()).sum::<usize>()) + 256
        }
        FittedMlModel::BisectingKMeans(m) => {
            8 * m.cluster_centers().iter().map(|c| c.size()).sum::<usize>() + 256
        }
        FittedMlModel::PowerIterationClustering(m) => 16 * m.assignment.len() + 256,
        FittedMlModel::CountVectorizer(m) => 8 * m.vocabulary().iter().map(|v| v.len()).sum::<usize>() + 256,
        FittedMlModel::IDF(m) => 8 * m.idf().len() + 256,
        FittedMlModel::Word2Vec(m) => 8 * m.vocabulary_size() * m.vector_size() + 256,
        FittedMlModel::MinMaxScaler(m) => 8 * (m.minima().len() + m.maxima().len()) + 256,
        FittedMlModel::PCA(m) => 4096 + 8 * m.k() * 1024,
        FittedMlModel::QuantileDiscretizer(m) => 8 * m.num_buckets() + 256,
    }
}

fn forest_node_count(m: &RandomForestClassificationModel) -> usize {
    m.trees().iter().map(|t| t.num_nodes()).sum()
}

fn forest_regression_node_count(m: &RandomForestRegressionModel) -> usize {
    m.trees().iter().map(|t| t.num_nodes()).sum()
}

fn gbt_node_count(m: &GBTClassificationModel) -> usize {
    m.trees().iter().map(|t| t.num_nodes()).sum()
}

fn gbt_regression_node_count(m: &GBTRegressionModel) -> usize {
    m.trees().iter().map(|t| t.num_nodes()).sum()
}

fn params_to_json_map(
    params: Option<&proto::MlParams>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut map = serde_json::Map::new();
    if let Some(params) = params {
        for (key, literal) in &params.params {
            let value = match connect_literal_scalar(literal) {
                Ok(ScalarValue::Utf8(Some(s))) => serde_json::Value::String(s),
                Ok(ScalarValue::Float64(Some(v))) => serde_json::json!(v),
                Ok(ScalarValue::Float32(Some(v))) => serde_json::json!(f64::from(v)),
                Ok(ScalarValue::Int32(Some(v))) => serde_json::json!(v),
                Ok(ScalarValue::Int64(Some(v))) => serde_json::json!(v),
                Ok(ScalarValue::Boolean(Some(v))) => serde_json::Value::Bool(v),
                _ => continue,
            };
            map.insert(key.clone(), value);
        }
    }
    map
}

fn ml_operator_write_maps(
    operator: &proto::MlOperator,
    params: Option<&proto::MlParams>,
) -> (serde_json::Map<String, serde_json::Value>, serde_json::Map<String, serde_json::Value>) {
    let param_map = params_to_json_map(params);
    let default_map = match operator.name.as_str() {
        "org.apache.spark.ml.regression.LinearRegression" => serde_json::json!({
            "aggregationDepth": 2,
            "elasticNetParam": 0.0,
            "featuresCol": "features",
            "fitIntercept": true,
            "labelCol": "label",
            "predictionCol": "prediction",
            "regParam": 0.0,
            "solver": "auto",
            "standardization": true,
            "tol": 0.0001
        }),
        "org.apache.spark.ml.classification.LogisticRegression" => serde_json::json!({
            "aggregationDepth": 2,
            "elasticNetParam": 0.0,
            "family": "auto",
            "featuresCol": "features",
            "fitIntercept": true,
            "labelCol": "label",
            "maxBlockSizeInMB": 0.0,
            "maxIter": 100,
            "predictionCol": "prediction",
            "probabilityCol": "probability",
            "rawPredictionCol": "rawPrediction",
            "regParam": 0.0,
            "standardization": true,
            "threshold": 0.5,
            "tol": 0.000001
        }),
        "org.apache.spark.ml.clustering.PowerIterationClustering" => serde_json::json!({
            "k": 2,
            "maxIter": 100,
            "initMode": "random",
            "srcCol": "src",
            "dstCol": "dst",
            "weightCol": "weight"
        }),
        "org.apache.spark.ml.evaluation.BinaryClassificationEvaluator" => serde_json::json!({
            "labelCol": "label",
            "rawPredictionCol": "rawPrediction",
            "metricName": "areaUnderROC"
        }),
        "org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator" => serde_json::json!({
            "labelCol": "label",
            "predictionCol": "prediction",
            "metricName": "accuracy"
        }),
        "org.apache.spark.ml.evaluation.RegressionEvaluator" => serde_json::json!({
            "labelCol": "label",
            "predictionCol": "prediction",
            "metricName": "rmse"
        }),
        _ => serde_json::json!({}),
    }
    .as_object()
    .cloned()
    .unwrap_or_default();
    (param_map, default_map)
}

fn extract_scores(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<f64>, ConnectError> {
    let index = schema.index_of(column)?;
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let array = batch.column(index);
            let value = match array.data_type() {
                ArrowDataType::Float64 | ArrowDataType::Float32 | ArrowDataType::Int32 | ArrowDataType::Int64 => {
                    let scalar = ScalarValue::try_from_array(array, row).map_err(ConnectError::Sql)?;
                    match scalar {
                        ScalarValue::Float64(Some(v)) => v,
                        ScalarValue::Float32(Some(v)) => f64::from(v),
                        ScalarValue::Int32(Some(v)) => f64::from(v),
                        ScalarValue::Int64(Some(v)) => v as f64,
                        _ => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "score column {column:?} must be numeric or vector"
                            )));
                        }
                    }
                }
                _ => {
                    let dense = arrow_row_to_ml_vector(array, row)?.to_dense();
                    match dense.len() {
                        0 => 0.0,
                        1 => dense[0],
                        2 => dense[1] - dense[0],
                        _ => dense[dense.len() - 1] - dense[0],
                    }
                }
            };
            out.push(value);
        }
    }
    Ok(out)
}

fn multilabel_metric(
    labels: &[MlVector],
    predictions: &[MlVector],
    metric: &str,
) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let label_dense: Vec<Vec<f64>> = labels.iter().map(|v| v.to_dense()).collect();
    let pred_dense: Vec<Vec<f64>> = predictions.iter().map(|v| v.to_dense()).collect();
    let num_labels = label_dense
        .iter()
        .chain(pred_dense.iter())
        .map(|v| v.len())
        .max()
        .unwrap_or(0);
    match metric {
        "subsetAccuracy" | "accuracy" => {
            let exact = label_dense
                .iter()
                .zip(&pred_dense)
                .filter(|(l, p)| {
                    (0..num_labels).all(|i| {
                        l.get(i).copied().unwrap_or(0.0) == p.get(i).copied().unwrap_or(0.0)
                    })
                })
                .count();
            Ok(exact as f64 / labels.len() as f64)
        }
        "hammingLoss" => {
            let mut mismatches = 0.0;
            for (l, p) in label_dense.iter().zip(&pred_dense) {
                for i in 0..num_labels {
                    if l.get(i).copied().unwrap_or(0.0) != p.get(i).copied().unwrap_or(0.0) {
                        mismatches += 1.0;
                    }
                }
            }
            Ok(mismatches / (labels.len() * num_labels.max(1)) as f64)
        }
        "f1" => {
            let mut weighted_f1 = 0.0;
            let mut total_support = 0.0;
            for idx in 0..num_labels {
                let (mut tp, mut fp, mut fn_) = (0.0, 0.0, 0.0);
                for (l, p) in label_dense.iter().zip(&pred_dense) {
                    let lv = l.get(idx).copied().unwrap_or(0.0);
                    let pv = p.get(idx).copied().unwrap_or(0.0);
                    if lv != 0.0 && pv != 0.0 {
                        tp += 1.0;
                    } else if pv != 0.0 {
                        fp += 1.0;
                    } else if lv != 0.0 {
                        fn_ += 1.0;
                    }
                }
                let support = tp + fn_;
                let precision = if tp + fp > 0.0 { tp / (tp + fp) } else { 0.0 };
                let recall = if support > 0.0 { tp / support } else { 0.0 };
                let f1 = if precision + recall > 0.0 {
                    2.0 * precision * recall / (precision + recall)
                } else {
                    0.0
                };
                weighted_f1 += f1 * support;
                total_support += support;
            }
            Ok(if total_support > 0.0 {
                weighted_f1 / total_support
            } else {
                0.0
            })
        }
        other => Err(ConnectError::UnsupportedPlan(format!(
            "MultilabelClassificationEvaluator metric {other:?} is not supported (f1/hammingLoss/subsetAccuracy only)"
        ))),
    }
}

fn ranking_metric(
    labels: &[MlVector],
    predictions: &[MlVector],
    metric: &str,
    k: usize,
) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let mut total = 0.0;
    let mut counted = 0usize;
    for (label_vec, pred_vec) in labels.iter().zip(predictions) {
        let label_dense = label_vec.to_dense();
        let pred_dense = pred_vec.to_dense();
        let n = label_dense.len().min(pred_dense.len());
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by(|&a, &b| {
            pred_dense[b]
                .partial_cmp(&pred_dense[a])
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.cmp(&b))
        });
        let top: Vec<usize> = order.iter().take(k).copied().collect();
        match metric {
            "ndcg" => {
                let dcg: f64 = top
                    .iter()
                    .enumerate()
                    .map(|(rank, &idx)| label_dense[idx] / (rank as f64 + 2.0).log2())
                    .sum();
                let mut ideal: Vec<f64> = label_dense[..n].to_vec();
                ideal.sort_by(|a, b| b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal));
                let idcg: f64 = ideal
                    .iter()
                    .take(k)
                    .enumerate()
                    .map(|(rank, rel)| rel / (rank as f64 + 2.0).log2())
                    .sum();
                total += if idcg > 0.0 { dcg / idcg } else { 0.0 };
                counted += 1;
            }
            "map" => {
                let relevant_total: f64 = label_dense[..n].iter().filter(|v| **v > 0.0).count() as f64;
                if relevant_total == 0.0 {
                    continue;
                }
                let mut hits = 0.0;
                let mut precision_sum = 0.0;
                for (rank, &idx) in top.iter().enumerate() {
                    if label_dense[idx] > 0.0 {
                        hits += 1.0;
                        precision_sum += hits / (rank as f64 + 1.0);
                    }
                }
                total += precision_sum / relevant_total;
                counted += 1;
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "RankingEvaluator metric {other:?} is not supported (ndcg/map only)"
                )));
            }
        }
    }
    Ok(if counted > 0 {
        total / counted as f64
    } else {
        0.0
    })
}

fn clustering_metric(
    features: &[MlVector],
    clusters: &[f64],
    distance_measure: &str,
) -> Result<f64, ConnectError> {
    if features.len() != clusters.len() || features.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching feature/cluster counts".into(),
        ));
    }
    if distance_measure != "squaredEuclidean" && distance_measure != "cosine" {
        return Err(ConnectError::UnsupportedPlan(format!(
            "ClusteringEvaluator distanceMeasure {distance_measure:?} is not supported (squaredEuclidean/cosine only)"
        )));
    }
    let dense: Vec<Vec<f64>> = features.iter().map(|v| v.to_dense()).collect();
    let dim = dense[0].len();
    let mut center_entries: Vec<(f64, Vec<f64>, f64)> = Vec::new();
    for (row, cluster) in dense.iter().zip(clusters) {
        let idx = match center_entries
            .iter()
            .position(|(label, _, _)| label == cluster)
        {
            Some(idx) => idx,
            None => {
                center_entries.push((*cluster, vec![0.0; dim], 0.0));
                center_entries.len() - 1
            }
        };
        center_entries[idx].2 += 1.0;
        for (c, v) in center_entries[idx].1.iter_mut().zip(row.iter()) {
            *c += *v;
        }
    }
    for (_label, center, count) in center_entries.iter_mut() {
        for v in center.iter_mut() {
            *v /= *count;
        }
    }
    let center_of = |cluster: &f64| -> &[f64] {
        center_entries
            .iter()
            .find(|(label, _, _)| label == cluster)
            .map(|(_, center, _)| center.as_slice())
            .unwrap_or(&[])
    };
    let mut total = 0.0;
    for (row, cluster) in dense.iter().zip(clusters) {
        let center = center_of(cluster);
        total += if distance_measure == "cosine" {
            let dot: f64 = row.iter().zip(center.iter()).map(|(a, b)| a * b).sum();
            let norm_row: f64 = row.iter().map(|v| v * v).sum::<f64>().sqrt();
            let norm_center: f64 = center.iter().map(|v| v * v).sum::<f64>().sqrt();
            if norm_row == 0.0 || norm_center == 0.0 {
                1.0
            } else {
                1.0 - dot / (norm_row * norm_center)
            }
        } else {
            row.iter()
                .zip(center.iter())
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f64>()
        };
    }
    Ok(total / features.len() as f64)
}


fn multiclass_metric(labels: &[f64], predictions: &[f64], metric: &str) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let mut all_labels: Vec<f64> = labels.iter().chain(predictions).copied().collect();
    all_labels.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    all_labels.dedup();
    let n = labels.len() as f64;
    let correct = labels.iter().zip(predictions).filter(|(l, p)| l == p).count() as f64;
    match metric {
        "accuracy" => Ok(correct / n),
        "weightedPrecision" | "weightedRecall" | "weightedF1" | "f1" | "weightedTruePositiveRate" => {
            let mut weighted_precision = 0.0;
            let mut weighted_recall = 0.0;
            let mut weighted_f1 = 0.0;
            for &label in &all_labels {
                let mut tp = 0.0;
                let mut fp = 0.0;
                let mut fn_ = 0.0;
                for (l, p) in labels.iter().zip(predictions) {
                    if *l == label && *p == label {
                        tp += 1.0;
                    } else if *p == label {
                        fp += 1.0;
                    } else if *l == label {
                        fn_ += 1.0;
                    }
                }
                let support = tp + fn_;
                let precision = if tp + fp > 0.0 { tp / (tp + fp) } else { 0.0 };
                let recall = if support > 0.0 { tp / support } else { 0.0 };
                let f1 = if precision + recall > 0.0 {
                    2.0 * precision * recall / (precision + recall)
                } else {
                    0.0
                };
                weighted_precision += precision * support / n;
                weighted_recall += recall * support / n;
                weighted_f1 += f1 * support / n;
            }
            Ok(match metric {
                "weightedPrecision" => weighted_precision,
                "weightedRecall" | "weightedTruePositiveRate" => weighted_recall,
                _ => weighted_f1,
            })
        }
        other => Err(ConnectError::UnsupportedPlan(format!(
            "MulticlassClassificationEvaluator metric {other:?} is not supported (accuracy/f1/weightedPrecision/weightedRecall/weightedF1/weightedTruePositiveRate only)"
        ))),
    }
}

fn regression_metric(labels: &[f64], predictions: &[f64], metric: &str) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let n = labels.len() as f64;
    let mse = labels.iter().zip(predictions).map(|(l, p)| (l - p) * (l - p)).sum::<f64>() / n;
    match metric {
        "mse" => Ok(mse),
        "rmse" => Ok(mse.sqrt()),
        "mae" => Ok(labels.iter().zip(predictions).map(|(l, p)| (l - p).abs()).sum::<f64>() / n),
        "r2" => {
            let mean = labels.iter().sum::<f64>() / n;
            let ss_tot: f64 = labels.iter().map(|l| (l - mean) * (l - mean)).sum();
            let ss_res: f64 = labels.iter().zip(predictions).map(|(l, p)| (l - p) * (l - p)).sum();
            Ok(if ss_tot > 0.0 { 1.0 - ss_res / ss_tot } else { 0.0 })
        }
        other => Err(ConnectError::UnsupportedPlan(format!(
            "RegressionEvaluator metric {other:?} is not supported (rmse/mse/mae/r2 only)"
        ))),
    }
}

fn take_rows(batch: &RecordBatch, rows: &[usize]) -> Result<Vec<ArrayRef>, ConnectError> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    for array in batch.columns() {
        if rows.len() == batch.num_rows() {
            columns.push(array.clone());
        } else {
            let scalars: Vec<ScalarValue> = rows
                .iter()
                .map(|&row| ScalarValue::try_from_array(array, row).map_err(ConnectError::Sql))
                .collect::<Result<Vec<_>, _>>()?;
            if scalars.is_empty() {
                columns.push(new_empty_array(array.data_type()));
            } else {
                let arrays: Vec<ArrayRef> =
                    scalars.iter().map(|v| v.clone().to_array_of_size(1).unwrap()).collect();
                let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
                columns.push(concat(&refs).map_err(|e| sql_exec_err(e.to_string()))?);
            }
        }
    }
    Ok(columns)
}

fn fm_input_vector(
    schema: &Arc<Schema>,
    batch: &RecordBatch,
    row: usize,
    params: Option<&proto::MlParams>,
    features_index: usize,
) -> Result<MlVector, ConnectError> {
    let cols = param_string_list(params, "featuresCols").filter(|c| !c.is_empty());
    match cols {
        None => arrow_row_to_ml_vector(batch.column(features_index), row),
        Some(cols) => {
            let mut dense = Vec::new();
            for col in &cols {
                let index = schema.index_of(col)?;
                dense.extend(arrow_row_to_ml_vector(batch.column(index), row)?.to_dense());
            }
            Ok(MlVector::Dense(dense))
        }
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
