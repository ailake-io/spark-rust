//! Server-side Spark Connect MLCommand support for native estimators,
//! fitted-model operations, summaries, evaluation and persistence. Fitted
//! objects are held in a session registry keyed by `ObjectRef` id; features
//! without a local implementation return a clear unsupported error.

use super::{
    ConnectError, ConnectSession, Expr, NativeQuery, NativeSession, aggregate_functions, col,
    connect_literal_scalar, lit, proto, scalar_to_connect_literal,
};
use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StringArray, StructArray,
    new_empty_array,
};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use engine_ml::{
    AFTSurvivalRegression, AFTSurvivalRegressionModel, GeneralizedLinearRegression,
    GeneralizedLinearRegressionModel, GlrFamily, GlrLink, IsotonicRegression,
    IsotonicRegressionModel, ALS, ALSModel, Binarizer, BisectingDistanceMeasure, BisectingKMeans, BisectingKMeansConfig,
    BisectingKMeansModel, Bucketizer, BucketizerHandleInvalid, CountVectorizer,
    CountVectorizerModel, DCT, DecisionTreeClassificationModel, DecisionTreeClassifier,
    DecisionTreeImpurity, DecisionTreeRegressionModel, DecisionTreeRegressor, ElementwiseProduct,
    FMClassificationModel, FMClassifier, FMRegressionModel, FMRegressor, FittedMinMaxScaler,
    FittedStandardScaler, GBTClassificationModel, GBTClassifier, GBTRegressionModel, GBTRegressor,
    GaussianCovariance, GaussianMixture, GaussianMixtureConfig, GaussianMixtureModel, HashingTF,
    IDF, IDFModel, KMeans, KMeansConfig, KMeansDistanceMeasure, KMeansInitPartitionSample,
    KMeansModel, KMeansPartitionStats, LinearRegression, LinearRegressionModel,
    LinearRegressionPartitionSummary, LinearSVC, LinearSVCModel, LocalLDAModel, LogisticRegression,
    LogisticRegressionConfig, LogisticRegressionModel, MaxAbsScaler, MaxAbsScalerModel,
    MinMaxScaler, MlVector, MulticlassLogisticRegressionModel,
    MultilayerPerceptronClassificationModel, MultilayerPerceptronClassifier, NGram, NaiveBayes,
    NaiveBayesConfig, NaiveBayesModel, NaiveBayesModelType, NaiveBayesPartitionStats, Normalizer,
    OneHotEncoderHandleInvalid, OneHotEncoderModel, OneVsRest, OneVsRestBaseClassifier,
    OneVsRestModel, PCA,
    PCAModel, PicInitMode, PolynomialExpansion, PowerIterationClustering, QuantileDiscretizer,
    QuantileDiscretizerHandleInvalid, QuantileDiscretizerModel, RandomForestClassificationModel,
    RandomForestClassifier, RandomForestRegressionModel, RandomForestRegressor, Rating,
    RegexTokenizer, SparseVector, StandardScaler, StopWordsRemover, StringIndexer,
    StringIndexerHandleInvalid, StringIndexerModel, StringIndexerOrder, Tokenizer, VectorSlicer,
    Word2Vec, Word2VecModel,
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
    OneHotEncoder(OneHotEncoderModel),
    StandardScaler(FittedStandardScaler),
    MaxAbsScaler(MaxAbsScalerModel),
    Imputer(engine_ml::ImputerModel),
    TargetEncoder(engine_ml::TargetEncoderModel),
    FPGrowth(Arc<FpGrowthFitted>),
    RFormula(engine_ml::RFormulaModel),
    VectorFeature(Arc<VectorFeatureFitted>),
    GaussianMixture(GaussianMixtureModel),
    BisectingKMeans(BisectingKMeansModel),
    PowerIterationClustering(PicFittedModel),
    CountVectorizer(CountVectorizerModel),
    IDF(IDFModel),
    Word2Vec(Word2VecModel),
    MinMaxScaler(FittedMinMaxScaler),
    PCA(PCAModel),
    QuantileDiscretizer(QuantileDiscretizerModel),
    GeneralizedLinearRegression(GeneralizedLinearRegressionModel),
    IsotonicRegression(IsotonicRegressionModel),
    AFTSurvivalRegression(AFTSurvivalRegressionModel),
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
#[derive(Clone, Debug, Default)]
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
    /// Binary logistic regression: areas under the ROC and PR curves.
    pub(crate) area_under_roc: Option<f64>,
    pub(crate) area_under_pr: Option<f64>,
    /// Binary curves (numBins = 100, as Spark's binary LR summary).
    pub(crate) curves: Option<engine_ml::BinaryCurves>,
    /// Model and the collected dataset (a snapshot, never re-planned),
    /// to build `predictions`.
    pub(crate) model_id: String,
    pub(crate) dataset: Option<(datafusion::arrow::datatypes::SchemaRef, Vec<RecordBatch>)>,
    /// Regression: label - prediction per row; explained variance; r2adj; dof.
    pub(crate) residuals: Vec<f64>,
    pub(crate) explained_variance: Option<f64>,
    pub(crate) r2adj: Option<f64>,
    pub(crate) degrees_of_freedom: Option<i64>,
    /// LinearRegression (normal equations): per coefficient, intercept last.
    pub(crate) coefficient_standard_errors: Vec<f64>,
    pub(crate) t_values: Vec<f64>,
    pub(crate) p_values: Vec<f64>,
    pub(crate) num_instances: i64,
    /// KMeans: assignment per row, k, training cost and iterations.
    pub(crate) cluster: Vec<i32>,
    pub(crate) k: usize,
    pub(crate) training_cost: Option<f64>,
    pub(crate) num_iter: Option<i32>,
    /// Binary LogisticRegression: the optimizer's loss per state.
    pub(crate) objective_history: Option<Vec<f64>>,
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
        proto::expression::literal::LiteralType::Array(array) => array.elements.iter().map(|item| {
            match item.literal_type.as_ref()? {
                proto::expression::literal::LiteralType::Byte(value)
                | proto::expression::literal::LiteralType::Short(value)
                | proto::expression::literal::LiteralType::Integer(value) => Some(i64::from(*value)),
                proto::expression::literal::LiteralType::Long(value) => Some(*value),
                _ => None,
            }
        }).collect(),
        proto::expression::literal::LiteralType::SpecializedArray(arr) => {
            match arr.value_type.as_ref()? {
                proto::expression::literal::specialized_array::ValueType::Ints(v) => {
                    Some(v.values.iter().map(|x| i64::from(*x)).collect())
                }
                proto::expression::literal::specialized_array::ValueType::Longs(v) => {
                    Some(v.values.clone())
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn param_double_list(params: Option<&proto::MlParams>, key: &str) -> Option<Vec<f64>> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref()? {
        proto::expression::literal::LiteralType::Array(array) => array
            .elements
            .iter()
            .map(|element| match element.literal_type.as_ref()? {
                proto::expression::literal::LiteralType::Byte(value)
                | proto::expression::literal::LiteralType::Short(value)
                | proto::expression::literal::LiteralType::Integer(value) => {
                    Some(f64::from(*value))
                }
                proto::expression::literal::LiteralType::Long(value) => Some(*value as f64),
                proto::expression::literal::LiteralType::Float(value) => Some(f64::from(*value)),
                proto::expression::literal::LiteralType::Double(value) => Some(*value),
                _ => None,
            })
            .collect(),
        proto::expression::literal::LiteralType::SpecializedArray(arr) => {
            match arr.value_type.as_ref()? {
                proto::expression::literal::specialized_array::ValueType::Doubles(v) => {
                    Some(v.values.clone())
                }
                proto::expression::literal::specialized_array::ValueType::Floats(v) => {
                    Some(v.values.iter().map(|x| f64::from(*x)).collect())
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Decode PySpark ML's VectorUDT parameter, retaining its storage and IEEE values.
fn param_ml_vector(params: Option<&proto::MlParams>, key: &str) -> Result<MlVector, ConnectError> {
    use proto::expression::literal::LiteralType as L;
    let literal = params.and_then(|params| params.params.get(key))
        .ok_or_else(|| sql_exec_err(format!("missing vector parameter {key}")))?;
    let L::Struct(value) = literal.literal_type.as_ref().ok_or_else(|| sql_exec_err(format!("unset vector parameter {key}")))? else {
        return param_double_list(params, key).map(MlVector::Dense)
            .ok_or_else(|| sql_exec_err(format!("parameter {key} must be VectorUDT or numeric array")));
    };
    if value.elements.len() != 4 { return Err(sql_exec_err(format!("parameter {key} VectorUDT requires four fields"))); }
    let fields = &value.elements;
    let synthetic = proto::MlParams { params: [("values".into(),fields[3].clone()),("indices".into(),fields[2].clone())].into_iter().collect() };
    let values = param_double_list(Some(&synthetic), "values").ok_or_else(|| sql_exec_err(format!("invalid {key} values")))?;
    match fields[0].literal_type.as_ref() {
        Some(L::Byte(1) | L::Integer(1)) => Ok(MlVector::Dense(values)),
        Some(L::Byte(0) | L::Integer(0)) => {
            let size = match fields[1].literal_type.as_ref() {
                Some(L::Integer(size)) if *size >= 0 => *size as usize,
                _ => return Err(sql_exec_err(format!("invalid {key} sparse size"))),
            };
            let indices = if let Some(L::Array(array)) = fields[2].literal_type.as_ref() {
                array.elements.iter().map(|item| match item.literal_type.as_ref() {
                    Some(L::Integer(value)) => Ok(i64::from(*value)),
                    Some(L::Long(value)) => Ok(*value),
                    _ => Err(sql_exec_err(format!("invalid {key} sparse index"))),
                }).collect::<Result<Vec<_>,_>>()?
            } else { param_int_list(Some(&synthetic), "indices").ok_or_else(|| sql_exec_err(format!("invalid {key} sparse indices")))? };
            let indices = indices.into_iter().map(|index| usize::try_from(index).map_err(|_| sql_exec_err(format!("negative {key} sparse index")))).collect::<Result<Vec<_>,_>>()?;
            SparseVector::new(size,indices,values).map(MlVector::Sparse).map_err(|error| sql_exec_err(error.to_string()))
        }
        _ => Err(sql_exec_err(format!("invalid {key} vector kind"))),
    }
}

fn param_string_list(params: Option<&proto::MlParams>, key: &str) -> Option<Vec<String>> {
    let literal = params?.params.get(key)?;
    match literal.literal_type.as_ref()? {
        proto::expression::literal::LiteralType::SpecializedArray(arr) => {
            match arr.value_type.as_ref()? {
                proto::expression::literal::specialized_array::ValueType::Strings(v) => {
                    Some(v.values.clone())
                }
                _ => None,
            }
        }
        proto::expression::literal::LiteralType::Array(array) => array
            .elements
            .iter()
            .map(|element| match element.literal_type.as_ref()? {
                proto::expression::literal::LiteralType::String(value) => Some(value.clone()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn one_hot_columns(
    params: Option<&proto::MlParams>,
    plural_key: &str,
    singular_key: &str,
    fallback: &[String],
) -> Result<Vec<String>, ConnectError> {
    if let Some(columns) =
        param_string_list(params, plural_key).filter(|columns| !columns.is_empty())
    {
        return Ok(columns);
    }
    if let Some(column) = param_string(params, singular_key) {
        return Ok(vec![column]);
    }
    if !fallback.is_empty() {
        return Ok(fallback.to_vec());
    }
    Err(ConnectError::UnsupportedPlan(format!(
        "OneHotEncoder requires non-empty {plural_key} or {singular_key}"
    )))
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
        est = est
            .with_max_depth(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est
            .with_max_bins(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est
            .with_min_instances_per_node(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est
            .with_min_info_gain(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    Ok(est)
}

fn apply_dt_regressor_params(
    mut est: DecisionTreeRegressor,
    params: Option<&proto::MlParams>,
) -> Result<DecisionTreeRegressor, ConnectError> {
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est
            .with_max_depth(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est
            .with_max_bins(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est
            .with_min_instances_per_node(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est
            .with_min_info_gain(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    Ok(est)
}

fn apply_forest_classifier_params(
    mut est: RandomForestClassifier,
    params: Option<&proto::MlParams>,
) -> Result<RandomForestClassifier, ConnectError> {
    if let Some(v) = param_usize(params, "numTrees") {
        est = est
            .with_num_trees(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est
            .with_max_depth(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est
            .with_max_bins(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est
            .with_min_instances_per_node(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est
            .with_min_info_gain(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_string(params, "impurity") {
        est = est.with_impurity(parse_impurity(&v)?);
    }
    if let Some(v) = param_string(params, "featureSubsetStrategy") {
        est = est
            .with_feature_subset_strategy(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_bool(params, "bootstrap") {
        est = est.with_bootstrap(v);
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est
            .with_subsampling_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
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
        est = est
            .with_num_trees(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est
            .with_max_depth(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est
            .with_max_bins(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "minInstancesPerNode") {
        est = est
            .with_min_instances_per_node(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "minInfoGain") {
        est = est
            .with_min_info_gain(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_string(params, "featureSubsetStrategy") {
        est = est
            .with_feature_subset_strategy(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_bool(params, "bootstrap") {
        est = est.with_bootstrap(v);
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est
            .with_subsampling_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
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
        est = est
            .with_max_iter(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v);
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v);
    }
    if let Some(v) = param_f64(params, "learningRate") {
        est = est
            .with_learning_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est
            .with_subsampling_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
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
        est = est
            .with_max_iter(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_usize(params, "maxDepth") {
        est = est.with_max_depth(v);
    }
    if let Some(v) = param_usize(params, "maxBins") {
        est = est.with_max_bins(v);
    }
    if let Some(v) = param_f64(params, "learningRate") {
        est = est
            .with_learning_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(v) = param_f64(params, "subsamplingRate") {
        est = est
            .with_subsampling_rate(v)
            .map_err(|e| sql_exec_err(e.to_string()))?;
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
            let values = extract_f64_list(st.column(3), row)?;
            match kind {
                1 => Ok(MlVector::Dense(values)),
                0 => {
                    let size = st
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| unsupported("VectorUDT.size is not Int32"))?
                        .value(row);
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
                other => Err(unsupported(&format!("unknown VectorUDT type code {other}"))),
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

fn scalar_label_from_column(
    column: &ArrayRef,
    row: usize,
    column_name: &str,
) -> Result<f64, ConnectError> {
    let scalar = ScalarValue::try_from_array(column, row).map_err(ConnectError::Sql)?;
    match scalar {
        ScalarValue::Float64(Some(v)) => Ok(v),
        ScalarValue::Float32(Some(v)) => Ok(f64::from(v)),
        ScalarValue::Int32(Some(v)) => Ok(f64::from(v)),
        ScalarValue::Int64(Some(v)) => Ok(v as f64),
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "ML label column {column_name:?} must be numeric and non-null"
        ))),
    }
}

async fn distributed_fit_linear_regression(
    query: &NativeQuery,
    features_col: &str,
    label_col: &str,
    params: Option<&proto::MlParams>,
) -> Result<LinearRegressionModel, ConnectError> {
    use futures::StreamExt;
    use futures::future::try_join_all;

    let mut lr = LinearRegression::new();
    if let Some(reg) = param_f64(params, "regParam") {
        lr = lr.with_reg_param(reg).map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
        lr = lr.with_fit_intercept(fit_intercept);
    }
    if let Some(standardization) = param_bool(params, "standardization") {
        lr = lr.with_standardization(standardization);
    }
    let schema = query.arrow_schema();
    let feat_idx = schema.index_of(features_col)?;
    let label_idx = schema.index_of(label_col)?;
    let weight_col = param_string(params, "weightCol").filter(|s| !s.is_empty());
    let weight_idx = weight_col
        .as_deref()
        .map(|col| schema.index_of(col))
        .transpose()?;
    let fit_intercept = lr.fit_intercept();
    let label_name = label_col.to_owned();
    let weight_name = weight_col.unwrap_or_default();

    let streams = query
        .execute_stream_partitioned()
        .await
        .map_err(ConnectError::Sql)?;
    let tasks = streams.into_iter().map(|mut stream| {
        let label_name = label_name.clone();
        let weight_name = weight_name.clone();
        async move {
            let mut summary = LinearRegressionPartitionSummary::new(fit_intercept);
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(ConnectError::Sql)?;
                let feat_col = batch.column(feat_idx);
                let lbl_col = batch.column(label_idx);
                let w_col = weight_idx.map(|idx| batch.column(idx));
                for row in 0..batch.num_rows() {
                    let vec = arrow_row_to_ml_vector(feat_col, row)?;
                    let label = scalar_label_from_column(lbl_col, row, &label_name)?;
                    let weight = match w_col {
                        Some(col) => scalar_label_from_column(col, row, &weight_name)?,
                        None => 1.0,
                    };
                    summary
                        .push(&vec, label, weight)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
            }
            Ok::<_, ConnectError>(summary)
        }
    });
    let summaries = try_join_all(tasks).await?;
    let mut merged = LinearRegressionPartitionSummary::new(fit_intercept);
    for summary in &summaries {
        merged
            .merge(summary)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    merged.finalize(&lr).map_err(|e| sql_exec_err(e.to_string()))
}

async fn distributed_fit_naive_bayes(
    query: &NativeQuery,
    features_col: &str,
    label_col: &str,
    params: Option<&proto::MlParams>,
) -> Result<NaiveBayesModel, ConnectError> {
    use futures::StreamExt;
    use futures::future::try_join_all;

    let mut config = NaiveBayesConfig::default();
    if let Some(model_type) = param_string(params, "modelType") {
        let parsed = NaiveBayesModelType::from_name(&model_type).ok_or_else(|| {
            ConnectError::UnsupportedPlan(format!(
                "NaiveBayes modelType {model_type:?} is invalid (expected multinomial, bernoulli, complement, or gaussian)"
            ))
        })?;
        config = config.with_model_type(parsed);
    }
    if let Some(smoothing) = param_f64(params, "smoothing") {
        config = config
            .with_smoothing(smoothing)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    let schema = query.arrow_schema();
    let feat_idx = schema.index_of(features_col)?;
    let label_idx = schema.index_of(label_col)?;
    let label_name = label_col.to_owned();

    let streams = query
        .execute_stream_partitioned()
        .await
        .map_err(ConnectError::Sql)?;
    let tasks = streams.into_iter().map(|mut stream| {
        let config = config.clone();
        let label_name = label_name.clone();
        async move {
            let mut stats =
                NaiveBayesPartitionStats::new(config).map_err(|e| sql_exec_err(e.to_string()))?;
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(ConnectError::Sql)?;
                let feat_col = batch.column(feat_idx);
                let lbl_col = batch.column(label_idx);
                for row in 0..batch.num_rows() {
                    let vec = arrow_row_to_ml_vector(feat_col, row)?;
                    let label = scalar_label_from_column(lbl_col, row, &label_name)?;
                    stats
                        .push(&vec, label)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
            }
            Ok::<_, ConnectError>(stats)
        }
    });
    let parts = try_join_all(tasks).await?;
    let mut merged =
        NaiveBayesPartitionStats::new(config).map_err(|e| sql_exec_err(e.to_string()))?;
    for part in parts {
        merged
            .merge(part)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    merged.finalize().map_err(|e| sql_exec_err(e.to_string()))
}

async fn distributed_fit_kmeans(
    query: &NativeQuery,
    features_col: &str,
    params: Option<&proto::MlParams>,
) -> Result<KMeansModel, ConnectError> {
    use futures::StreamExt;
    use futures::future::try_join_all;

    let k = param_usize(params, "k").unwrap_or(2);
    let mut config = KMeansConfig::new(k).map_err(|e| sql_exec_err(e.to_string()))?;
    if let Some(distance) = param_string(params, "distanceMeasure") {
        let measure = KMeansDistanceMeasure::from_name(&distance).ok_or_else(|| {
            ConnectError::UnsupportedPlan(format!(
                "KMeans distanceMeasure {distance:?} is invalid (expected euclidean or cosine)"
            ))
        })?;
        config = config.with_distance_measure(measure);
    }
    if let Some(max_iter) = param_usize(params, "maxIter") {
        config = config
            .with_max_iterations(max_iter)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    if let Some(tol) = param_f64(params, "tol") {
        config = config
            .with_tolerance(tol)
            .map_err(|e| sql_exec_err(e.to_string()))?;
    }
    let seed = param_i64(params, "seed").unwrap_or_else(|| {
        "org.apache.spark.ml.clustering.KMeans"
            .encode_utf16()
            .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c))) as i64
    });
    config = config.with_seed(seed as u64);
    let random = param_string(params, "initMode")
        .is_some_and(|m| m.eq_ignore_ascii_case("random"));
    config = config.with_init(random, param_usize(params, "initSteps").unwrap_or(2));
    config = config.with_partitions(std::thread::available_parallelism().map_or(1, |n| n.get()));

    let schema = query.arrow_schema();
    let feat_idx = schema.index_of(features_col)?;
    let measure = config.distance_measure();
    let max_init_per_partition = 4096usize.max(k.saturating_mul(64));

    // Pass 1: bounded per-partition sample for seeded k-means|| / random initialization.
    let init_streams = query
        .execute_stream_partitioned()
        .await
        .map_err(ConnectError::Sql)?;
    let init_tasks = init_streams.into_iter().enumerate().map(|(pid, mut stream)| {
        let seed_u64 = config.seed();
        async move {
            let mut sample = KMeansInitPartitionSample::new(pid, seed_u64, max_init_per_partition);
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(ConnectError::Sql)?;
                let feat_col = batch.column(feat_idx);
                for row in 0..batch.num_rows() {
                    let vec = arrow_row_to_ml_vector(feat_col, row)?;
                    sample.push(&vec).map_err(|e| sql_exec_err(e.to_string()))?;
                }
            }
            Ok::<_, ConnectError>(sample)
        }
    });
    let init_parts = try_join_all(init_tasks).await?;
    let (dim, _total_rows, mut centroids) =
        KMeansInitPartitionSample::init_centroids(init_parts, &config)
            .map_err(|e| sql_exec_err(e.to_string()))?;

    // Iterative streaming partition-parallel Lloyd steps (O(k * d) per partition).
    let mut iterations = 0usize;
    let effective_k = centroids.len();
    for iteration in 0..config.max_iterations() {
        let streams = query
            .execute_stream_partitioned()
            .await
            .map_err(ConnectError::Sql)?;
        let shared_centroids = Arc::new(centroids.clone());
        let tasks = streams.into_iter().map(|mut stream| {
            let c = Arc::clone(&shared_centroids);
            async move {
                let mut stats = KMeansPartitionStats::new(effective_k, dim, measure);
                while let Some(batch) = stream.next().await {
                    let batch = batch.map_err(ConnectError::Sql)?;
                    let feat_col = batch.column(feat_idx);
                    for row in 0..batch.num_rows() {
                        let vec = arrow_row_to_ml_vector(feat_col, row)?;
                        stats.push(&vec, &c).map_err(|e| sql_exec_err(e.to_string()))?;
                    }
                }
                Ok::<_, ConnectError>(stats)
            }
        });
        let part_stats = try_join_all(tasks).await?;
        let mut merged = KMeansPartitionStats::new(effective_k, dim, measure);
        for ps in &part_stats {
            merged.merge(ps);
        }
        let (updated, largest_movement) = merged
            .next_centroids(&centroids)
            .map_err(|e| sql_exec_err(e.to_string()))?;
        centroids = updated;
        iterations = iteration + 1;
        if largest_movement <= config.tolerance() {
            break;
        }
    }

    // Final streaming cost pass against converged centroids.
    let cost_streams = query
        .execute_stream_partitioned()
        .await
        .map_err(ConnectError::Sql)?;
    let final_centroids = Arc::new(centroids.clone());
    let cost_tasks = cost_streams.into_iter().map(|mut stream| {
        let c = Arc::clone(&final_centroids);
        async move {
            let mut stats = KMeansPartitionStats::new(effective_k, dim, measure);
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(ConnectError::Sql)?;
                let feat_col = batch.column(feat_idx);
                for row in 0..batch.num_rows() {
                    let vec = arrow_row_to_ml_vector(feat_col, row)?;
                    stats.push(&vec, &c).map_err(|e| sql_exec_err(e.to_string()))?;
                }
            }
            Ok::<_, ConnectError>(stats.cost())
        }
    });
    let total_cost: f64 = try_join_all(cost_tasks).await?.into_iter().sum();

    KMeansPartitionStats::finalize_model(&config, centroids, iterations, total_cost)
        .map_err(|e| sql_exec_err(e.to_string()))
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
        let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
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
            let mut tokens = Vec::with_capacity(strings.len());
            for i in 0..strings.len() {
                if strings.is_null(i) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "ML input column {column:?} contains a null token"
                    )));
                }
                tokens.push(strings.value(i).to_string());
            }
            out.push(Some(tokens));
        }
    }
    Ok(out)
}

fn extract_count_vectorizer_documents(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<Vec<String>>, ConnectError> {
    extract_string_list_col(schema, batches, column)?
        .into_iter()
        .enumerate()
        .map(|(row, document)| {
            document.ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "ML input column {column:?} contains a null document array at row {row}"
                ))
            })
        })
        .collect()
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
    let values_array = StringArray::from(flat.iter().map(|v| v.as_deref()).collect::<Vec<_>>());
    let validity_buffer = datafusion::arrow::buffer::BooleanBuffer::from(validity);
    let null_buffer = if validity_buffer.iter().all(|v| v) {
        None
    } else {
        Some(datafusion::arrow::buffer::NullBuffer::new(validity_buffer))
    };
    Arc::new(ListArray::new(
        Arc::new(Field::new("element", ArrowDataType::Utf8, true)),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(values_array) as ArrayRef,
        null_buffer,
    ))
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
                ScalarValue::Float64(None) => None,
                ScalarValue::Float32(Some(v)) => Some(f64::from(v)),
                ScalarValue::Float32(None) => None,
                ScalarValue::Int64(Some(v)) => Some(v as f64),
                ScalarValue::Int64(None) => None,
                ScalarValue::Int32(Some(v)) => Some(f64::from(v)),
                ScalarValue::Int32(None) => None,
                ScalarValue::Null => None,
                _ => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "ML input column {column:?} must be numeric"
                    )));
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

fn extract_string_frequencies(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    label_column: &str,
    frequency_column: &str,
) -> Result<Vec<(String, u64)>, ConnectError> {
    let labels_index = schema.index_of(label_column)?;
    let frequency_index = schema.index_of(frequency_column)?;
    let mut out = Vec::new();
    for batch in batches {
        let labels = batch
            .column(labels_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan("StringIndexer grouped input must remain Utf8".into())
            })?;
        for row in 0..batch.num_rows() {
            if labels.is_null(row) {
                continue;
            }
            let frequency = ScalarValue::try_from_array(batch.column(frequency_index), row)
                .map_err(ConnectError::Sql)?;
            let frequency = match frequency {
                ScalarValue::UInt64(Some(value)) => value,
                ScalarValue::Int64(Some(value)) => u64::try_from(value).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "StringIndexer frequency count cannot be negative".into(),
                    )
                })?,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "StringIndexer grouped frequency must be an integer count, received {other:?}"
                    )));
                }
            };
            out.push((labels.value(row).to_string(), frequency));
        }
    }
    Ok(out)
}

#[derive(Debug)]
struct CountVectorizerStatistics {
    document_count: u64,
    term_counts: Vec<(String, u64, u64)>,
}

fn extract_count_result(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    count_column: &str,
) -> Result<u64, ConnectError> {
    let index = schema.index_of(count_column)?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "CountVectorizer document count aggregate returned no row".into(),
            )
        })?;
    let count = ScalarValue::try_from_array(batch.column(index), 0).map_err(ConnectError::Sql)?;
    match count {
        ScalarValue::UInt64(Some(value)) => Ok(value),
        ScalarValue::Int64(Some(value)) => u64::try_from(value).map_err(|_| {
            ConnectError::UnsupportedPlan("CountVectorizer document count is negative".into())
        }),
        other => Err(ConnectError::UnsupportedPlan(format!(
            "CountVectorizer document count must be an integer, received {other:?}"
        ))),
    }
}

fn reject_null_string_frequency_keys(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    label_column: &str,
    input_column: &str,
) -> Result<(), ConnectError> {
    let index = schema.index_of(label_column)?;
    for batch in batches {
        let labels = batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "CountVectorizer grouped input must remain Utf8".into(),
                )
            })?;
        if (0..labels.len()).any(|row| labels.is_null(row)) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "ML input column {input_column:?} contains a null token"
            )));
        }
    }
    Ok(())
}

async fn distributed_count_vectorizer_statistics(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<CountVectorizerStatistics>, ConnectError> {
    let schema = query.arrow_schema();
    let input_index = schema.index_of(input_column)?;
    let element_type = match schema.field(input_index).data_type() {
        ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Utf8 => {
            element.data_type()
        }
        _ => return Ok(None),
    };
    debug_assert_eq!(element_type, &ArrowDataType::Utf8);

    const TOKEN_COLUMN: &str = "__spark_rust_count_vectorizer_token";
    const COUNT_COLUMN: &str = "__spark_rust_count_vectorizer_count";
    const UNIQUE_DOCUMENT_TOKENS: &str = "__spark_rust_count_vectorizer_unique_tokens";
    const DOCUMENT_COUNT: &str = "__spark_rust_count_vectorizer_document_count";
    const NULL_DOCUMENT_COUNT: &str = "__spark_rust_count_vectorizer_null_document_count";
    let unnest_options = || {
        datafusion::common::UnnestOptions::new()
            .with_null_handling(datafusion::common::NullHandling::Drop)
    };

    let null_documents = query
        .filter(col(input_column).is_null())
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(NULL_DOCUMENT_COUNT)],
        )
        .map_err(ConnectError::Sql)?;
    let null_document_schema = null_documents.arrow_schema();
    let null_document_batches = null_documents.collect().await.map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_document_schema,
        &null_document_batches,
        NULL_DOCUMENT_COUNT,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "ML input column {input_column:?} contains a null document array"
        )));
    }

    let term_rows = query
        .unnest_column_with_options(input_column, unnest_options())
        .map_err(ConnectError::Sql)?;
    let term_counts = term_rows
        .aggregate(
            vec![col(input_column).alias(TOKEN_COLUMN)],
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let term_schema = term_counts.arrow_schema();
    let term_batches = term_counts.collect().await.map_err(ConnectError::Sql)?;
    reject_null_string_frequency_keys(&term_schema, &term_batches, TOKEN_COLUMN, input_column)?;
    let term_frequencies =
        extract_string_frequencies(&term_schema, &term_batches, TOKEN_COLUMN, COUNT_COLUMN)?;

    let distinct_tokens = session
        .call_native_function("array_distinct", vec![col(input_column)])
        .map_err(ConnectError::Sql)?;
    let unique_rows = query
        .with_column(UNIQUE_DOCUMENT_TOKENS, distinct_tokens)
        .map_err(ConnectError::Sql)?
        .unnest_column_with_options(UNIQUE_DOCUMENT_TOKENS, unnest_options())
        .map_err(ConnectError::Sql)?;
    let document_frequencies = unique_rows
        .aggregate(
            vec![col(UNIQUE_DOCUMENT_TOKENS).alias(TOKEN_COLUMN)],
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let document_frequency_schema = document_frequencies.arrow_schema();
    let document_frequency_batches = document_frequencies
        .collect()
        .await
        .map_err(ConnectError::Sql)?;
    let document_frequencies = extract_string_frequencies(
        &document_frequency_schema,
        &document_frequency_batches,
        TOKEN_COLUMN,
        COUNT_COLUMN,
    )?
    .into_iter()
    .collect::<std::collections::HashMap<_, _>>();

    let document_counts = query
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(DOCUMENT_COUNT)],
        )
        .map_err(ConnectError::Sql)?;
    let document_count_schema = document_counts.arrow_schema();
    let document_count_batches = document_counts.collect().await.map_err(ConnectError::Sql)?;
    let document_count = extract_count_result(
        &document_count_schema,
        &document_count_batches,
        DOCUMENT_COUNT,
    )?;

    let mut term_counts = Vec::with_capacity(term_frequencies.len());
    for (token, term_frequency) in term_frequencies {
        let document_frequency = document_frequencies.get(&token).copied().ok_or_else(|| {
            ConnectError::UnsupportedPlan(format!(
                "CountVectorizer token {token:?} has no document-frequency aggregate"
            ))
        })?;
        term_counts.push((token, term_frequency, document_frequency));
    }
    Ok(Some(CountVectorizerStatistics {
        document_count,
        term_counts,
    }))
}

#[derive(Debug)]
struct IdfStatistics {
    vector_size: usize,
    document_count: u64,
    document_frequencies: Vec<(usize, u64)>,
}

#[derive(Debug)]
struct MaxAbsStatistics {
    max_abs: Vec<f64>,
}

#[derive(Debug)]
struct MinMaxStatistics {
    minima: Vec<f64>,
    maxima: Vec<f64>,
}

#[derive(Debug)]
struct VectorSummaryStatistics {
    minima: Vec<f64>,
    maxima: Vec<f64>,
    nan_dimensions: Vec<usize>,
    means: Vec<f64>,
    standard_deviations: Vec<f64>,
}

#[derive(Debug)]
struct StandardScalerStatistics {
    means: Vec<f64>,
    standard_deviations: Vec<f64>,
}

async fn distributed_idf_statistics(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<IdfStatistics>, ConnectError> {
    const SIZE_COLUMN: &str = "__spark_rust_idf_vector_size";
    const INDEX_COLUMN: &str = "__spark_rust_idf_dimension";
    const VALUE_COLUMN: &str = "__spark_rust_idf_value";
    const MIN_SIZE_COLUMN: &str = "__spark_rust_idf_min_size";
    const MAX_SIZE_COLUMN: &str = "__spark_rust_idf_max_size";
    const DIMENSION_COLUMN: &str = "__spark_rust_idf_dimension_result";
    const COUNT_COLUMN: &str = "__spark_rust_idf_document_frequency";

    let schema = query.arrow_schema();
    let input_index = schema.index_of(input_column)?;
    let input_type = schema.field(input_index).data_type();
    let (size_expr, index_expr, values_expr, sparse_indices_missing) = match input_type {
        ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Float64 => {
            let size = session
                .call_native_function("size", vec![col(input_column)])
                .map_err(ConnectError::Sql)?;
            let indices = session
                .call_native_function("range", vec![lit(0_i64), size.clone()])
                .map_err(ConnectError::Sql)?;
            (size, indices, col(input_column), None)
        }
        ArrowDataType::Struct(fields) => {
            let Some(size_field) = fields.iter().find(|field| field.name() == "size") else {
                return Ok(None);
            };
            let Some(kind_field) = fields.iter().find(|field| field.name() == "type") else {
                return Ok(None);
            };
            let Some(indices_field) = fields.iter().find(|field| field.name() == "indices") else {
                return Ok(None);
            };
            let Some(values_field) = fields.iter().find(|field| field.name() == "values") else {
                return Ok(None);
            };
            if size_field.data_type() != &ArrowDataType::Int32
                || kind_field.data_type() != &ArrowDataType::Int8
                || !matches!(indices_field.data_type(), ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Int32)
                || !matches!(values_field.data_type(), ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Float64)
            {
                return Ok(None);
            }
            let get = |name: &str| {
                session
                    .call_native_function("get_field", vec![col(input_column), lit(name)])
                    .map_err(ConnectError::Sql)
            };
            let stored_size = get("size")?;
            let kind = get("type")?;
            let sparse_indices = get("indices")?;
            let values = get("values")?;
            let dense_size = session
                .call_native_function("size", vec![values.clone()])
                .map_err(ConnectError::Sql)?;
            let size =
                datafusion::logical_expr::expr_fn::when(kind.clone().eq(lit(1_i8)), dense_size)
                    .otherwise(stored_size)
                    .map_err(ConnectError::Sql)?;
            let dense_indices = session
                .call_native_function("range", vec![lit(0_i64), size.clone()])
                .map_err(ConnectError::Sql)?;
            let indices_i64_type =
                ArrowDataType::List(Arc::new(Field::new_list_field(ArrowDataType::Int64, true)));
            let sparse_indices_i64 =
                datafusion::logical_expr::Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(sparse_indices.clone()),
                    indices_i64_type,
                ));
            let indices =
                datafusion::logical_expr::expr_fn::when(kind.clone().eq(lit(1_i8)), dense_indices)
                    .otherwise(sparse_indices_i64)
                    .map_err(ConnectError::Sql)?;
            let sparse_indices_missing = kind.eq(lit(0_i8)).and(sparse_indices.is_null());
            (size, indices, values, Some(sparse_indices_missing))
        }
        _ => return Ok(None),
    };

    let null_documents = query
        .filter(col(input_column).is_null())
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_documents.arrow_schema(),
        &null_documents.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "IDF input column {input_column:?} contains a null vector"
        )));
    }

    let mut invalid_arrays = values_expr.clone().is_null();
    if let Some(missing_sparse_indices) = sparse_indices_missing {
        invalid_arrays = invalid_arrays.or(missing_sparse_indices);
    }
    let null_arrays = query
        .filter(invalid_arrays)
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_arrays.arrow_schema(),
        &null_arrays.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "IDF input column {input_column:?} contains a null vector component"
        )));
    }

    let sized = query
        .with_column(SIZE_COLUMN, size_expr)
        .map_err(ConnectError::Sql)?
        .with_column(INDEX_COLUMN, index_expr)
        .map_err(ConnectError::Sql)?
        .with_column(VALUE_COLUMN, values_expr)
        .map_err(ConnectError::Sql)?;
    let size_summary = sized
        .clone()
        .aggregate(
            Vec::new(),
            vec![
                aggregate_functions::min(col(SIZE_COLUMN)).alias(MIN_SIZE_COLUMN),
                aggregate_functions::max(col(SIZE_COLUMN)).alias(MAX_SIZE_COLUMN),
                aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN),
            ],
        )
        .map_err(ConnectError::Sql)?;
    let size_schema = size_summary.arrow_schema();
    let size_batches = size_summary.collect().await.map_err(ConnectError::Sql)?;
    let document_count = extract_count_result(&size_schema, &size_batches, COUNT_COLUMN)?;
    if document_count == 0 {
        return Err(ConnectError::UnsupportedPlan(
            "IDF requires at least one document".into(),
        ));
    }
    let min_size = extract_integer_result(&size_schema, &size_batches, MIN_SIZE_COLUMN)?;
    let max_size = extract_integer_result(&size_schema, &size_batches, MAX_SIZE_COLUMN)?;
    if min_size != max_size || min_size < 0 {
        return Err(ConnectError::UnsupportedPlan(format!(
            "IDF input vectors must have one non-negative size; observed {min_size}..{max_size}"
        )));
    }
    let vector_size = usize::try_from(min_size).map_err(|_| {
        ConnectError::UnsupportedPlan("IDF vector size exceeds this platform".into())
    })?;

    let unnest_options = || {
        datafusion::common::UnnestOptions::new()
            .with_null_handling(datafusion::common::NullHandling::Drop)
    };
    let expanded = sized
        .unnest_columns_with_options(&[INDEX_COLUMN, VALUE_COLUMN], unnest_options())
        .map_err(ConnectError::Sql)?;
    let null_elements = expanded
        .filter(col(INDEX_COLUMN).is_null().or(col(VALUE_COLUMN).is_null()))
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_elements.arrow_schema(),
        &null_elements.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "IDF input column {input_column:?} contains null vector elements"
        )));
    }

    let positive_values = expanded
        .filter(col(VALUE_COLUMN).gt(lit(0.0_f64)))
        .map_err(ConnectError::Sql)?;
    let frequencies = positive_values
        .aggregate(
            vec![col(INDEX_COLUMN).alias(DIMENSION_COLUMN)],
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let frequency_schema = frequencies.arrow_schema();
    let frequency_batches = frequencies.collect().await.map_err(ConnectError::Sql)?;
    let dimension_index = frequency_schema.index_of(DIMENSION_COLUMN)?;
    let frequency_index = frequency_schema.index_of(COUNT_COLUMN)?;
    let mut document_frequencies = Vec::new();
    for batch in &frequency_batches {
        for row in 0..batch.num_rows() {
            let dimension = ScalarValue::try_from_array(batch.column(dimension_index), row)
                .map_err(ConnectError::Sql)?;
            let dimension = match dimension {
                ScalarValue::Int64(Some(value)) => usize::try_from(value),
                ScalarValue::Int32(Some(value)) => usize::try_from(value),
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "IDF dimension aggregate returned {other:?}"
                    )));
                }
            }
            .map_err(|_| ConnectError::UnsupportedPlan("negative IDF dimension".into()))?;
            let frequency = ScalarValue::try_from_array(batch.column(frequency_index), row)
                .map_err(ConnectError::Sql)?;
            let frequency = match frequency {
                ScalarValue::UInt64(Some(value)) => value,
                ScalarValue::Int64(Some(value)) => u64::try_from(value)
                    .map_err(|_| ConnectError::UnsupportedPlan("negative IDF frequency".into()))?,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "IDF frequency aggregate returned {other:?}"
                    )));
                }
            };
            document_frequencies.push((dimension, frequency));
        }
    }
    document_frequencies.sort_unstable_by_key(|(dimension, _)| *dimension);
    Ok(Some(IdfStatistics {
        vector_size,
        document_count,
        document_frequencies,
    }))
}

async fn distributed_vector_summary(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<VectorSummaryStatistics>, ConnectError> {
    const SIZE_COLUMN: &str = "__spark_rust_vector_summary_size";
    const INDEX_COLUMN: &str = "__spark_rust_vector_summary_index";
    const VALUE_COLUMN: &str = "__spark_rust_vector_summary_value";
    const MIN_SIZE_COLUMN: &str = "__spark_rust_vector_summary_min_size";
    const MAX_SIZE_COLUMN: &str = "__spark_rust_vector_summary_max_size";
    const COUNT_COLUMN: &str = "__spark_rust_vector_summary_count";
    const DIMENSION_COLUMN: &str = "__spark_rust_vector_dimension";
    const MIN_COLUMN: &str = "__spark_rust_vector_minimum";
    const MAX_COLUMN: &str = "__spark_rust_vector_maximum";
    const OBSERVED_COLUMN: &str = "__spark_rust_vector_observed";
    const MEAN_COLUMN: &str = "__spark_rust_vector_mean";
    const STDDEV_COLUMN: &str = "__spark_rust_vector_stddev";

    let schema = query.arrow_schema();
    let input_index = schema.index_of(input_column)?;
    let input_type = schema.field(input_index).data_type();
    let (size_expr, index_expr, values_expr, invalid_components, invalid_kind) = match input_type {
        ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Float64 => {
            let size = session
                .call_native_function("size", vec![col(input_column)])
                .map_err(ConnectError::Sql)?;
            let indices = session
                .call_native_function("range", vec![lit(0_i64), size.clone()])
                .map_err(ConnectError::Sql)?;
            (size, indices, col(input_column), None, None)
        }
        ArrowDataType::Struct(fields) => {
            let Some(size_field) = fields.iter().find(|field| field.name() == "size") else {
                return Ok(None);
            };
            let Some(kind_field) = fields.iter().find(|field| field.name() == "type") else {
                return Ok(None);
            };
            let Some(indices_field) = fields.iter().find(|field| field.name() == "indices") else {
                return Ok(None);
            };
            let Some(values_field) = fields.iter().find(|field| field.name() == "values") else {
                return Ok(None);
            };
            if size_field.data_type() != &ArrowDataType::Int32
                || kind_field.data_type() != &ArrowDataType::Int8
                || !matches!(indices_field.data_type(), ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Int32)
                || !matches!(values_field.data_type(), ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Float64)
            {
                return Ok(None);
            }
            let get = |name: &str| {
                session
                    .call_native_function("get_field", vec![col(input_column), lit(name)])
                    .map_err(ConnectError::Sql)
            };
            let stored_size = get("size")?;
            let kind = get("type")?;
            let sparse_indices = get("indices")?;
            let values = get("values")?;
            let dense_size = session
                .call_native_function("size", vec![values.clone()])
                .map_err(ConnectError::Sql)?;
            let size =
                datafusion::logical_expr::expr_fn::when(kind.clone().eq(lit(1_i8)), dense_size)
                    .otherwise(stored_size)
                    .map_err(ConnectError::Sql)?;
            let dense_indices = session
                .call_native_function("range", vec![lit(0_i64), size.clone()])
                .map_err(ConnectError::Sql)?;
            let indices_i64_type =
                ArrowDataType::List(Arc::new(Field::new_list_field(ArrowDataType::Int64, true)));
            let sparse_indices_i64 =
                datafusion::logical_expr::Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(sparse_indices.clone()),
                    indices_i64_type,
                ));
            let indices =
                datafusion::logical_expr::expr_fn::when(kind.clone().eq(lit(1_i8)), dense_indices)
                    .otherwise(sparse_indices_i64)
                    .map_err(ConnectError::Sql)?;
            let indices_size = session
                .call_native_function("size", vec![sparse_indices.clone()])
                .map_err(ConnectError::Sql)?;
            let values_size = session
                .call_native_function("size", vec![values.clone()])
                .map_err(ConnectError::Sql)?;
            let invalid_sparse_components = kind.clone().eq(lit(0_i8)).and(
                sparse_indices
                    .is_null()
                    .or(indices_size.not_eq(values_size)),
            );
            let invalid_kind = kind
                .clone()
                .is_null()
                .or(kind.clone().not_eq(lit(0_i8)).and(kind.not_eq(lit(1_i8))));
            (
                size,
                indices,
                values.clone(),
                Some(values.is_null().or(invalid_sparse_components)),
                Some(invalid_kind),
            )
        }
        _ => return Ok(None),
    };

    let null_documents = query
        .filter(col(input_column).is_null())
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_documents.arrow_schema(),
        &null_documents.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "vector scaler input column {input_column:?} contains a null vector"
        )));
    }
    let invalid_sizes = query
        .filter(size_expr.clone().is_null())
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &invalid_sizes.arrow_schema(),
        &invalid_sizes.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "vector scaler input column {input_column:?} contains a missing vector size"
        )));
    }
    if let Some(invalid_kind) = invalid_kind {
        let invalid = query
            .filter(invalid_kind)
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        if extract_count_result(
            &invalid.arrow_schema(),
            &invalid.collect().await.map_err(ConnectError::Sql)?,
            COUNT_COLUMN,
        )? > 0
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "vector scaler input column {input_column:?} contains an unknown vector type"
            )));
        }
    }
    if let Some(invalid_components) = invalid_components {
        let invalid = query
            .filter(invalid_components)
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        if extract_count_result(
            &invalid.arrow_schema(),
            &invalid.collect().await.map_err(ConnectError::Sql)?,
            COUNT_COLUMN,
        )? > 0
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "vector scaler input column {input_column:?} contains invalid vector components"
            )));
        }
    }

    let sized = query
        .with_column(SIZE_COLUMN, size_expr)
        .map_err(ConnectError::Sql)?
        .with_column(INDEX_COLUMN, index_expr)
        .map_err(ConnectError::Sql)?
        .with_column(VALUE_COLUMN, values_expr)
        .map_err(ConnectError::Sql)?;
    let size_summary = sized
        .clone()
        .aggregate(
            Vec::new(),
            vec![
                aggregate_functions::min(col(SIZE_COLUMN)).alias(MIN_SIZE_COLUMN),
                aggregate_functions::max(col(SIZE_COLUMN)).alias(MAX_SIZE_COLUMN),
                aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN),
            ],
        )
        .map_err(ConnectError::Sql)?;
    let size_schema = size_summary.arrow_schema();
    let size_batches = size_summary.collect().await.map_err(ConnectError::Sql)?;
    if extract_count_result(&size_schema, &size_batches, COUNT_COLUMN)? == 0 {
        return Err(ConnectError::UnsupportedPlan(
            "vector scaler requires at least one vector".into(),
        ));
    }
    let min_size = extract_integer_result(&size_schema, &size_batches, MIN_SIZE_COLUMN)?;
    let max_size = extract_integer_result(&size_schema, &size_batches, MAX_SIZE_COLUMN)?;
    if min_size != max_size || min_size <= 0 {
        return Err(ConnectError::UnsupportedPlan(format!(
            "vector scaler input vectors must have one positive size; observed {min_size}..{max_size}"
        )));
    }
    let vector_size = usize::try_from(min_size).map_err(|_| {
        ConnectError::UnsupportedPlan("vector scaler size exceeds this platform".into())
    })?;

    let unnest_options = || {
        datafusion::common::UnnestOptions::new()
            .with_null_handling(datafusion::common::NullHandling::Drop)
    };
    let expanded = sized
        .unnest_columns_with_options(&[INDEX_COLUMN, VALUE_COLUMN], unnest_options())
        .map_err(ConnectError::Sql)?;
    let null_elements = expanded
        .clone()
        .filter(col(INDEX_COLUMN).is_null().or(col(VALUE_COLUMN).is_null()))
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &null_elements.arrow_schema(),
        &null_elements.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "vector scaler input column {input_column:?} contains null vector elements"
        )));
    }
    let size_i64 = datafusion::logical_expr::Expr::Cast(datafusion::logical_expr::Cast::new(
        Box::new(col(SIZE_COLUMN)),
        ArrowDataType::Int64,
    ));
    let invalid_indices = expanded
        .clone()
        .filter(
            col(INDEX_COLUMN)
                .lt(lit(0_i64))
                .or(col(INDEX_COLUMN).gt_eq(size_i64)),
        )
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    if extract_count_result(
        &invalid_indices.arrow_schema(),
        &invalid_indices.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )? > 0
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "vector scaler input column {input_column:?} contains an out-of-range sparse index"
        )));
    }

    let is_nan = session
        .call_native_function("isnan", vec![col(VALUE_COLUMN)])
        .map_err(ConnectError::Sql)?;
    let nan_dimensions_query = expanded
        .clone()
        .filter(is_nan.clone())
        .map_err(ConnectError::Sql)?
        .aggregate(
            vec![col(INDEX_COLUMN).alias(DIMENSION_COLUMN)],
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let nan_schema = nan_dimensions_query.arrow_schema();
    let nan_batches = nan_dimensions_query
        .collect()
        .await
        .map_err(ConnectError::Sql)?;
    let nan_dimension_index = nan_schema.index_of(DIMENSION_COLUMN)?;
    let mut nan_dimensions = Vec::new();
    for batch in &nan_batches {
        for row in 0..batch.num_rows() {
            let dimension = ScalarValue::try_from_array(batch.column(nan_dimension_index), row)
                .map_err(ConnectError::Sql)?;
            let dimension = match dimension {
                ScalarValue::Int64(Some(value)) => usize::try_from(value),
                ScalarValue::Int32(Some(value)) => usize::try_from(value),
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector dimension aggregate returned {other:?}"
                    )));
                }
            }
            .map_err(|_| ConnectError::UnsupportedPlan("negative vector dimension".into()))?;
            nan_dimensions.push(dimension);
        }
    }
    nan_dimensions.sort_unstable();

    let non_nan_values = expanded
        .filter(is_nan.not_eq(lit(true)))
        .map_err(ConnectError::Sql)?;
    let extrema = non_nan_values
        .aggregate(
            vec![col(INDEX_COLUMN).alias(DIMENSION_COLUMN)],
            vec![
                aggregate_functions::min(col(VALUE_COLUMN)).alias(MIN_COLUMN),
                aggregate_functions::max(col(VALUE_COLUMN)).alias(MAX_COLUMN),
                aggregate_functions::count(lit(1_i32)).alias(OBSERVED_COLUMN),
                aggregate_functions::avg(col(VALUE_COLUMN)).alias(MEAN_COLUMN),
                aggregate_functions::stddev(col(VALUE_COLUMN)).alias(STDDEV_COLUMN),
            ],
        )
        .map_err(ConnectError::Sql)?;
    let result_schema = extrema.arrow_schema();
    let result_batches = extrema.collect().await.map_err(ConnectError::Sql)?;
    let dimension_index = result_schema.index_of(DIMENSION_COLUMN)?;
    let minimum_index = result_schema.index_of(MIN_COLUMN)?;
    let maximum_index = result_schema.index_of(MAX_COLUMN)?;
    let observed_index = result_schema.index_of(OBSERVED_COLUMN)?;
    let mean_index = result_schema.index_of(MEAN_COLUMN)?;
    let stddev_index = result_schema.index_of(STDDEV_COLUMN)?;
    let document_count = extract_count_result(&size_schema, &size_batches, COUNT_COLUMN)?;
    let mut minima = vec![f64::INFINITY; vector_size];
    let mut maxima = vec![f64::NEG_INFINITY; vector_size];
    let mut means = vec![0.0; vector_size];
    let mut standard_deviations = vec![0.0; vector_size];
    let mut observed = vec![0_u64; vector_size];
    for batch in &result_batches {
        for row in 0..batch.num_rows() {
            let dimension = ScalarValue::try_from_array(batch.column(dimension_index), row)
                .map_err(ConnectError::Sql)?;
            let dimension = match dimension {
                ScalarValue::Int64(Some(value)) => usize::try_from(value),
                ScalarValue::Int32(Some(value)) => usize::try_from(value),
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector dimension aggregate returned {other:?}"
                    )));
                }
            }
            .map_err(|_| ConnectError::UnsupportedPlan("negative vector dimension".into()))?;
            if dimension >= vector_size {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "vector dimension {dimension} is outside vector size {vector_size}"
                )));
            }
            let minimum = ScalarValue::try_from_array(batch.column(minimum_index), row)
                .map_err(ConnectError::Sql)?;
            let minimum = match minimum {
                ScalarValue::Float64(Some(value)) if !value.is_nan() => value,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector minimum aggregate returned {other:?}"
                    )));
                }
            };
            let maximum = ScalarValue::try_from_array(batch.column(maximum_index), row)
                .map_err(ConnectError::Sql)?;
            let maximum = match maximum {
                ScalarValue::Float64(Some(value)) if !value.is_nan() => value,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector maximum aggregate returned {other:?}"
                    )));
                }
            };
            let count = ScalarValue::try_from_array(batch.column(observed_index), row)
                .map_err(ConnectError::Sql)?;
            let count = match count {
                ScalarValue::UInt64(Some(value)) => value,
                ScalarValue::Int64(Some(value)) => u64::try_from(value)
                    .map_err(|_| ConnectError::UnsupportedPlan("negative vector count".into()))?,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector count aggregate returned {other:?}"
                    )));
                }
            };
            let mean = ScalarValue::try_from_array(batch.column(mean_index), row)
                .map_err(ConnectError::Sql)?;
            let mean = match mean {
                ScalarValue::Float64(Some(value)) => value,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector mean aggregate returned {other:?}"
                    )));
                }
            };
            let stddev = ScalarValue::try_from_array(batch.column(stddev_index), row)
                .map_err(ConnectError::Sql)?;
            let stddev = match stddev {
                ScalarValue::Float64(Some(value)) => value,
                ScalarValue::Float64(None) => 0.0,
                other => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "vector standard deviation aggregate returned {other:?}"
                    )));
                }
            };
            minima[dimension] = minimum;
            maxima[dimension] = maximum;
            observed[dimension] = count;
            means[dimension] = mean;
            standard_deviations[dimension] = stddev;
        }
    }
    for dimension in 0..vector_size {
        if observed[dimension] > document_count {
            return Err(ConnectError::UnsupportedPlan(format!(
                "vector dimension {dimension} has {observed} values for {document_count} vectors",
                observed = observed[dimension]
            )));
        }
        if observed[dimension] < document_count {
            minima[dimension] = minima[dimension].min(0.0);
            maxima[dimension] = maxima[dimension].max(0.0);
        }
        let n = document_count as f64;
        let stored = observed[dimension] as f64;
        let implicit_zeros = (document_count - observed[dimension]) as f64;
        let stored_mean = means[dimension];
        let merged_mean = stored_mean * stored / n;
        let stored_m2 = if observed[dimension] > 1 {
            standard_deviations[dimension].powi(2) * (stored - 1.0)
        } else {
            0.0
        };
        let merged_m2 = stored_m2 + stored_mean.powi(2) * stored * implicit_zeros / n;
        means[dimension] = merged_mean;
        standard_deviations[dimension] = if document_count > 1 {
            (merged_m2 / (n - 1.0)).max(0.0).sqrt()
        } else {
            0.0
        };
    }
    Ok(Some(VectorSummaryStatistics {
        minima,
        maxima,
        nan_dimensions,
        means,
        standard_deviations,
    }))
}

async fn distributed_max_abs_statistics(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<MaxAbsStatistics>, ConnectError> {
    let Some(summary) = distributed_vector_summary(session, query, input_column).await? else {
        return Ok(None);
    };
    let max_abs = summary
        .minima
        .iter()
        .zip(&summary.maxima)
        .map(|(&minimum, &maximum)| minimum.abs().max(maximum.abs()))
        .collect();
    Ok(Some(MaxAbsStatistics { max_abs }))
}

async fn distributed_minmax_statistics(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<MinMaxStatistics>, ConnectError> {
    let Some(summary) = distributed_vector_summary(session, query, input_column).await? else {
        return Ok(None);
    };
    if let Some(index) = summary.nan_dimensions.first() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "MinMaxScaler input contains a non-finite value at dimension {index}"
        )));
    }
    Ok(Some(MinMaxStatistics {
        minima: summary.minima,
        maxima: summary.maxima,
    }))
}

async fn distributed_standard_scaler_statistics(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<Option<StandardScalerStatistics>, ConnectError> {
    let Some(summary) = distributed_vector_summary(session, query, input_column).await? else {
        return Ok(None);
    };
    if let Some(index) = summary.nan_dimensions.first() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "StandardScaler input contains a non-finite value at dimension {index}"
        )));
    }
    for index in 0..summary.means.len() {
        if !summary.minima[index].is_finite()
            || !summary.maxima[index].is_finite()
            || !summary.means[index].is_finite()
            || !summary.standard_deviations[index].is_finite()
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "StandardScaler statistics are non-finite at dimension {index}"
            )));
        }
    }
    Ok(Some(StandardScalerStatistics {
        means: summary.means,
        standard_deviations: summary.standard_deviations,
    }))
}

async fn distributed_quantile_splits(
    session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
    num_buckets: usize,
    relative_error: f64,
) -> Result<Option<Vec<f64>>, ConnectError> {
    const COUNT_COLUMN: &str = "__spark_rust_quantile_valid_count";
    const SPLITS_COLUMN: &str = "__spark_rust_quantile_splits";
    const MAX_DISTRIBUTED_VALUES: u64 = 1_000_000;
    const MAX_DISTRIBUTED_BUCKETS: usize = 100_000;

    let schema = query.arrow_schema();
    let input_index = schema.index_of(input_column)?;
    let input_type = schema.field(input_index).data_type();
    if !matches!(
        input_type,
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Float16
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _)
    ) {
        return Ok(None);
    }

    // QuantileDiscretizer omits null and NaN values while fitting. Cast first
    // so integral/decimal inputs use the same Double quantiles as Spark ML.
    let value = Expr::Cast(datafusion::logical_expr::Cast::new(
        Box::new(col(input_column)),
        ArrowDataType::Float64,
    ));
    let not_nan = Expr::Not(Box::new(
        datafusion::functions::math::isnan().call(vec![value.clone()]),
    ));
    let valid = query.filter(not_nan).map_err(ConnectError::Sql)?;
    let count_query = valid
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let valid_count = extract_count_result(
        &count_query.arrow_schema(),
        &count_query.collect().await.map_err(ConnectError::Sql)?,
        COUNT_COLUMN,
    )?;

    // The registered Spark GK UDAF stores up to one million values per
    // aggregate state. Preserve current behavior for larger inputs or huge
    // bucket requests by falling back to the established local fitter.
    if valid_count > MAX_DISTRIBUTED_VALUES || num_buckets > MAX_DISTRIBUTED_BUCKETS {
        return Ok(None);
    }

    let state = session.session_state();
    let Some(udaf) = state
        .aggregate_functions()
        .get("approx_percentile")
        .cloned()
    else {
        return Err(ConnectError::UnsupportedPlan(
            "Spark approx_percentile UDAF is not registered for distributed QuantileDiscretizer"
                .into(),
        ));
    };
    let probabilities = (1..num_buckets)
        .map(|bucket| ScalarValue::Float64(Some(bucket as f64 / num_buckets as f64)))
        .collect::<Vec<_>>();
    let probability_list = ScalarValue::List(ScalarValue::new_list(
        &probabilities,
        &ArrowDataType::Float64,
        false,
    ));
    let accuracy = if relative_error == 0.0 {
        1_000_000_000_u64
    } else {
        (1.0 / relative_error).ceil().clamp(1.0, 1_000_000_000.0) as u64
    };
    let expression = udaf
        .call(vec![
            value,
            lit(probability_list),
            lit(ScalarValue::UInt64(Some(accuracy))),
        ])
        .alias(SPLITS_COLUMN);
    let quantile_query = valid
        .aggregate(Vec::new(), vec![expression])
        .map_err(ConnectError::Sql)?;
    let result_batches = quantile_query.collect().await.map_err(ConnectError::Sql)?;
    let result_index = quantile_query.arrow_schema().index_of(SPLITS_COLUMN)?;
    let Some(batch) = result_batches.iter().find(|batch| batch.num_rows() > 0) else {
        return Ok(Some(Vec::new()));
    };
    let result =
        ScalarValue::try_from_array(batch.column(result_index), 0).map_err(ConnectError::Sql)?;
    let ScalarValue::List(list) = result else {
        return Err(ConnectError::UnsupportedPlan(format!(
            "distributed QuantileDiscretizer aggregate returned {result:?}, expected a quantile list"
        )));
    };
    if list.is_null(0) {
        return Ok(Some(Vec::new()));
    }
    let values = list.value(0);
    let values = values
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "distributed QuantileDiscretizer aggregate did not return Float64 quantiles".into(),
            )
        })?;
    Ok(Some(values.iter().flatten().collect()))
}

fn extract_integer_result(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<i64, ConnectError> {
    let index = schema.index_of(column)?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan("IDF size aggregate returned no row".into())
        })?;
    let value = ScalarValue::try_from_array(batch.column(index), 0).map_err(ConnectError::Sql)?;
    match value {
        ScalarValue::Int8(Some(value)) => Ok(i64::from(value)),
        ScalarValue::Int16(Some(value)) => Ok(i64::from(value)),
        ScalarValue::Int32(Some(value)) => Ok(i64::from(value)),
        ScalarValue::Int64(Some(value)) => Ok(value),
        ScalarValue::UInt64(Some(value)) => i64::try_from(value)
            .map_err(|_| ConnectError::UnsupportedPlan("IDF size exceeds i64".into())),
        other => Err(ConnectError::UnsupportedPlan(format!(
            "IDF size aggregate returned {other:?}"
        ))),
    }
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

async fn distributed_one_hot_category_size(
    _session: &NativeSession,
    query: &NativeQuery,
    input_column: &str,
) -> Result<usize, ConnectError> {
    const INVALID_COUNT_COLUMN: &str = "__spark_rust_one_hot_invalid_fit_count";
    const MAX_INDEX_COLUMN: &str = "__spark_rust_one_hot_max_index";

    let schema = query.arrow_schema();
    let input_index = schema.index_of(input_column)?;
    if !matches!(
        schema.field(input_index).data_type(),
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Float16
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Decimal32(_, _)
            | ArrowDataType::Decimal64(_, _)
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _)
    ) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "OneHotEncoder input column {input_column:?} must be numeric"
        )));
    }

    let value = datafusion::logical_expr::expr_fn::cast(col(input_column), ArrowDataType::Float64);
    let is_nan = datafusion::functions::math::isnan().call(vec![value.clone()]);
    let is_fractional = value
        .clone()
        .not_eq(datafusion::functions::math::expr_fn::floor(value.clone()));
    let invalid = value
        .clone()
        .is_null()
        .or(is_nan)
        .or(value.clone().lt(lit(0.0_f64)))
        .or(is_fractional)
        .or(value.clone().gt(lit(i32::MAX as f64)));
    let invalid_query = query
        .filter(invalid)
        .map_err(ConnectError::Sql)?
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::count(lit(1_i32)).alias(INVALID_COUNT_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let invalid_count = extract_count_result(
        &invalid_query.arrow_schema(),
        &invalid_query.collect().await.map_err(ConnectError::Sql)?,
        INVALID_COUNT_COLUMN,
    )?;
    if invalid_count > 0 {
        return Err(sql_exec_err(format!(
            "OneHotEncoder fit input {input_column:?} contains null, NaN, a negative value, a fractional category, or an index overflow"
        )));
    }

    let max_query = query
        .aggregate(
            Vec::new(),
            vec![aggregate_functions::max(value).alias(MAX_INDEX_COLUMN)],
        )
        .map_err(ConnectError::Sql)?;
    let max_schema = max_query.arrow_schema();
    let max_batches = max_query.collect().await.map_err(ConnectError::Sql)?;
    let Some(batch) = max_batches.iter().find(|batch| batch.num_rows() > 0) else {
        return Ok(1);
    };
    let max_value =
        ScalarValue::try_from_array(batch.column(max_schema.index_of(MAX_INDEX_COLUMN)?), 0)
            .map_err(ConnectError::Sql)?;
    let Some(max_index) = (match max_value {
        ScalarValue::Float64(value) => value,
        other => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "OneHotEncoder max aggregate must be Float64, received {other:?}"
            )));
        }
    }) else {
        // Spark starts its empty category maximum at zero, yielding one size.
        return Ok(1);
    };
    let category_size = (max_index as i64)
        .checked_add(1)
        .and_then(|size| usize::try_from(size).ok())
        .filter(|size| *size > 0 && *size <= i32::MAX as usize)
        .ok_or_else(|| sql_exec_err("OneHotEncoder category size exceeds INT32".into()))?;
    Ok(category_size)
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
        let is_string_indexer = estimator.name == "org.apache.spark.ml.feature.StringIndexer";
        let is_count_vectorizer = estimator.name == "org.apache.spark.ml.feature.CountVectorizer";
        let is_idf = estimator.name == "org.apache.spark.ml.feature.IDF";
        let is_max_abs_scaler = estimator.name == "org.apache.spark.ml.feature.MaxAbsScaler";
        let is_minmax_scaler = estimator.name == "org.apache.spark.ml.feature.MinMaxScaler";
        let is_standard_scaler = estimator.name == "org.apache.spark.ml.feature.StandardScaler";
        let is_quantile_discretizer =
            estimator.name == "org.apache.spark.ml.feature.QuantileDiscretizer";
        let is_one_hot_encoder = estimator.name == "org.apache.spark.ml.feature.OneHotEncoder";
        let query = self.plan_relation(dataset).await?;
        let schema = query.arrow_schema();
        if let Some(model) = self.ml_fit_column_estimator(&estimator.name, &query, params).await? {
            return self.ml_fitted_result(estimator, fit, model);
        }
        // Streaming partition-parallel training (no driver Vec<MlVector> materialization).
        match estimator.name.as_str() {
            "org.apache.spark.ml.regression.LinearRegression" => {
                let model = distributed_fit_linear_regression(
                    &query,
                    &features_col,
                    &label_col,
                    params,
                )
                .await?;
                return self.ml_fitted_result(estimator, fit, FittedMlModel::LinearRegression(model));
            }
            "org.apache.spark.ml.classification.NaiveBayes" => {
                let model =
                    distributed_fit_naive_bayes(&query, &features_col, &label_col, params).await?;
                return self.ml_fitted_result(estimator, fit, FittedMlModel::NaiveBayes(model));
            }
            "org.apache.spark.ml.clustering.KMeans" => {
                let model = distributed_fit_kmeans(&query, &features_col, params).await?;
                return self.ml_fitted_result(estimator, fit, FittedMlModel::KMeans(model));
            }
            _ => {}
        }
        let mut count_vectorizer_statistics = None;
        let mut idf_statistics = None;
        let mut max_abs_statistics = None;
        let mut minmax_statistics = None;
        let mut standard_scaler_statistics = None;
        let mut quantile_splits = None;
        let mut one_hot_category_sizes = None;
        let (batches, string_indexer_frequencies) = if is_string_indexer {
            const LABEL_COLUMN: &str = "__spark_rust_string_indexer_label";
            const FREQUENCY_COLUMN: &str = "__spark_rust_string_indexer_frequency";
            let input_cols = match param_string_list(params, "inputCols") {
                Some(cols) if !cols.is_empty() => cols,
                _ => vec![param_string(params, "inputCol").unwrap_or_else(|| "input".into())],
            };
            let mut all = Vec::with_capacity(input_cols.len());
            for input_col in &input_cols {
                let input_index = schema.index_of(input_col)?;
                if schema.field(input_index).data_type() != &ArrowDataType::Utf8 {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "ML StringIndexer input column {input_col:?} must be Utf8"
                    )));
                }
                let grouped = query
                    .clone()
                    .aggregate(
                        vec![col(input_col).alias(LABEL_COLUMN)],
                        vec![aggregate_functions::count(lit(1_i32)).alias(FREQUENCY_COLUMN)],
                    )
                    .map_err(ConnectError::Sql)?;
                let grouped_schema = grouped.arrow_schema();
                let grouped_batches = grouped.collect().await.map_err(ConnectError::Sql)?;
                all.push(extract_string_frequencies(
                    &grouped_schema,
                    &grouped_batches,
                    LABEL_COLUMN,
                    FREQUENCY_COLUMN,
                )?);
            }
            (Vec::new(), all)
        } else if is_count_vectorizer {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "words".into());
            count_vectorizer_statistics =
                distributed_count_vectorizer_statistics(&self.sql, &query, &input_col).await?;
            if count_vectorizer_statistics.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_idf {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "featuresTF".into());
            idf_statistics = distributed_idf_statistics(&self.sql, &query, &input_col).await?;
            if idf_statistics.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_max_abs_scaler {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
            max_abs_statistics =
                distributed_max_abs_statistics(&self.sql, &query, &input_col).await?;
            if max_abs_statistics.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_minmax_scaler {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "features".into());
            minmax_statistics =
                distributed_minmax_statistics(&self.sql, &query, &input_col).await?;
            if minmax_statistics.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_standard_scaler {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "features".into());
            standard_scaler_statistics =
                distributed_standard_scaler_statistics(&self.sql, &query, &input_col).await?;
            if standard_scaler_statistics.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_quantile_discretizer {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
            quantile_splits = distributed_quantile_splits(
                &self.sql,
                &query,
                &input_col,
                param_usize(params, "numBuckets").unwrap_or(2),
                param_f64(params, "relativeError").unwrap_or(0.001),
            )
            .await?;
            if quantile_splits.is_some() {
                (Vec::new(), Vec::new())
            } else {
                (
                    query.collect().await.map_err(ConnectError::Sql)?,
                    Vec::new(),
                )
            }
        } else if is_one_hot_encoder {
            let input_cols = one_hot_columns(params, "inputCols", "inputCol", &[])?;
            let output_cols = one_hot_columns(params, "outputCols", "outputCol", &[])?;
            if input_cols.len() != output_cols.len() || input_cols.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "OneHotEncoder requires equally sized non-empty inputCols/outputCols, received {}/{}",
                    input_cols.len(),
                    output_cols.len()
                )));
            }
            let mut category_sizes = Vec::with_capacity(input_cols.len());
            for input_col in &input_cols {
                category_sizes
                    .push(distributed_one_hot_category_size(&self.sql, &query, input_col).await?);
            }
            one_hot_category_sizes = Some(category_sizes);
            (Vec::new(), Vec::new())
        } else {
            (
                query.collect().await.map_err(ConnectError::Sql)?,
                Vec::new(),
            )
        };
        let is_als = estimator.name == "org.apache.spark.ml.recommendation.ALS";
        let is_pic = estimator.name == "org.apache.spark.ml.clustering.PowerIterationClustering";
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
        let features = if is_als
            || is_string_indexer
            || is_one_hot_encoder
            || is_pic
            || estimator.name == "org.apache.spark.ml.feature.CountVectorizer"
            || estimator.name == "org.apache.spark.ml.feature.Word2Vec"
            || estimator.name == "org.apache.spark.ml.feature.QuantileDiscretizer"
            || (is_idf && idf_statistics.is_some())
            || (is_max_abs_scaler && max_abs_statistics.is_some())
            || (is_minmax_scaler && minmax_statistics.is_some())
            || (is_standard_scaler && standard_scaler_statistics.is_some())
            || (is_quantile_discretizer && quantile_splits.is_some())
        {
            Vec::new()
        } else if is_idf || is_max_abs_scaler || is_minmax_scaler || is_standard_scaler {
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "featuresTF".into());
            let input_col = if is_max_abs_scaler || is_minmax_scaler || is_standard_scaler {
                let default = if is_max_abs_scaler {
                    "input"
                } else {
                    "features"
                };
                param_string(params, "inputCol").unwrap_or_else(|| default.into())
            } else {
                input_col
            };
            extract_features(&schema, &batches, &input_col)?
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
            if is_count_vectorizer && count_vectorizer_statistics.is_some() {
                Vec::new()
            } else if is_count_vectorizer {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "words".into());
                extract_count_vectorizer_documents(&schema, &batches, &input_col)?
            } else if estimator.name == "org.apache.spark.ml.feature.Word2Vec" {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "words".into());
                extract_string_list_col(&schema, &batches, &input_col)?
                    .into_iter()
                    .map(|list| list.unwrap_or_default())
                    .collect()
            } else {
                Vec::new()
            };
        let quantile_values: Vec<Option<f64>> =
            if is_quantile_discretizer && quantile_splits.is_none() {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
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
            || is_one_hot_encoder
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
                if let Some(standardization) = param_bool(params, "standardization") {
                    lr = lr.with_standardization(standardization);
                }
                let weights = match param_string(params, "weightCol").filter(|s| !s.is_empty()) {
                    Some(w_col) => Some(extract_labels(&schema, &batches, &w_col)?),
                    None => None,
                };
                FittedMlModel::LinearRegression(
                    lr.fit(&features, &labels, weights.as_deref()).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?,
                )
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
                if let Some(standardization) = param_bool(params, "standardization") {
                    config = config.with_standardization(standardization);
                }
                if let Some(threshold) = param_f64(params, "threshold") {
                    config = config.with_threshold(threshold).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?;
                }
                let mut distinct_labels: Vec<f64> = labels.clone();
                distinct_labels
                    .sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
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
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.DecisionTreeRegressor" => {
                let mut est = DecisionTreeRegressor::new();
                est = apply_dt_regressor_params(est, params)?;
                FittedMlModel::DecisionTreeRegressor(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.RandomForestClassifier" => {
                let mut est = RandomForestClassifier::new();
                est = apply_forest_classifier_params(est, params)?;
                FittedMlModel::RandomForestClassifier(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.RandomForestRegressor" => {
                let mut est = RandomForestRegressor::new();
                est = apply_forest_regressor_params(est, params)?;
                FittedMlModel::RandomForestRegressor(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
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
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.GBTRegressor" => {
                let mut est = GBTRegressor::new();
                est = apply_gbt_regressor_params(est, params)?;
                FittedMlModel::GBTRegressor(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.LinearSVC" => {
                let mut est = LinearSVC::new();
                if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                    est = est.with_fit_intercept(fit_intercept);
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est
                        .with_max_iter(max_iter)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est
                        .with_reg_param(reg)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(threshold) = param_f64(params, "threshold") {
                    est = est.with_threshold(threshold);
                }
                FittedMlModel::LinearSVC(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.NaiveBayes" => {
                let mut config = NaiveBayesConfig::default();
                if let Some(model_type) = param_string(params, "modelType") {
                    let parsed = NaiveBayesModelType::from_name(&model_type).ok_or_else(|| {
                        ConnectError::UnsupportedPlan(format!(
                            "NaiveBayes modelType {model_type:?} is invalid (expected multinomial, bernoulli, complement, or gaussian)"
                        ))
                    })?;
                    config = config.with_model_type(parsed);
                }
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
                let k = param_usize(params, "k").unwrap_or(2);
                let mut config = KMeansConfig::new(k).map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(distance) = param_string(params, "distanceMeasure") {
                    let measure = KMeansDistanceMeasure::from_name(&distance).ok_or_else(|| {
                        ConnectError::UnsupportedPlan(format!(
                            "KMeans distanceMeasure {distance:?} is invalid (expected euclidean or cosine)"
                        ))
                    })?;
                    config = config.with_distance_measure(measure);
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    config = config
                        .with_max_iterations(max_iter)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(tol) = param_f64(params, "tol") {
                    config = config
                        .with_tolerance(tol)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                // Spark's default seed: the estimator class name's Java hashCode.
                let seed = param_i64(params, "seed").unwrap_or_else(|| {
                    "org.apache.spark.ml.clustering.KMeans"
                        .encode_utf16()
                        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)))
                        as i64
                });
                config = config.with_seed(seed as u64);
                let random = param_string(params, "initMode").is_some_and(|m| m.eq_ignore_ascii_case("random"));
                config = config.with_init(random, param_usize(params, "initSteps").unwrap_or(2));
                // ponytail: Spark splits a local relation in defaultParallelism (cores)
                // slices; file sources would split by file (not modeled).
                config = config.with_partitions(std::thread::available_parallelism().map_or(1, |n| n.get()));
                FittedMlModel::KMeans(
                    KMeans::fit(&features, config).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.MultilayerPerceptronClassifier" => {
                let solver = param_string(params, "solver").unwrap_or_else(|| "lbfgs".into());
                if !solver.eq_ignore_ascii_case("lbfgs") && !solver.eq_ignore_ascii_case("gd") {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "MultilayerPerceptronClassifier solver {solver:?} is invalid (expected lbfgs or gd)"
                    )));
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
                let mut est = MultilayerPerceptronClassifier::new().with_solver(solver);
                est = est
                    .with_layers(layers)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(step_size) = param_f64(params, "stepSize") {
                    est = est.with_step_size(step_size);
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed);
                }
                FittedMlModel::MultilayerPerceptronClassifier(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.FMClassifier" => {
                let mut est = FMClassifier::new();
                if let Some(factor_size) = param_usize(params, "factorSize") {
                    est = est
                        .with_factor_size(factor_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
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
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.FMRegressor" => {
                let mut est = FMRegressor::new();
                if let Some(factor_size) = param_usize(params, "factorSize") {
                    est = est
                        .with_factor_size(factor_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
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
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.recommendation.ALS" => {
                let mut est = ALS::new();
                if let Some(rank) = param_usize(params, "rank") {
                    est = est
                        .with_rank(rank)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(max_iter);
                }
                if let Some(reg) = param_f64(params, "regParam") {
                    est = est
                        .with_reg_param(reg)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(alpha) = param_f64(params, "alpha") {
                    est = est
                        .with_alpha(alpha)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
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
                    est.fit(&als_ratings)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.clustering.LDA" => {
                let mut est = engine_ml::LDA::new();
                if let Some(k) = param_usize(params, "k") {
                    est = est.with_k(k).map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est
                        .with_max_iter(max_iter)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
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
                    est.fit(&features)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.classification.OneVsRest" => {
                let classifier_name = param_string(params, "classifier");
                let base_classifier = match classifier_name.as_deref() {
                    Some(c) if c.contains("LinearSVC") => {
                        let mut svc = LinearSVC::new();
                        if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                            svc = svc.with_fit_intercept(fit_intercept);
                        }
                        if let Some(max_iter) = param_usize(params, "maxIter") {
                            svc = svc
                                .with_max_iter(max_iter)
                                .map_err(|e| sql_exec_err(e.to_string()))?;
                        }
                        if let Some(reg) = param_f64(params, "regParam") {
                            svc = svc
                                .with_reg_param(reg)
                                .map_err(|e| sql_exec_err(e.to_string()))?;
                        }
                        OneVsRestBaseClassifier::LinearSVC(svc)
                    }
                    Some(c) if c.contains("DecisionTreeClassifier") => {
                        let est = apply_dt_classifier_params(
                            DecisionTreeClassifier::new(),
                            params,
                        )?;
                        OneVsRestBaseClassifier::DecisionTreeClassifier(est)
                    }
                    Some(c) if c.contains("RandomForestClassifier") => {
                        let est = apply_forest_classifier_params(
                            RandomForestClassifier::new(),
                            params,
                        )?;
                        OneVsRestBaseClassifier::RandomForestClassifier(est)
                    }
                    Some(c) if c.contains("GBTClassifier") => {
                        let est =
                            apply_gbt_classifier_params(GBTClassifier::new(), params)?;
                        OneVsRestBaseClassifier::GBTClassifier(est)
                    }
                    Some(c) if c.contains("NaiveBayes") => {
                        let mut nb = NaiveBayesConfig::default();
                        if let Some(mt) = param_string(params, "modelType")
                            .as_deref()
                            .and_then(NaiveBayesModelType::from_name)
                        {
                            nb = nb.with_model_type(mt);
                        }
                        if let Some(s) = param_f64(params, "smoothing") {
                            nb = nb
                                .with_smoothing(s)
                                .map_err(|e| sql_exec_err(e.to_string()))?;
                        }
                        OneVsRestBaseClassifier::NaiveBayes(nb)
                    }
                    other
                        if other.is_none_or(|c| c.contains("LogisticRegression")) =>
                    {
                        let mut config = LogisticRegressionConfig::default();
                        if let Some(reg) = param_f64(params, "regParam") {
                            config = config
                                .with_reg_param(reg)
                                .map_err(|e| sql_exec_err(e.to_string()))?;
                        }
                        if let Some(max_iter) = param_usize(params, "maxIter") {
                            if max_iter > 0 {
                                config = config
                                    .with_max_iter(max_iter)
                                    .map_err(|e| sql_exec_err(e.to_string()))?;
                            }
                        }
                        if let Some(tol) = param_f64(params, "tol") {
                            config = config
                                .with_tolerance(tol)
                                .map_err(|e| sql_exec_err(e.to_string()))?;
                        }
                        if let Some(fit_intercept) = param_bool(params, "fitIntercept") {
                            config = config.with_fit_intercept(fit_intercept);
                        }
                        OneVsRestBaseClassifier::LogisticRegression(config)
                    }
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "OneVsRest base classifier {other:?} is not supported"
                        )));
                    }
                };
                let mut est = OneVsRest::new().with_base_classifier(base_classifier);
                if let Some(raw) = param_string(params, "rawPredictionCol") {
                    est = est.with_raw_prediction_col(raw);
                }
                FittedMlModel::OneVsRest(
                    est.fit(&features, &labels)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.StringIndexer" => {
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
                let output_col =
                    param_string(params, "outputCol").unwrap_or_else(|| "index".into());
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
                match (param_string_list(params, "inputCols"), param_string_list(params, "outputCols")) {
                    (Some(inputs), Some(outputs)) if !inputs.is_empty() => {
                        if inputs.len() != outputs.len() {
                            return Err(ml_err("StringIndexer inputCols and outputCols must have the same length"));
                        }
                        let columns = inputs
                            .into_iter()
                            .zip(outputs)
                            .zip(&string_indexer_frequencies)
                            .map(|((input, output), counts)| {
                                (input, output, est.fit_from_frequencies(counts).labels().to_vec())
                            })
                            .collect();
                        let handle_invalid = est.fit_from_frequencies(&[]).handle_invalid();
                        FittedMlModel::StringIndexer(
                            StringIndexerModel::from_columns(None, columns, handle_invalid, true).map_err(ml_err)?,
                        )
                    }
                    _ => FittedMlModel::StringIndexer(est.fit_from_frequencies(
                        string_indexer_frequencies.first().map(Vec::as_slice).unwrap_or(&[]),
                    )),
                }
            }
            "org.apache.spark.ml.feature.OneHotEncoder" => {
                let input_cols = one_hot_columns(params, "inputCols", "inputCol", &[])?;
                let output_cols = one_hot_columns(params, "outputCols", "outputCol", &[])?;
                let handle_invalid = match param_string(params, "handleInvalid").as_deref() {
                    None | Some("error") => OneHotEncoderHandleInvalid::Error,
                    Some("keep") => OneHotEncoderHandleInvalid::Keep,
                    Some(other) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "OneHotEncoder handleInvalid {other:?} is not supported (error/keep only)"
                        )));
                    }
                };
                let model = OneHotEncoderModel::from_category_sizes(
                    one_hot_category_sizes.ok_or_else(|| {
                        sql_exec_err("OneHotEncoder category sizes were not computed".into())
                    })?,
                    param_bool(params, "dropLast").unwrap_or(true),
                    handle_invalid,
                )
                .map_err(|error| sql_exec_err(error.to_string()))?
                .with_column_lists(input_cols, output_cols)
                .map_err(|error| sql_exec_err(error.to_string()))?;
                FittedMlModel::OneHotEncoder(model)
            }
            "org.apache.spark.ml.feature.StandardScaler" => {
                let mut est = StandardScaler::new();
                if let Some(input_col) = param_string(params, "inputCol") {
                    est = est.with_input_col(input_col);
                }
                if let Some(output_col) = param_string(params, "outputCol") {
                    est = est.with_output_col(output_col);
                }
                if let Some(with_mean) = param_bool(params, "withMean") {
                    est = est.with_mean(with_mean);
                }
                if let Some(with_std) = param_bool(params, "withStd") {
                    est = est.with_std(with_std);
                }
                FittedMlModel::StandardScaler(
                    if let Some(statistics) = standard_scaler_statistics {
                        est.fit_from_mean_std(statistics.means, statistics.standard_deviations)
                            .map_err(|e| sql_exec_err(e.to_string()))?
                    } else {
                        est.fit(&features)
                            .map_err(|e| sql_exec_err(e.to_string()))?
                    },
                )
            }
            "org.apache.spark.ml.feature.MaxAbsScaler" => {
                let mut est = MaxAbsScaler::new();
                if let Some(input_col) = param_string(params, "inputCol") {
                    est = est.with_input_col(input_col);
                }
                if let Some(output_col) = param_string(params, "outputCol") {
                    est = est.with_output_col(output_col);
                }
                FittedMlModel::MaxAbsScaler(if let Some(statistics) = max_abs_statistics {
                    est.fit_from_max_abs(statistics.max_abs)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                } else {
                    est.fit(&features)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                })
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
                    GaussianMixture::fit(&features, config)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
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
                    BisectingKMeans::fit(&features, config)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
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
                    weight_col: param_string(params, "weightCol")
                        .unwrap_or_else(|| "weight".into()),
                })
            }
            "org.apache.spark.ml.feature.CountVectorizer" => {
                let mut est = CountVectorizer::new(
                    param_string(params, "inputCol").unwrap_or_else(|| "words".into()),
                    param_string(params, "outputCol").unwrap_or_else(|| "features".into()),
                )
                .map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(vocab_size) = param_usize(params, "vocabularySize") {
                    est = est
                        .with_vocab_size(vocab_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_df) = param_f64(params, "minDF") {
                    est = est
                        .with_min_df(min_df)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(max_df) = param_f64(params, "maxDF") {
                    est = est
                        .with_max_df(max_df)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_tf) = param_f64(params, "minTF") {
                    est = est
                        .with_min_tf(min_tf)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(binary) = param_bool(params, "binary") {
                    est = est.with_binary(binary);
                }
                let model = match param_string_list(params, "vocabulary") {
                    Some(vocabulary) if !vocabulary.is_empty() => {
                        CountVectorizerModel::new(vocabulary)
                            .map_err(|e| sql_exec_err(e.to_string()))?
                            .with_columns(
                                param_string(params, "inputCol").unwrap_or_else(|| "words".into()),
                                param_string(params, "outputCol")
                                    .unwrap_or_else(|| "features".into()),
                            )
                            .map_err(|e| sql_exec_err(e.to_string()))?
                    }
                    _ => match count_vectorizer_statistics.as_ref() {
                        Some(statistics) => est
                            .fit_from_counts(statistics.document_count, &statistics.term_counts)
                            .map_err(|e| sql_exec_err(e.to_string()))?,
                        None => est
                            .fit(&documents)
                            .map_err(|e| sql_exec_err(e.to_string()))?,
                    },
                };
                FittedMlModel::CountVectorizer(model)
            }
            "org.apache.spark.ml.feature.IDF" => {
                let mut est = IDF::new();
                let input_col =
                    param_string(params, "inputCol").unwrap_or_else(|| "featuresTF".into());
                let output_col =
                    param_string(params, "outputCol").unwrap_or_else(|| "featuresIDF".into());
                est = est.with_input_col(input_col).with_output_col(output_col);
                if let Some(min_doc_freq) = param_usize(params, "minDocFreq") {
                    est = est
                        .with_min_doc_freq(min_doc_freq as i32)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                let model = match idf_statistics.as_ref() {
                    Some(statistics) => est.fit_from_document_frequencies(
                        statistics.vector_size,
                        statistics.document_count,
                        &statistics.document_frequencies,
                    ),
                    None => est.fit(&features),
                }
                .map_err(|e| sql_exec_err(e.to_string()))?;
                FittedMlModel::IDF(model)
            }
            "org.apache.spark.ml.feature.Word2Vec" => {
                let mut est = Word2Vec::new();
                if let Some(vector_size) = param_usize(params, "vectorSize") {
                    est = est
                        .with_vector_size(vector_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(window_size) = param_usize(params, "windowSize") {
                    est = est
                        .with_window_size(window_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(min_count) = param_usize(params, "minCount") {
                    est = est.with_min_count(min_count);
                }
                if let Some(max_iter) = param_usize(params, "maxIter") {
                    est = est.with_num_iterations(max_iter);
                }
                if let Some(step_size) = param_f64(params, "stepSize") {
                    est = est
                        .with_step_size(step_size)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(seed) = param_i64(params, "seed") {
                    est = est.with_seed(seed as u64);
                }
                FittedMlModel::Word2Vec(
                    est.fit(&documents)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.MinMaxScaler" => {
                let feature_min = param_f64(params, "featureMin").unwrap_or(0.0);
                let feature_max = param_f64(params, "featureMax").unwrap_or(1.0);
                let mut est = MinMaxScaler::new(feature_min, feature_max)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(input_col) = param_string(params, "inputCol") {
                    est = est.with_input_col(input_col);
                }
                if let Some(output_col) = param_string(params, "outputCol") {
                    est = est.with_output_col(output_col);
                }
                FittedMlModel::MinMaxScaler(if let Some(statistics) = minmax_statistics {
                    est.fit_from_min_max(statistics.minima, statistics.maxima)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                } else {
                    est.fit(&features)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                })
            }
            "org.apache.spark.ml.feature.PCA" => {
                let k = param_usize(params, "k").ok_or_else(|| {
                    ConnectError::UnsupportedPlan("PCA requires the k param".into())
                })?;
                let mut est = PCA::new(k).map_err(|e| sql_exec_err(e.to_string()))?;
                if let Some(input_col) = param_string(params, "inputCol") {
                    est = est.with_input_col(input_col);
                }
                if let Some(output_col) = param_string(params, "outputCol") {
                    est = est.with_output_col(output_col);
                }
                FittedMlModel::PCA(
                    est.fit(&features)
                        .map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.feature.QuantileDiscretizer" => {
                let mut est = QuantileDiscretizer::new();
                if let Some(num_buckets) = param_usize(params, "numBuckets") {
                    est = est
                        .with_num_buckets(num_buckets)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
                }
                if let Some(relative_error) = param_f64(params, "relativeError") {
                    est = est
                        .with_relative_error(relative_error)
                        .map_err(|e| sql_exec_err(e.to_string()))?;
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
                FittedMlModel::QuantileDiscretizer(if let Some(splits) = quantile_splits.as_ref() {
                    est.fit_from_quantiles(splits)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                } else {
                    est.fit(&quantile_values)
                        .map_err(|e| sql_exec_err(e.to_string()))?
                })
            }
            "org.apache.spark.ml.regression.GeneralizedLinearRegression" => {
                let family_name = param_string(params, "family").unwrap_or_else(|| "gaussian".into());
                let family = match family_name.to_ascii_lowercase().as_str() {
                    "gaussian" => GlrFamily::Gaussian,
                    "binomial" => GlrFamily::Binomial,
                    "poisson" => GlrFamily::Poisson,
                    "gamma" => GlrFamily::Gamma,
                    "inversegaussian" => GlrFamily::InverseGaussian,
                    "tweedie" => GlrFamily::Tweedie(param_f64(params, "variancePower").unwrap_or(0.0)),
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "GeneralizedLinearRegression family {other:?} is not supported"
                        )));
                    }
                };
                let mut est = GeneralizedLinearRegression::new()
                    .with_family(family)
                    .with_features_col(features_col.clone())
                    .with_label_col(label_col.clone())
                    .with_prediction_col(param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into()));
                if let Some(link) = param_string(params, "link") {
                    let link = match link.to_ascii_lowercase().as_str() {
                        "identity" => GlrLink::Identity,
                        "log" => GlrLink::Log,
                        "inverse" => GlrLink::Inverse,
                        "inversesquare" => GlrLink::InverseSquare,
                        "logit" => GlrLink::Logit,
                        "probit" => GlrLink::Probit,
                        "cloglog" => GlrLink::Cloglog,
                        "sqrt" => GlrLink::Sqrt,
                        other => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "GeneralizedLinearRegression link {other:?} is not supported"
                            )));
                        }
                    };
                    est = est.with_link(link);
                }
                if let Some(value) = param_bool(params, "fitIntercept") {
                    est = est.with_fit_intercept(value);
                }
                if let Some(value) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(value);
                }
                if let Some(value) = param_f64(params, "tol") {
                    est = est.with_tol(value);
                }
                if let Some(value) = param_f64(params, "regParam") {
                    est = est.with_reg_param(value);
                }
                FittedMlModel::GeneralizedLinearRegression(
                    est.fit(&features, &labels).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.IsotonicRegression" => {
                let index = param_usize(params, "featureIndex").unwrap_or(0);
                let mut est = IsotonicRegression::new()
                    .with_feature_index(index)
                    .with_features_col(features_col.clone())
                    .with_label_col(label_col.clone())
                    .with_prediction_col(param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into()));
                if let Some(value) = param_bool(params, "isotonic") {
                    est = est.with_isotonic(value);
                }
                let samples: Vec<(f64, f64)> = features
                    .iter()
                    .zip(&labels)
                    .map(|(vector, label)| (vector.get(index).unwrap_or(f64::NAN), *label))
                    .collect();
                FittedMlModel::IsotonicRegression(
                    est.fit(&samples).map_err(|e| sql_exec_err(e.to_string()))?,
                )
            }
            "org.apache.spark.ml.regression.AFTSurvivalRegression" => {
                let censor_col = param_string(params, "censorCol").unwrap_or_else(|| "censor".into());
                let censors = extract_labels(&schema, &batches, &censor_col)?;
                if let Some(bad) = censors.iter().find(|c| **c != 0.0 && **c != 1.0) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[USER_RAISED_EXCEPTION] Censors MUST be in {{0, 1}}, but got {bad:?} SQLSTATE: P0001"
                    )));
                }
                let mut est = AFTSurvivalRegression::new()
                    .with_features_col(features_col.clone())
                    .with_label_col(label_col.clone())
                    .with_censor_col(censor_col)
                    .with_prediction_col(param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into()));
                if let Some(value) = param_bool(params, "fitIntercept") {
                    est = est.with_fit_intercept(value);
                }
                if let Some(value) = param_usize(params, "maxIter") {
                    est = est.with_max_iter(value);
                }
                FittedMlModel::AFTSurvivalRegression(
                    est.fit(&features, &labels, &censors).map_err(|e| sql_exec_err(e.to_string()))?,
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
        let operator = transform
            .operator
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Transform has no operator".into()))?;
        self.ml_transform_planned(query, transform.params.as_ref(), operator).await
    }

    /// ML transform of an already planned input.
    async fn ml_transform_planned(
        &self,
        query: NativeQuery,
        params: Option<&proto::MlParams>,
        operator: &proto::ml_relation::transform::Operator,
    ) -> Result<NativeQuery, ConnectError> {
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.VectorSlicer") {
            return self.ml_transform_vector_slicer(&query, params);
        }
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.PolynomialExpansion") {
            return self.ml_transform_polynomial_expansion(&query, params);
        }
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.DCT") {
            return self.ml_transform_dct(&query, params);
        }
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.ElementwiseProduct") {
            return self.ml_transform_elementwise_product(&query, params);
        }
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.Normalizer") {
            return self.ml_transform_normalizer(&query, params);
        }
        if matches!(operator, proto::ml_relation::transform::Operator::Transformer(operator)
            if operator.name == "org.apache.spark.ml.feature.HashingTF") {
            return self.ml_transform_hashing_tf(&query, params);
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.Bucketizer"
        ) {
            return self.ml_transform_bucketizer(&query, params).await;
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.IndexToString"
        ) {
            return self.ml_transform_index_to_string(&query, params).await;
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.Binarizer"
        ) {
            if params.is_some_and(|params| params.params.contains_key("inputCols") || params.params.contains_key("outputCols")) {
                return self.ml_transform_binarizer_multi(&query, params);
            }
            if params.is_some_and(|params| params.params.contains_key("thresholds")) {
                return Err(sql_exec_err("thresholds cannot be set for single-column Binarizer".into()));
            }
            let schema = query.arrow_schema();
            let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
            if schema.field_with_name(&input_col).is_ok_and(|field| {
                matches!(
                    field.data_type(),
                    ArrowDataType::Float64
                        | ArrowDataType::Float32
                        | ArrowDataType::Int64
                        | ArrowDataType::Int32
                )
            }) {
                return self.ml_transform_binarizer(&query, params);
            }
            if schema.field_with_name(&input_col).is_ok_and(|field| matches!(field.data_type(), ArrowDataType::Struct(_))) {
                return self.ml_transform_binarizer_vector(&query, params);
            }
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.Tokenizer"
        ) {
            return self.ml_transform_tokenizer(&query, params).await;
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.RegexTokenizer"
        ) {
            return self.ml_transform_regex_tokenizer(&query, params).await;
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.StopWordsRemover"
        ) {
            return self.ml_transform_stop_words_remover(&query, params).await;
        }
        if matches!(
            operator,
            proto::ml_relation::transform::Operator::Transformer(operator)
                if operator.name == "org.apache.spark.ml.feature.NGram"
        ) {
            return self.ml_transform_ngram(&query, params).await;
        }
        if let proto::ml_relation::transform::Operator::Transformer(transformer) = operator {
            match transformer.name.as_str() {
                "org.apache.spark.ml.feature.SQLTransformer" => {
                    let statement = param_string(params, "statement")
                        .ok_or_else(|| ml_err("SQLTransformer needs a statement"))?;
                    // Spark registers the input under a fresh temp view name.
                    let view = format!("SQLTransformer_{}", uuid::Uuid::new_v4().simple());
                    self.sql.register_view(&view, &query, true).map_err(ConnectError::Sql)?;
                    let result = self.run_sql(&statement.replace("__THIS__", &view)).await;
                    let result = match result {
                        Ok(q) => q.collect().await.map(|b| (q.arrow_schema(), b)).map_err(ConnectError::Sql),
                        Err(e) => Err(e),
                    };
                    let _ = self.sql.deregister_table(&view);
                    let (schema, batches) = result?;
                    return self.sql.read_batches(schema, vec![batches]).map_err(ConnectError::Sql);
                }
                "org.apache.spark.ml.feature.Interaction" | "org.apache.spark.ml.feature.FeatureHasher" => {
                    return self.ml_transform_row_hashing(&transformer.name, &query, params).await;
                }
                _ => {}
            }
        }
        if let proto::ml_relation::transform::Operator::ObjRef(reference) = operator {
            let model = self
                .ml_models
                .read()
                .map_err(|_| {
                    ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
                })?
                .get(&reference.id)
                .cloned()
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "unknown ML model object id {:?}",
                        reference.id
                    ))
                })?;
            match model {
                FittedMlModel::StringIndexer(model) if model.is_multi() => {
                    let columns = model.columns();
                    let inputs = param_string_list(params, "inputCols")
                        .unwrap_or_else(|| columns.iter().map(|c| c.0.to_string()).collect());
                    let outputs = param_string_list(params, "outputCols")
                        .unwrap_or_else(|| columns.iter().map(|c| c.1.to_string()).collect());
                    if inputs.len() != columns.len() || outputs.len() != columns.len() {
                        return Err(ml_err("StringIndexerModel inputCols/outputCols do not match its labelsArray"));
                    }
                    let mut current = query;
                    for (index, (input, output)) in inputs.into_iter().zip(outputs).enumerate() {
                        let mut column = model.column_model(index).expect("column index in range");
                        let mut column_params = params.cloned().unwrap_or_default();
                        for (key, value) in [("inputCol", input), ("outputCol", output)] {
                            column_params.params.insert(
                                key.to_string(),
                                proto::expression::Literal {
                                    data_type: None,
                                    literal_type: Some(proto::expression::literal::LiteralType::String(value)),
                                },
                            );
                        }
                        if let Some(h) = param_string(params, "handleInvalid") {
                            column = column.with_handle_invalid(match h.as_str() {
                                "skip" => StringIndexerHandleInvalid::Skip,
                                "keep" => StringIndexerHandleInvalid::Keep,
                                _ => StringIndexerHandleInvalid::Error,
                            });
                        }
                        current = self
                            .ml_transform_string_indexer(&current, &column, Some(&column_params))
                            .await?;
                    }
                    return Ok(current);
                }
                FittedMlModel::StringIndexer(model) => {
                    return self
                        .ml_transform_string_indexer(&query, &model, params)
                        .await;
                }
                FittedMlModel::OneHotEncoder(model) => {
                    return self
                        .ml_transform_one_hot_encoder(&query, &model, params)
                        .await;
                }
                FittedMlModel::MaxAbsScaler(model) => {
                    return self
                        .ml_transform_max_abs_scaler(&query, &model, params)
                        .await;
                }
                FittedMlModel::Imputer(model) => {
                    return ml_transform_imputer(&query, &model, params);
                }
                FittedMlModel::TargetEncoder(model) => {
                    return self.ml_transform_target_encoder(&query, &model, params).await;
                }
                FittedMlModel::FPGrowth(model) => {
                    return self.ml_transform_fpgrowth(&query, &model, params).await;
                }
                FittedMlModel::RFormula(model) => {
                    return self.ml_transform_rformula(&query, &model, params).await;
                }
                FittedMlModel::VectorFeature(model) => {
                    return self.ml_transform_vector_feature(&query, &model, params).await;
                }
                FittedMlModel::MinMaxScaler(model) => {
                    return self
                        .ml_transform_min_max_scaler(&query, &model, params)
                        .await;
                }
                FittedMlModel::StandardScaler(model) => {
                    return self.ml_transform_standard_scaler(&query, &model, params).await;
                }
                FittedMlModel::IDF(model) => {
                    return self.ml_transform_idf(&query, &model, params).await;
                }
                FittedMlModel::CountVectorizer(model) => {
                    return self.ml_transform_count_vectorizer(&query, &model, params).await;
                }
                _ => {}
            }
        }
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let features_col = param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
        let prediction_col =
            param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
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
                        return self.ml_transform_stateless_feature(
                            &operator.name,
                            &schema,
                            &batches,
                            params,
                        );
                    }
                    _ => {}
                }
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ML transformer operator {:?} is not supported by the native engine yet (fitted models via MLCommand Fit, Bucketizer, VectorAssembler and PowerIterationClustering only)",
                    operator.name
                )));
            }
        };
        let features_index = if param_string_list(params, "featuresCols").is_some()
            || matches!(
                model,
                FittedMlModel::ALS(_)
                    | FittedMlModel::StringIndexer(_)
                    | FittedMlModel::PowerIterationClustering(_)
                    | FittedMlModel::CountVectorizer(_)
                    | FittedMlModel::Word2Vec(_)
                    | FittedMlModel::QuantileDiscretizer(_)
            ) {
            schema.index_of(&features_col).unwrap_or(0)
        } else {
            schema.index_of(&features_col)?
        };
        let mut out_fields: Vec<Field> =
            schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut new_batches = Vec::with_capacity(batches.len());
        match &model {
            FittedMlModel::GeneralizedLinearRegression(_)
            | FittedMlModel::IsotonicRegression(_)
            | FittedMlModel::AFTSurvivalRegression(_) => {
                // ponytail: prediction column only (no linkPredictionCol /
                // quantilesCol); add them when a caller asks for them.
                out_fields.push(Field::new(prediction_col.clone(), ArrowDataType::Float64, true));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(regression_predict(&model, &vector)?);
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(Arc::new(Schema::new(out_fields.clone())), columns)?);
                }
            }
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
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        raw_rows.push(
                            model
                                .predict_raw(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        prob_rows.push(
                            model
                                .predict_probabilities(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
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
            FittedMlModel::RandomForestClassifier(model) => {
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
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        raw_rows.push(
                            model
                                .predict_raw(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        prob_rows.push(
                            model
                                .predict_probabilities(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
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
            FittedMlModel::GBTClassifier(model) => {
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
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        raw_rows.push(
                            model
                                .predict_raw(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        let p = model
                            .predict_probability(&vector)
                            .map_err(|e| sql_exec_err(e.to_string()))?;
                        prob_rows.push(vec![1.0 - p, p]);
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
            FittedMlModel::NaiveBayes(model) => {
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
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        raw_rows.push(
                            model
                                .predict_log_scores(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        prob_rows.push(
                            model
                                .predict_proba(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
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
            FittedMlModel::LinearSVC(model) => {
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::DecisionTreeRegressor(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::RandomForestRegressor(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::GBTRegressor(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::KMeans(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                as f64,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::MultilayerPerceptronClassifier(model) => {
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
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        prob_rows.push(
                            model
                                .predict_proba(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::FMClassifier(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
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
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = fm_input_vector(&schema, batch, row, params, features_index)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        prob_rows.push(
                            model
                                .predict_proba(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::FMRegressor(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = fm_input_vector(&schema, batch, row, params, features_index)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::OneVsRest(model) => {
                let raw_col = param_string(params, "rawPredictionCol")
                    .unwrap_or_else(|| "rawPrediction".into());
                out_fields.push(Field::new(raw_col.clone(), vector_udt_field_type(), true));
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    let mut raw_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                        raw_rows.push(
                            model
                                .raw_predictions(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&raw_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::ALS(model) => {
                let user_col = param_string(params, "userCol").unwrap_or_else(|| "user".into());
                let item_col = param_string(params, "itemCol").unwrap_or_else(|| "item".into());
                let cold_start_drop =
                    param_string(params, "coldStartStrategy").as_deref() == Some("drop");
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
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
                        rows.push(
                            model
                                .transform(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                .to_dense(),
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&rows));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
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
                                )));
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::StandardScaler(model) => {
                let output_col = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(
                    output_col.clone(),
                    vector_udt_field_type(),
                    true,
                ));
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::Imputer(_)
            | FittedMlModel::TargetEncoder(_)
            | FittedMlModel::FPGrowth(_)
            | FittedMlModel::RFormula(_)
            | FittedMlModel::VectorFeature(_) => {
                unreachable!("transformed before the vector path")
            }
            FittedMlModel::MaxAbsScaler(model) => {
                let output_col = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(
                    output_col.clone(),
                    vector_udt_field_type(),
                    true,
                ));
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::GaussianMixture(model) => {
                let probability_col =
                    param_string(params, "probabilityCol").unwrap_or_else(|| "probability".into());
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
                    let mut prob_rows = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                as f64,
                        );
                        prob_rows.push(
                            model
                                .predict_probability(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(dense_vector_udt_array(&prob_rows));
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::BisectingKMeans(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let vector = arrow_row_to_ml_vector(batch.column(features_index), row)?;
                        preds.push(
                            model
                                .predict(&vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
                                as f64,
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::PowerIterationClustering(model) => {
                out_fields.push(Field::new(
                    prediction_col.clone(),
                    ArrowDataType::Float64,
                    true,
                ));
                let srcs = extract_labels(&schema, &batches, &model.src_col)?;
                let mut cursor = 0_usize;
                for batch in &batches {
                    let mut preds = Vec::with_capacity(batch.num_rows());
                    for _ in 0..batch.num_rows() {
                        let src = srcs[cursor].round() as i64;
                        cursor += 1;
                        preds.push(
                            model
                                .assignment
                                .get(&src)
                                .copied()
                                .map(|c| c as f64)
                                .unwrap_or(-1.0),
                        );
                    }
                    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
                    columns.push(Arc::new(Float64Array::from(preds)));
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::CountVectorizer(model) => {
                let input_col = model.input_col().to_string();
                let output_col_name = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::IDF(model) => {
                let output_col_name = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::Word2Vec(model) => {
                let input_col =
                    param_string(params, "inputCol").unwrap_or_else(|| "sentence".into());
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::MinMaxScaler(model) => {
                let output_col_name = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::PCA(model) => {
                let output_col_name = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::QuantileDiscretizer(model) => {
                let output_col_name = param_string(params, "outputCol")
                    .unwrap_or_else(|| model.output_col().to_string());
                out_fields.push(Field::new(output_col_name, ArrowDataType::Float64, true));
                let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
                let values = extract_optional_doubles(&schema, &batches, &input_col)?;
                let mut offset = 0_usize;
                for batch in &batches {
                    let mut preds: Vec<Option<f64>> = Vec::new();
                    let mut kept_rows: Vec<usize> = Vec::new();
                    for (row, value) in values
                        .iter()
                        .skip(offset)
                        .take(batch.num_rows())
                        .enumerate()
                    {
                        match model
                            .transform(*value)
                            .map_err(|e| sql_exec_err(e.to_string()))?
                        {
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
                    new_batches.push(RecordBatch::try_new(
                        Arc::new(Schema::new(out_fields.clone())),
                        columns,
                    )?);
                }
            }
            FittedMlModel::OneHotEncoder(_) => {
                return Err(ConnectError::UnsupportedPlan(
                    "OneHotEncoder model must use its distributed transformer path".into(),
                ));
            }
        }
        let out_schema = Arc::new(Schema::new(out_fields));
        self.sql
            .read_batches(out_schema, vec![new_batches])
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_string_indexer(
        &self,
        query: &NativeQuery,
        model: &StringIndexerModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const INVALID_COUNT_COLUMN: &str = "__spark_rust_string_indexer_invalid_count";

        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let handle_invalid = match param_string(params, "handleInvalid").as_deref() {
            None => model.handle_invalid(),
            Some("error") => StringIndexerHandleInvalid::Error,
            Some("skip") => StringIndexerHandleInvalid::Skip,
            Some("keep") => StringIndexerHandleInvalid::Keep,
            Some(other) => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "StringIndexer handleInvalid {other:?} is not supported (error/skip/keep only)"
                )));
            }
        };
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if schema.field(input_index).data_type() != &ArrowDataType::Utf8 {
            return Err(ConnectError::UnsupportedPlan(format!(
                "StringIndexer input column {input_col:?} must be STRING"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "StringIndexer output column {output_col:?} already exists"
            )));
        }

        let labels = serde_json::to_string(model.labels())
            .map_err(|error| sql_exec_err(error.to_string()))?;
        let handle_invalid = match handle_invalid {
            StringIndexerHandleInvalid::Error => "error",
            StringIndexerHandleInvalid::Skip => "skip",
            StringIndexerHandleInvalid::Keep => "keep",
        };
        let indexed = self
            .sql
            .call_native_function(
                "spark_ml_string_indexer",
                vec![col(&input_col), lit(labels), lit(handle_invalid)],
            )
            .map_err(ConnectError::Sql)?;

        if handle_invalid == "error" {
            let invalid_query = query
                .filter(indexed.clone().is_null())
                .map_err(ConnectError::Sql)?
                .select(vec![col(&input_col).alias(INVALID_COUNT_COLUMN)])
                .map_err(ConnectError::Sql)?
                .limit(0, Some(1))
                .map_err(ConnectError::Sql)?;
            let invalid = invalid_query.collect().await.map_err(ConnectError::Sql)?;
            if let Some(batch) = invalid.iter().find(|b| b.num_rows() > 0) {
                // Spark fails inside the indexer UDF with the first bad value.
                let value = ScalarValue::try_from_array(batch.column(0), 0)?;
                let cause = match value {
                    ScalarValue::Utf8(Some(label)) => format!(
                        "Unseen label: {label}. To handle unseen labels, set Param handleInvalid to keep."
                    ),
                    _ => "StringIndexer encountered NULL value. To handle or skip NULLS, try setting StringIndexer.handleInvalid.".to_string(),
                };
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[_JVM_EXCEPTION:org.apache.spark.SparkException] [FAILED_EXECUTE_UDF] User defined function (`StringIndexerModel$$Lambda`: (string) => double) failed due to: org.apache.spark.SparkException: {cause}. SQLSTATE: 39000"
                )));
            }
        }

        let transformed = query
            .with_column(&output_col, indexed)
            .map_err(ConnectError::Sql)?;
        if handle_invalid == "skip" {
            transformed
                .filter(col(&output_col).is_not_null())
                .map_err(ConnectError::Sql)
        } else {
            Ok(transformed)
        }
    }

    async fn ml_transform_one_hot_encoder(
        &self,
        query: &NativeQuery,
        model: &OneHotEncoderModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const INVALID_COUNT_COLUMN: &str = "__spark_rust_one_hot_invalid_transform_count";

        let input_cols = one_hot_columns(params, "inputCols", "inputCol", model.input_cols())?;
        let output_cols = one_hot_columns(params, "outputCols", "outputCol", model.output_cols())?;
        if input_cols.is_empty()
            || input_cols.len() != output_cols.len()
            || input_cols.len() != model.category_sizes().len()
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "OneHotEncoder requires matching inputCols/outputCols/categorySizes, received {}/{}/{}",
                input_cols.len(),
                output_cols.len(),
                model.category_sizes().len()
            )));
        }
        let handle_invalid = match param_string(params, "handleInvalid").as_deref() {
            None => model.handle_invalid(),
            Some("error") => OneHotEncoderHandleInvalid::Error,
            Some("keep") => OneHotEncoderHandleInvalid::Keep,
            Some(other) => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "OneHotEncoder handleInvalid {other:?} is not supported (error/keep only)"
                )));
            }
        };
        let drop_last = param_bool(params, "dropLast").unwrap_or(model.drop_last());
        let schema = query.arrow_schema();
        let mut encoded_columns = Vec::with_capacity(input_cols.len());
        let mut invalid_values = Vec::with_capacity(input_cols.len());
        for (index, (input_col, output_col)) in input_cols.iter().zip(&output_cols).enumerate() {
            let input_index = schema.index_of(input_col)?;
            if !matches!(
                schema.field(input_index).data_type(),
                ArrowDataType::Int8
                    | ArrowDataType::Int16
                    | ArrowDataType::Int32
                    | ArrowDataType::Int64
                    | ArrowDataType::UInt8
                    | ArrowDataType::UInt16
                    | ArrowDataType::UInt32
                    | ArrowDataType::UInt64
                    | ArrowDataType::Float16
                    | ArrowDataType::Float32
                    | ArrowDataType::Float64
                    | ArrowDataType::Decimal32(_, _)
                    | ArrowDataType::Decimal64(_, _)
                    | ArrowDataType::Decimal128(_, _)
                    | ArrowDataType::Decimal256(_, _)
            ) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "OneHotEncoder input column {input_col:?} must be numeric"
                )));
            }
            if schema.field_with_name(output_col).is_ok() {
                return Err(sql_exec_err(format!(
                    "OneHotEncoder output column {output_col:?} already exists"
                )));
            }

            let handle_invalid_name = match handle_invalid {
                OneHotEncoderHandleInvalid::Error => "error",
                OneHotEncoderHandleInvalid::Keep => "keep",
            };
            encoded_columns.push((
                output_col.clone(),
                self.sql
                    .call_native_function(
                        "spark_ml_one_hot_encoder",
                        vec![
                            col(input_col),
                            lit(model.category_sizes()[index] as i64),
                            lit(drop_last),
                            lit(handle_invalid_name),
                        ],
                    )
                    .map_err(ConnectError::Sql)?,
            ));

            if handle_invalid == OneHotEncoderHandleInvalid::Error {
                // Truncate Double to Int before checking category bounds, as
                // Spark does; e.g. 1.5 maps to category 1.
                let value =
                    datafusion::logical_expr::expr_fn::cast(col(input_col), ArrowDataType::Float64);
                let is_nan = datafusion::functions::math::isnan().call(vec![value.clone()]);
                invalid_values.push(
                    col(input_col).is_not_null().and(
                        is_nan
                            .or(value.clone().lt_eq(lit(-1.0_f64)))
                            .or(value.gt_eq(lit(model.category_sizes()[index] as f64))),
                    ),
                );
            }
        }

        if handle_invalid == OneHotEncoderHandleInvalid::Error {
            let invalid_condition = invalid_values
                .into_iter()
                .reduce(Expr::or)
                .ok_or_else(|| sql_exec_err("OneHotEncoder has no input columns".into()))?;
            let invalid_query = query
                .filter(invalid_condition)
                .map_err(ConnectError::Sql)?
                .aggregate(
                    Vec::new(),
                    vec![aggregate_functions::count(lit(1_i32)).alias(INVALID_COUNT_COLUMN)],
                )
                .map_err(ConnectError::Sql)?;
            let invalid_count = extract_count_result(
                &invalid_query.arrow_schema(),
                &invalid_query.collect().await.map_err(ConnectError::Sql)?,
                INVALID_COUNT_COLUMN,
            )?;
            if invalid_count > 0 {
                return Err(sql_exec_err(
                    "OneHotEncoder input contains a negative, unseen, non-finite, or out-of-range category".into(),
                ));
            }
        }

        let mut transformed = query.clone();
        for (output_col, encoded) in encoded_columns {
            transformed = transformed
                .with_column(&output_col, encoded)
                .map_err(ConnectError::Sql)?;
        }
        Ok(transformed)
    }

    async fn ml_transform_max_abs_scaler(
        &self,
        query: &NativeQuery,
        model: &MaxAbsScalerModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MaxAbsScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MaxAbsScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "MaxAbsScaler output column {output_col:?} already exists"
            )));
        }
        let maxima_json = serde_json::to_string(model.max_abs())
            .map_err(|error| sql_exec_err(format!("serialize MaxAbsScaler maxAbs: {error}")))?;
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_max_abs_scaler",
                vec![col(&input_col), lit(maxima_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_min_max_scaler(
        &self,
        query: &NativeQuery,
        model: &FittedMinMaxScaler,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MinMaxScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "MinMaxScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "MinMaxScaler output column {output_col:?} already exists"
            )));
        }
        let params_json = serde_json::json!({
            "minima": model.minima(),
            "maxima": model.maxima(),
            "output_min": model.output_min(),
            "output_max": model.output_max(),
        })
        .to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_min_max_scaler",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_standard_scaler(
        &self,
        query: &NativeQuery,
        model: &FittedStandardScaler,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "StandardScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "StandardScaler input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "StandardScaler output column {output_col:?} already exists"
            )));
        }
        let params_json = serde_json::json!({
            "means": model.means(),
            "standard_deviations": model.standard_deviations(),
            "with_mean": param_bool(params, "withMean").unwrap_or(model.with_mean()),
            "with_std": param_bool(params, "withStd").unwrap_or(model.with_std()),
        })
        .to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_standard_scaler",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_idf(
        &self,
        query: &NativeQuery,
        model: &IDFModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "IDF input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "IDF input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "IDF output column {output_col:?} already exists"
            )));
        }
        let params_json = serde_json::json!({
            "weights": model.idf(),
        })
        .to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_idf",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_normalizer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Normalizer input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Normalizer input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "Normalizer output column {output_col:?} already exists"
            )));
        }
        let normalizer = Normalizer::new().with_p(param_f64(params, "p").unwrap_or(2.0))
            .map_err(|error| sql_exec_err(error.to_string()))?;
        let params_json = serde_json::json!({
            "p": normalizer.p().to_string(),
        })
        .to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_normalizer",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_dct(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "DCT input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "DCT input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "DCT output column {output_col:?} already exists"
            )));
        }
        let params_json = serde_json::json!({
            "inverse": param_bool(params, "inverse").unwrap_or(false),
        }).to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_dct",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_binarizer_vector(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Binarizer input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Binarizer input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "Binarizer output column {output_col:?} already exists"
            )));
        }
        let threshold = param_f64(params, "threshold").unwrap_or(0.0);
        if threshold.is_nan() { return Err(sql_exec_err("Binarizer vector threshold cannot be NaN".into())); }
        let input_metadata = super::arrow_metadata_to_connect(schema.field(input_index).metadata())
            .map(|value| serde_json::from_str::<serde_json::Value>(&value).map_err(|error| sql_exec_err(error.to_string())))
            .transpose()?.unwrap_or_else(|| serde_json::json!({}));
        let group = match input_metadata.get("ml_attr") {
            Some(serde_json::Value::String(value)) => serde_json::from_str::<serde_json::Value>(value).map_err(|error| sql_exec_err(error.to_string()))?,
            Some(value) => value.clone(),
            None => serde_json::json!({}),
        };
        let output_metadata = group.get("num_attrs").and_then(serde_json::Value::as_i64).filter(|size| *size >= 0)
            .map(|size| serde_json::json!({"ml_attr":{"num_attrs":size}}).to_string());
        let field_metadata = super::connect_metadata_to_field(output_metadata.as_deref())?;
        let params_json = serde_json::json!({"threshold_bits":threshold.to_bits()}).to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_binarizer_vector",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query.with_columns_with_metadata(vec![(output_col,expression,field_metadata)]).map_err(ConnectError::Sql)
    }

    fn ml_transform_polynomial_expansion(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "PolynomialExpansion input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "PolynomialExpansion input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "PolynomialExpansion output column {output_col:?} already exists"
            )));
        }
        let degree = if params.is_some_and(|params| params.params.contains_key("degree")) {
            param_i64(params, "degree").filter(|degree| *degree >= 1 && *degree <= i64::from(i32::MAX))
                .ok_or_else(|| sql_exec_err("PolynomialExpansion degree must be a positive INT".into()))? as usize
        } else { 2 };
        let expansion = PolynomialExpansion::new().with_degree(degree).map_err(|error| sql_exec_err(error.to_string()))?;
        let params_json = serde_json::json!({"degree": expansion.degree()}).to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_polynomial_expansion",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_vector_slicer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| "feature".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "slicedFeatures".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "VectorSlicer input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "VectorSlicer input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "VectorSlicer output column {output_col:?} already exists"
            )));
        }
        let indices = if params.is_some_and(|params| params.params.contains_key("indices")) {
            param_int_list(params, "indices").ok_or_else(|| sql_exec_err("VectorSlicer indices must be an integer array".into()))?
                .into_iter().map(|value| i32::try_from(value).map_err(|_| sql_exec_err("VectorSlicer index exceeds INT range".into())))
                .collect::<Result<Vec<_>,_>>()?
        } else { Vec::new() };
        let names = if params.is_some_and(|params| params.params.contains_key("names")) {
            param_string_list(params, "names").ok_or_else(|| sql_exec_err("VectorSlicer names must be a string array".into()))?
        } else { Vec::new() };
        VectorSlicer::new(indices.clone(), names.clone()).map_err(|error| sql_exec_err(error.to_string()))?;
        let metadata = super::arrow_metadata_to_connect(schema.field(input_index).metadata())
            .map(|value| serde_json::from_str::<serde_json::Value>(&value).map_err(|error| sql_exec_err(error.to_string())))
            .transpose()?.unwrap_or_else(|| serde_json::json!({}));
        let group = match metadata.get("ml_attr") {
            Some(serde_json::Value::String(value)) => serde_json::from_str::<serde_json::Value>(value).map_err(|error| sql_exec_err(error.to_string()))?,
            Some(value) => value.clone(),
            None => serde_json::json!({}),
        };
        let mut attributes = std::collections::BTreeMap::<i32,(String,serde_json::Value)>::new();
        if let Some(groups) = group.get("attrs").and_then(serde_json::Value::as_object) {
            for (kind,entries) in groups {
                if !matches!(kind.as_str(), "numeric" | "binary" | "nominal") {return Err(sql_exec_err(format!("unsupported vector attribute type {kind}")));}
                for attribute in entries.as_array().ok_or_else(|| sql_exec_err("vector attributes must be arrays".into()))? {
                    let index = attribute.get("idx").and_then(serde_json::Value::as_i64)
                        .and_then(|value| i32::try_from(value).ok()).filter(|value| *value >= 0)
                        .ok_or_else(|| sql_exec_err("invalid vector attribute index".into()))?;
                    if attributes.insert(index,(kind.clone(),attribute.clone())).is_some() {return Err(sql_exec_err("duplicate vector attribute index".into()));}
                }
            }
        }
        let mut selected = indices;
        for name in names {
            let mut matches = attributes.iter().filter(|(_,(_,attribute))| attribute.get("name").and_then(serde_json::Value::as_str)==Some(name.as_str()));
            let index = *matches.next().ok_or_else(|| sql_exec_err(format!("unknown vector feature name {name:?}")))?.0;
            if matches.next().is_some() {return Err(sql_exec_err(format!("ambiguous vector feature name {name:?}")));}
            selected.push(index);
        }
        VectorSlicer::by_indices(selected.clone()).map_err(|error| sql_exec_err(error.to_string()))?;
        if let Some(size) = group.get("num_attrs").and_then(serde_json::Value::as_i64) {
            if size < 0 || selected.iter().any(|index| i64::from(*index)>=size) {return Err(sql_exec_err("VectorSlicer index exceeds metadata feature count".into()));}
        }
        let mut output_attrs = serde_json::Map::new();
        for (output_index,input_index) in selected.iter().enumerate() {
            if let Some((kind,mut attribute)) = attributes.get(input_index).cloned() {
                attribute.as_object_mut().ok_or_else(|| sql_exec_err("vector attribute must be an object".into()))?
                    .insert("idx".into(),serde_json::json!(output_index));
                output_attrs.entry(kind).or_insert_with(|| serde_json::json!([])).as_array_mut().unwrap().push(attribute);
            }
        }
        let mut output_group = serde_json::json!({"num_attrs":selected.len()});
        if !output_attrs.is_empty() { output_group["attrs"] = serde_json::Value::Object(output_attrs); }
        let output_metadata = serde_json::json!({"ml_attr":output_group}).to_string();
        let field_metadata = super::connect_metadata_to_field(Some(&output_metadata))?;
        let params_json = serde_json::json!({"indices":selected}).to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_vector_slicer",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query.with_columns_with_metadata(vec![(output_col, expression, field_metadata)]).map_err(ConnectError::Sql)
    }

    fn ml_transform_elementwise_product(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_default();
        let output_col =
            param_string(params, "outputCol").unwrap_or_default();
        if input_col.is_empty() || output_col.is_empty() { return Err(sql_exec_err("ElementwiseProduct requires non-empty inputCol/outputCol".into())); }
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let ArrowDataType::Struct(fields) = schema.field(input_index).data_type() else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "ElementwiseProduct input column {input_col:?} must use Spark VectorUDT"
            )));
        };
        let field_names = fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        if field_names != ["type", "size", "indices", "values"] {
            return Err(ConnectError::UnsupportedPlan(format!(
                "ElementwiseProduct input column {input_col:?} must use Spark VectorUDT"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "ElementwiseProduct output column {output_col:?} already exists"
            )));
        }
        let weights = param_ml_vector(params, "scalingVec")?;
        let (indices, values) = match &weights {
            MlVector::Dense(values) => (None, values.as_slice()),
            MlVector::Sparse(vector) => (Some(vector.indices()), vector.values()),
        };
        let params_json = serde_json::json!({
            "size": weights.size(),
            "indices": indices,
            "values_bits": values.iter().map(|value| value.to_bits()).collect::<Vec<_>>(),
        }).to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_elementwise_product",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_count_vectorizer(
        &self,
        query: &NativeQuery,
        model: &CountVectorizerModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col =
            param_string(params, "inputCol").unwrap_or_else(|| model.input_col().to_string());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| model.output_col().to_string());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        match schema.field(input_index).data_type() {
            ArrowDataType::List(field) | ArrowDataType::LargeList(field)
                if matches!(field.data_type(), ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View) => {},
            _ => return Err(ConnectError::UnsupportedPlan("CountVectorizer input must be array<string>".into())),
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "CountVectorizer output column {output_col:?} already exists"
            )));
        }
        let params_json = serde_json::json!({
            "vocabulary": model.vocabulary(),
            "min_tf": param_f64(params, "minTF").unwrap_or(model.min_tf()).to_string(),
            "binary": param_bool(params, "binary").unwrap_or(model.binary()),
        })
        .to_string();
        let expression = self
            .sql
            .call_native_function(
                "spark_ml_count_vectorizer",
                vec![col(&input_col), lit(params_json)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, expression)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_hashing_tf(&self, query: &NativeQuery, params: Option<&proto::MlParams>) -> Result<NativeQuery, ConnectError> {
        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "words".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "featuresTF".into());
        let num_features = param_usize(params, "numFeatures").unwrap_or(1 << 18);
        let hasher = HashingTF::new().with_num_features(num_features).map_err(|error| sql_exec_err(error.to_string()))?
            .with_binary(param_bool(params, "binary").unwrap_or(false));
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let field = match schema.field(input_index).data_type() {
            ArrowDataType::List(field) | ArrowDataType::LargeList(field) => field,
            _ => return Err(ConnectError::UnsupportedPlan("HashingTF input must be an array".into())),
        };
        if !matches!(field.data_type(), ArrowDataType::Null | ArrowDataType::Boolean | ArrowDataType::Int8 | ArrowDataType::Int16 | ArrowDataType::Int32 | ArrowDataType::Int64 | ArrowDataType::Float32 | ArrowDataType::Float64 | ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View) {
            return Err(ConnectError::UnsupportedPlan(format!("HashingTF term type {} is not supported", field.data_type())));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!("HashingTF output column {output_col:?} already exists")));
        }
        let config = serde_json::json!({"num_features": hasher.num_features(), "binary": hasher.binary()}).to_string();
        let expression = self.sql.call_native_function("spark_ml_hashing_tf", vec![col(&input_col), lit(config)]).map_err(ConnectError::Sql)?;
        query.with_column(&output_col, expression).map_err(ConnectError::Sql)
    }

    async fn ml_transform_bucketizer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const INVALID_COUNT_COLUMN: &str = "__spark_rust_bucketizer_invalid_count";

        let splits = param_double_list(params, "splits").ok_or_else(|| {
            ConnectError::UnsupportedPlan("Bucketizer requires a numeric splits array".into())
        })?;
        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "bucket".into());
        let handle_invalid = match param_string(params, "handleInvalid").as_deref() {
            None | Some("error") => BucketizerHandleInvalid::Error,
            Some("skip") => BucketizerHandleInvalid::Skip,
            Some("keep") => BucketizerHandleInvalid::Keep,
            Some(other) => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "Bucketizer handleInvalid {other:?} is not supported (error/skip/keep only)"
                )));
            }
        };
        let bucketizer = Bucketizer::new(splits)
            .map_err(|error| sql_exec_err(error.to_string()))?
            .with_input_col(input_col.clone())
            .with_output_col(output_col.clone())
            .with_handle_invalid(handle_invalid);
        bucketizer
            .validate_columns()
            .map_err(|error| sql_exec_err(error.to_string()))?;

        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if !matches!(
            schema.field(input_index).data_type(),
            ArrowDataType::Int8
                | ArrowDataType::Int16
                | ArrowDataType::Int32
                | ArrowDataType::Int64
                | ArrowDataType::UInt8
                | ArrowDataType::UInt16
                | ArrowDataType::UInt32
                | ArrowDataType::UInt64
                | ArrowDataType::Float16
                | ArrowDataType::Float32
                | ArrowDataType::Float64
                | ArrowDataType::Decimal32(_, _)
                | ArrowDataType::Decimal64(_, _)
                | ArrowDataType::Decimal128(_, _)
                | ArrowDataType::Decimal256(_, _)
        ) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "ML input column {input_col:?} must be numeric"
            )));
        }

        let value =
            datafusion::logical_expr::expr_fn::cast(col(&input_col), ArrowDataType::Float64);
        let is_nan = datafusion::functions::math::isnan().call(vec![value.clone()]);
        let mut invalid_checks = Vec::new();
        if handle_invalid == BucketizerHandleInvalid::Error {
            invalid_checks.push(is_nan.clone());
        }
        let splits = bucketizer.splits();
        if splits[0].is_finite() {
            invalid_checks.push(value.clone().lt(lit(splits[0])));
        }
        if splits[splits.len() - 1].is_finite() {
            invalid_checks.push(value.clone().gt(lit(splits[splits.len() - 1])));
        }
        if let Some(invalid_condition) = invalid_checks.into_iter().reduce(Expr::or) {
            let invalid_query = query
                .filter(invalid_condition)
                .map_err(ConnectError::Sql)?
                .aggregate(
                    Vec::new(),
                    vec![aggregate_functions::count(lit(1_i32)).alias(INVALID_COUNT_COLUMN)],
                )
                .map_err(ConnectError::Sql)?;
            let invalid_count = extract_count_result(
                &invalid_query.arrow_schema(),
                &invalid_query.collect().await.map_err(ConnectError::Sql)?,
                INVALID_COUNT_COLUMN,
            )?;
            if invalid_count > 0 {
                return Err(sql_exec_err(
                    "Bucketizer input contains NaN or values outside configured split bounds"
                        .into(),
                ));
            }
        }

        let query = if handle_invalid == BucketizerHandleInvalid::Skip {
            let not_nan = Expr::Not(Box::new(is_nan.clone()));
            query
                .filter(value.clone().is_not_null().and(not_nan))
                .map_err(ConnectError::Sql)?
        } else {
            query.clone()
        };

        let mut bucket_expression = datafusion::logical_expr::expr_fn::when(
            value.clone().is_null(),
            lit(ScalarValue::Float64(None)),
        );
        if handle_invalid == BucketizerHandleInvalid::Keep {
            bucket_expression = bucket_expression.when(is_nan, lit((splits.len() - 1) as f64));
        }
        for (index, boundary) in splits.iter().enumerate().take(splits.len() - 1).skip(1) {
            bucket_expression =
                bucket_expression.when(value.clone().lt(lit(*boundary)), lit((index - 1) as f64));
        }
        let bucket_expression = bucket_expression
            .otherwise(lit((splits.len() - 2) as f64))
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, bucket_expression)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_index_to_string(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const INVALID_COUNT_COLUMN: &str = "__spark_rust_index_to_string_invalid_count";

        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "predictionIdx".into());
        let output_col =
            param_string(params, "outputCol").unwrap_or_else(|| "predictedLabel".into());
        let labels = param_string_list(params, "labels").ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "IndexToString requires explicit labels when nominal column metadata is unavailable"
                    .into(),
            )
        })?;
        if labels.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "IndexToString requires non-empty explicit labels when nominal column metadata is unavailable"
                    .into(),
            ));
        }

        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if !matches!(
            schema.field(input_index).data_type(),
            ArrowDataType::Int8
                | ArrowDataType::Int16
                | ArrowDataType::Int32
                | ArrowDataType::Int64
                | ArrowDataType::UInt8
                | ArrowDataType::UInt16
                | ArrowDataType::UInt32
                | ArrowDataType::UInt64
                | ArrowDataType::Float16
                | ArrowDataType::Float32
                | ArrowDataType::Float64
                | ArrowDataType::Decimal32(_, _)
                | ArrowDataType::Decimal64(_, _)
                | ArrowDataType::Decimal128(_, _)
                | ArrowDataType::Decimal256(_, _)
        ) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "IndexToString input column {input_col:?} must be numeric"
            )));
        }
        if schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!(
                "Output column {output_col} already exists."
            )));
        }

        let labels =
            serde_json::to_string(&labels).map_err(|error| sql_exec_err(error.to_string()))?;
        let output = self
            .sql
            .call_native_function(
                "spark_ml_index_to_string",
                vec![col(&input_col), lit(labels)],
            )
            .map_err(ConnectError::Sql)?;
        let invalid_query = query
            .filter(output.clone().is_null())
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(INVALID_COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        let invalid_count = extract_count_result(
            &invalid_query.arrow_schema(),
            &invalid_query.collect().await.map_err(ConnectError::Sql)?,
            INVALID_COUNT_COLUMN,
        )?;
        if invalid_count > 0 {
            return Err(sql_exec_err(format!(
                "IndexToString input column {input_col:?} contains null, a cast overflow, or an index outside the labels"
            )));
        }

        query
            .with_column(&output_col, output)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_tokenizer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const NULL_COUNT_COLUMN: &str = "__spark_rust_tokenizer_null_count";

        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "words".into());
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if schema.field(input_index).data_type() != &ArrowDataType::Utf8 {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Tokenizer input column {input_col:?} must be STRING"
            )));
        }

        let null_query = query
            .filter(col(&input_col).is_null())
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(NULL_COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        let null_count = extract_count_result(
            &null_query.arrow_schema(),
            &null_query.collect().await.map_err(ConnectError::Sql)?,
            NULL_COUNT_COLUMN,
        )?;
        if null_count > 0 {
            return Err(sql_exec_err(
                "Tokenizer input column contains null values".into(),
            ));
        }

        let lowered = super::scalar_functions::lower(col(&input_col));
        let words = self
            .sql
            .call_native_function(
                "split",
                vec![lowered, lit("[\\x20\\t\\n\\x0B\\x0C\\r]"), lit(0_i32)],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, words)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_regex_tokenizer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const NULL_COUNT_COLUMN: &str = "__spark_rust_regex_tokenizer_null_count";

        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "sentence".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "words".into());
        let pattern = param_string(params, "pattern").unwrap_or_else(|| r"\s+".into());
        let gaps = param_bool(params, "gaps").unwrap_or(true);
        let min_token_length = param_i64(params, "minTokenLength").unwrap_or(1);
        let min_token_length = i32::try_from(min_token_length).map_err(|_| {
            sql_exec_err(format!(
                "RegexTokenizer minTokenLength {min_token_length} exceeds INT32"
            ))
        })?;
        let to_lowercase = param_bool(params, "toLowercase").unwrap_or(true);
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if schema.field(input_index).data_type() != &ArrowDataType::Utf8 {
            return Err(ConnectError::UnsupportedPlan(format!(
                "RegexTokenizer input column {input_col:?} must be STRING"
            )));
        }

        let null_query = query
            .filter(col(&input_col).is_null())
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(NULL_COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        let null_count = extract_count_result(
            &null_query.arrow_schema(),
            &null_query.collect().await.map_err(ConnectError::Sql)?,
            NULL_COUNT_COLUMN,
        )?;
        if null_count > 0 {
            return Err(sql_exec_err(
                "RegexTokenizer input column contains null values".into(),
            ));
        }

        let tokens = self
            .sql
            .call_native_function(
                "spark_ml_regex_tokenizer",
                vec![
                    col(&input_col),
                    lit(pattern),
                    lit(gaps),
                    lit(min_token_length),
                    lit(to_lowercase),
                ],
            )
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, tokens)
            .map_err(ConnectError::Sql)
    }

    async fn ml_transform_stop_words_remover(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const NULL_COUNT_COLUMN: &str = "__spark_rust_stop_words_null_count";

        let input_columns = param_string_list(params, "inputCols").filter(|cols| !cols.is_empty());
        let output_columns =
            param_string_list(params, "outputCols").filter(|cols| !cols.is_empty());
        let column_pairs = if let Some(input_columns) = input_columns {
            let output_columns = output_columns.ok_or_else(|| {
                sql_exec_err("StopWordsRemover inputCols requires matching outputCols".into())
            })?;
            if input_columns.len() != output_columns.len() {
                return Err(sql_exec_err(format!(
                    "StopWordsRemover inputCols has {} entries but outputCols has {}",
                    input_columns.len(),
                    output_columns.len()
                )));
            }
            input_columns
                .into_iter()
                .zip(output_columns)
                .collect::<Vec<_>>()
        } else {
            vec![(
                param_string(params, "inputCol").unwrap_or_else(|| "input".into()),
                param_string(params, "outputCol").unwrap_or_else(|| "filtered".into()),
            )]
        };
        if column_pairs.is_empty() {
            return Err(sql_exec_err(
                "StopWordsRemover requires at least one input/output column pair".into(),
            ));
        }

        let schema = query.arrow_schema();
        let mut null_conditions = Vec::with_capacity(column_pairs.len());
        for (input_col, _) in &column_pairs {
            let input_index = schema.index_of(input_col)?;
            let item_type = match schema.field(input_index).data_type() {
                ArrowDataType::List(field) | ArrowDataType::LargeList(field) => field.data_type(),
                _ => &ArrowDataType::Null,
            };
            if item_type != &ArrowDataType::Utf8 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "StopWordsRemover input column {input_col:?} must be ARRAY<STRING>"
                )));
            }
            null_conditions.push(col(input_col).is_null());
        }
        let null_condition = null_conditions
            .into_iter()
            .reduce(|left, right| left.or(right))
            .ok_or_else(|| sql_exec_err("StopWordsRemover requires an input column".into()))?;
        let null_query = query
            .filter(null_condition)
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(NULL_COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        let null_count = extract_count_result(
            &null_query.arrow_schema(),
            &null_query.collect().await.map_err(ConnectError::Sql)?,
            NULL_COUNT_COLUMN,
        )?;
        if null_count > 0 {
            return Err(sql_exec_err(
                "StopWordsRemover input column contains null arrays".into(),
            ));
        }

        let stop_words = param_string_list(params, "stopWords")
            .unwrap_or_else(|| StopWordsRemover::new().stop_words().to_vec());
        let stop_words_json =
            serde_json::to_string(&stop_words).map_err(|error| sql_exec_err(error.to_string()))?;
        let case_sensitive = param_bool(params, "caseSensitive").unwrap_or(false);
        let locale = param_string(params, "locale").unwrap_or_default();
        let mut transformed: Option<NativeQuery> = None;
        for (input_col, output_col) in column_pairs {
            let words = self
                .sql
                .call_native_function(
                    "spark_ml_stop_words_remover",
                    vec![
                        col(&input_col),
                        lit(stop_words_json.clone()),
                        lit(case_sensitive),
                        lit(locale.clone()),
                    ],
                )
                .map_err(ConnectError::Sql)?;
            let base = transformed.as_ref().unwrap_or(query);
            transformed = Some(
                base.with_column(&output_col, words)
                    .map_err(ConnectError::Sql)?,
            );
        }
        transformed
            .ok_or_else(|| sql_exec_err("StopWordsRemover produced no output columns".into()))
    }

    async fn ml_transform_ngram(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        const NULL_COUNT_COLUMN: &str = "__spark_rust_ngram_null_count";

        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "ngrams".into());
        let n = param_i64(params, "n").unwrap_or(2);
        let n = i32::try_from(n).map_err(|_| sql_exec_err(format!("NGram n {n} exceeds INT32")))?;
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        let item_type = match schema.field(input_index).data_type() {
            ArrowDataType::List(field) | ArrowDataType::LargeList(field) => field.data_type(),
            _ => &ArrowDataType::Null,
        };
        if item_type != &ArrowDataType::Utf8 {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NGram input column {input_col:?} must be ARRAY<STRING>"
            )));
        }

        let null_query = query
            .filter(col(&input_col).is_null())
            .map_err(ConnectError::Sql)?
            .aggregate(
                Vec::new(),
                vec![aggregate_functions::count(lit(1_i32)).alias(NULL_COUNT_COLUMN)],
            )
            .map_err(ConnectError::Sql)?;
        let null_count = extract_count_result(
            &null_query.arrow_schema(),
            &null_query.collect().await.map_err(ConnectError::Sql)?,
            NULL_COUNT_COLUMN,
        )?;
        if null_count > 0 {
            return Err(sql_exec_err(
                "NGram input column contains null arrays".into(),
            ));
        }

        let ngrams = self
            .sql
            .call_native_function("spark_ml_ngram", vec![col(&input_col), lit(n)])
            .map_err(ConnectError::Sql)?;
        query
            .with_column(&output_col, ngrams)
            .map_err(ConnectError::Sql)
    }

    fn ml_transform_binarizer_multi(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let params = params
            .ok_or_else(|| sql_exec_err("Binarizer requires multi-column parameters".into()))?;
        if params.params.contains_key("inputCol") || params.params.contains_key("outputCol") {
            return Err(sql_exec_err(
                "Binarizer single-column and multi-column parameters are mutually exclusive".into(),
            ));
        }
        let inputs = param_string_list(Some(params), "inputCols")
            .ok_or_else(|| sql_exec_err("Binarizer requires inputCols string array".into()))?;
        let outputs = param_string_list(Some(params), "outputCols")
            .ok_or_else(|| sql_exec_err("Binarizer requires outputCols string array".into()))?;
        if inputs.len() != outputs.len() {
            return Err(sql_exec_err(
                "Binarizer inputCols/outputCols lengths differ".into(),
            ));
        }
        let thresholds = if params.params.contains_key("thresholds") {
            if params.params.contains_key("threshold") {
                return Err(sql_exec_err(
                    "exactly one of threshold and thresholds may be explicitly set".into(),
                ));
            }
            let values = param_double_list(Some(params), "thresholds")
                .ok_or_else(|| sql_exec_err("Binarizer thresholds must be numeric array".into()))?;
            if values.len() != inputs.len() {
                return Err(sql_exec_err(
                    "Binarizer thresholds/inputCols lengths differ".into(),
                ));
            }
            values
        } else {
            let value = if params.params.contains_key("threshold") {
                param_f64(Some(params), "threshold")
                    .ok_or_else(|| sql_exec_err("Binarizer threshold must be numeric".into()))?
            } else {
                0.0
            };
            vec![value; inputs.len()]
        };
        let schema = query.arrow_schema();
        let mut seen = std::collections::HashSet::new();
        let mut vector_inputs = Vec::with_capacity(inputs.len());
        for ((input, output), threshold) in inputs.iter().zip(&outputs).zip(&thresholds) {
            if output.is_empty() || !seen.insert(output) || schema.field_with_name(output).is_ok() {
                return Err(sql_exec_err(format!(
                    "Binarizer output column {output:?} is empty, duplicated or already exists"
                )));
            }
            let field = schema.field_with_name(input)?;
            match field.data_type() {
                ArrowDataType::Float64 => vector_inputs.push(false),
                ArrowDataType::Struct(fields)
                    if fields
                        .iter()
                        .map(|field| field.name().as_str())
                        .collect::<Vec<_>>()
                        == ["type", "size", "indices", "values"] =>
                {
                    if threshold.is_nan() {
                        return Err(sql_exec_err(
                            "Binarizer vector threshold cannot be NaN".into(),
                        ));
                    }
                    vector_inputs.push(true);
                }
                _ => {
                    return Err(sql_exec_err(format!(
                        "Binarizer input column {input:?} must be Double or VectorUDT"
                    )));
                }
            }
        }
        let mut transformed = query.clone();
        for (((input, output), threshold), vector) in inputs
            .into_iter()
            .zip(outputs)
            .zip(thresholds)
            .zip(vector_inputs)
        {
            let params = proto::MlParams {
                params: [
                    (
                        "inputCol".into(),
                        scalar_to_connect_literal(ScalarValue::Utf8(Some(input)))?,
                    ),
                    (
                        "outputCol".into(),
                        scalar_to_connect_literal(ScalarValue::Utf8(Some(output)))?,
                    ),
                    (
                        "threshold".into(),
                        scalar_to_connect_literal(ScalarValue::Float64(Some(threshold)))?,
                    ),
                ]
                .into_iter()
                .collect(),
            };
            transformed = if vector {
                self.ml_transform_binarizer_vector(&transformed, Some(&params))?
            } else {
                self.ml_transform_binarizer(&transformed, Some(&params))?
            };
        }
        Ok(transformed)
    }

    fn ml_transform_binarizer(
        &self,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col = param_string(params, "inputCol").unwrap_or_else(|| "input".into());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let threshold = param_f64(params, "threshold").unwrap_or(0.0);
        let schema = query.arrow_schema();
        let input_index = schema.index_of(&input_col)?;
        if output_col.is_empty() || schema.field_with_name(&output_col).is_ok() {
            return Err(sql_exec_err(format!("Binarizer output column {output_col:?} is empty or already exists")));
        }
        if !matches!(
            schema.field(input_index).data_type(),
            ArrowDataType::Float64
                | ArrowDataType::Float32
                | ArrowDataType::Int64
                | ArrowDataType::Int32
        ) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "Binarizer scalar input column {input_col:?} must be Float64, Float32, Int64, or Int32"
            )));
        }

        let value =
            datafusion::logical_expr::expr_fn::cast(col(&input_col), ArrowDataType::Float64);
        let not_nan = Expr::Not(Box::new(
            datafusion::functions::math::isnan().call(vec![value.clone()]),
        ));
        let is_one = value
            .clone()
            .is_not_null()
            .and(not_nan)
            .and(value.gt(lit(threshold)));
        let expression = datafusion::logical_expr::expr_fn::when(is_one, lit(1.0_f64))
            .otherwise(lit(0.0_f64))
            .map_err(ConnectError::Sql)?;
        let metadata = super::connect_metadata_to_field(Some(r#"{"ml_attr":{"type":"binary"}}"#))?;
        query
            .with_columns_with_metadata(vec![(output_col, expression, metadata)])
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
                preds.push(
                    assignment
                        .get(&src)
                        .copied()
                        .map(|c| c as f64)
                        .unwrap_or(-1.0),
                );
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
                ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Utf8, true))),
                true,
            ));
        } else if is_scalar_output {
            out_fields.push(Field::new(output_col.clone(), ArrowDataType::Float64, true));
        } else {
            out_fields.push(Field::new(
                output_col.clone(),
                vector_udt_field_type(),
                true,
            ));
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
                                rows.push(
                                    remover
                                        .transform(Some(&as_options))
                                        .map(|v| v.into_iter().filter_map(|o| o).collect()),
                                );
                            }
                        }
                    }
                } else {
                    let mut ngram = NGram::new();
                    if let Some(n) = param_usize(params, "n") {
                        ngram = ngram.with_n(n).map_err(|e| sql_exec_err(e.to_string()))?;
                    }
                    for list in &lists {
                        let as_options: Option<Vec<Option<String>>> = list
                            .as_ref()
                            .map(|values| values.iter().map(|v| Some(v.clone())).collect());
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
                    let preds: Vec<f64> = slice
                        .iter()
                        .map(|v| binarizer.transform_scalar(*v))
                        .collect();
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
                            let scaling =
                                param_double_list(params, "scalingVec").ok_or_else(|| {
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
                            dct.transform(vector)
                                .map_err(|e| sql_exec_err(e.to_string()))?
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
                            let indices: Vec<i32> = indices.into_iter().map(|v| v as i32).collect();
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
            ConnectError::UnsupportedPlan("VectorAssembler requires the inputCols param".into())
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
                            let scalar = ScalarValue::try_from_array(array, row)
                                .map_err(ConnectError::Sql)?;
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
                let model = self.ml_get_model(
                    &get_size
                        .model_ref
                        .as_ref()
                        .map(|r| r.id.clone())
                        .unwrap_or_default(),
                )?;
                Ok(param_result(ScalarValue::Int64(Some(
                    ml_model_size_bytes(&model) as i64,
                )))?)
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
            Some(proto::ml_command::Command::Fetch(fetch))
                if fetch.methods.len() == 1 && fetch.methods[0].method == "evaluate" =>
            {
                use proto::fetch::method::args::ArgsType;
                let dataset = match fetch.methods[0].args.first().and_then(|a| a.args_type.as_ref()) {
                    Some(ArgsType::Input(relation)) => relation.clone(),
                    _ => return Err(ml_err("evaluate needs a dataset")),
                };
                let create = proto::ml_command::CreateSummary {
                    model_ref: fetch.obj_ref.clone(),
                    dataset: Some(dataset),
                };
                self.ml_summary_for(&create, false).await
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

    fn ml_write(
        &self,
        write: &proto::ml_command::Write,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let path = std::path::Path::new(&write.path);
        let overwrite = write.should_overwrite.unwrap_or(false);
        if path.exists() && !overwrite {
            return Err(ConnectError::Sql(
                datafusion::common::DataFusionError::Execution(format!(
                    "path {} already exists and should_overwrite is false",
                    write.path
                )),
            ));
        }
        if overwrite && path.exists() {
            std::fs::remove_dir_all(path).map_err(|e| {
                ConnectError::Sql(datafusion::common::DataFusionError::Execution(format!(
                    "failed to remove existing path {}: {e}",
                    write.path
                )))
            })?;
        }
        let exec_err =
            |e: String| ConnectError::Sql(datafusion::common::DataFusionError::Execution(e));
        match write.r#type.as_ref() {
            Some(proto::ml_command::write::Type::ObjRef(reference)) => {
                let model = self.ml_get_model(&reference.id)?;
                match &model {
                    FittedMlModel::GeneralizedLinearRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::IsotonicRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::AFTSurvivalRegression(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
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
                    FittedMlModel::OneHotEncoder(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::StandardScaler(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::MaxAbsScaler(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::Imputer(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::TargetEncoder(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::FPGrowth(m) => {
                        let list_type = ArrowDataType::List(Arc::new(Field::new("element", m.item_type.clone(), true)));
                        let sets = m.model.freq_itemsets();
                        let items = typed_lists(&sets.iter().map(|s| s.items.clone()).collect::<Vec<_>>(), &list_type)?;
                        let items = items.as_any().downcast_ref::<ListArray>().ok_or_else(|| ml_err("FPGrowth items"))?;
                        engine_ml::write_fpgrowth_model(
                            std::path::Path::new(path),
                            m.model.model_uid(),
                            &m.items_col,
                            &m.prediction_col,
                            m.model.min_confidence(),
                            m.model.transaction_count(),
                            items,
                            sets.iter().map(|s| s.frequency as i64).collect(),
                        )
                        .map_err(ml_err)?
                    }
                    FittedMlModel::RFormula(model) => {
                        model.save(path).map_err(|e| exec_err(e.to_string()))?
                    }
                    FittedMlModel::VectorFeature(model) => model.save(path)?,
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
                            uuid::Uuid::new_v4()
                                .simple()
                                .to_string()
                                .chars()
                                .take(12)
                                .collect::<String>()
                        );
                        let mut param_map = serde_json::Map::new();
                        param_map.insert(
                            "srcCol".to_string(),
                            serde_json::Value::String(model.src_col.clone()),
                        );
                        param_map.insert(
                            "dstCol".to_string(),
                            serde_json::Value::String(model.dst_col.clone()),
                        );
                        param_map.insert(
                            "weightCol".to_string(),
                            serde_json::Value::String(model.weight_col.clone()),
                        );
                        engine_ml::spark_write_estimator_metadata(
                            path,
                            "org.apache.spark.ml.clustering.PowerIterationClusteringModel",
                            &uid,
                            param_map,
                            serde_json::Map::new(),
                        )
                        .map_err(|e| exec_err(e))?;
                        let data_dir = path.join("data");
                        std::fs::create_dir_all(&data_dir)
                            .map_err(|e| exec_err(format!("create PIC data dir: {e}")))?;
                        let assignment: serde_json::Map<String, serde_json::Value> = model
                            .assignment
                            .iter()
                            .map(|(vertex, cluster)| {
                                (
                                    vertex.to_string(),
                                    serde_json::Value::Number((*cluster as u64).into()),
                                )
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
                let (param_map, default_map) =
                    ml_operator_write_maps(operator, write.params.as_ref());
                let uid = if operator.uid.is_empty() {
                    uuid::Uuid::new_v4().to_string()
                } else {
                    operator.uid.clone()
                };
                engine_ml::spark_write_estimator_metadata(
                    path,
                    &operator.name,
                    &uid,
                    param_map,
                    default_map,
                )
                .map_err(exec_err)?;
                Ok(proto::MlCommandResult { result_type: None })
            }
            None => Err(ConnectError::UnsupportedPlan(
                "ML Write has no operator or object reference".into(),
            )),
        }
    }

    fn ml_read(
        &self,
        read: &proto::ml_command::Read,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let path = std::path::Path::new(&read.path);
        let operator = read
            .operator
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Read has no operator".into()))?;
        // Unfitted operators (transformers, estimators, evaluators) are only
        // their params: Spark answers with the operator name and params.
        let is_model = operator.r#type == proto::ml_operator::OperatorType::Model as i32;
        if !is_model && operator.name != "org.apache.spark.ml.clustering.PowerIterationClustering" {
            let (uid, params) = engine_ml::spark_read_estimator_metadata(path, &operator.name)
                .map_err(sql_exec_err)?;
            let params = params
                .iter()
                .filter_map(|(key, value)| {
                    let literal = scalar_to_connect_literal(json_param_scalar(value)?).ok()?;
                    Some((key.clone(), literal))
                })
                .collect();
            return Ok(proto::MlCommandResult {
                result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                    proto::ml_command_result::MlOperatorInfo {
                        uid: Some(uid),
                        params: Some(proto::MlParams { params }),
                        warning_message: None,
                        r#type: Some(proto::ml_command_result::ml_operator_info::Type::Name(
                            operator.name.clone(),
                        )),
                    },
                )),
            });
        }
        let (model, uid, params) = match operator.name.as_str() {
            "org.apache.spark.ml.regression.LinearRegressionModel" => {
                let model = LinearRegressionModel::load(path).map_err(|e| {
                    ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                        e.to_string(),
                    ))
                })?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::LinearRegression(model), uid, params)
            }
            "org.apache.spark.ml.regression.GeneralizedLinearRegressionModel" => {
                let model = GeneralizedLinearRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::GeneralizedLinearRegression(model), uid, params)
            }
            "org.apache.spark.ml.regression.IsotonicRegressionModel" => {
                let model = IsotonicRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::IsotonicRegression(model), uid, params)
            }
            "org.apache.spark.ml.regression.AFTSurvivalRegressionModel" => {
                let model = AFTSurvivalRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(model.features_col(), model.label_col(), model.prediction_col(), None);
                (FittedMlModel::AFTSurvivalRegression(model), uid, params)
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
                            let params = model_params_proto(
                                model.features_col(),
                                model.label_col(),
                                model.prediction_col(),
                                None,
                            );
                            (
                                FittedMlModel::MulticlassLogisticRegression(model),
                                uid,
                                params,
                            )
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
                let model = DecisionTreeClassificationModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::DecisionTreeClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.DecisionTreeRegressionModel" => {
                let model = DecisionTreeRegressionModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::DecisionTreeRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.RandomForestClassificationModel" => {
                let model = RandomForestClassificationModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::RandomForestClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.RandomForestRegressionModel" => {
                let model = RandomForestRegressionModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::RandomForestRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.GBTClassificationModel" => {
                let model =
                    GBTClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::GBTClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.GBTRegressionModel" => {
                let model =
                    GBTRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::GBTRegressor(model), uid, params)
            }
            "org.apache.spark.ml.classification.LinearSVCModel" => {
                let model = LinearSVCModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::LinearSVC(model), uid, params)
            }
            "org.apache.spark.ml.classification.NaiveBayesModel" => {
                let model = NaiveBayesModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::NaiveBayes(model), uid, params)
            }
            "org.apache.spark.ml.clustering.KMeansModel" => {
                let model = KMeansModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(
                    model.features_col().to_string(),
                ))) {
                    params_map.insert("featuresCol".to_string(), lit);
                }
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(
                    model.prediction_col().to_string(),
                ))) {
                    params_map.insert("predictionCol".to_string(), lit);
                }
                (
                    FittedMlModel::KMeans(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel" => {
                let model = MultilayerPerceptronClassificationModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (
                    FittedMlModel::MultilayerPerceptronClassifier(model),
                    uid,
                    params,
                )
            }
            "org.apache.spark.ml.classification.FMClassificationModel" => {
                let model =
                    FMClassificationModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::FMClassifier(model), uid, params)
            }
            "org.apache.spark.ml.regression.FMRegressionModel" => {
                let model =
                    FMRegressionModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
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
                (
                    FittedMlModel::ALS(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.clustering.LDAModel" => {
                let model = LocalLDAModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [
                    ("featuresCol", model.features_col().to_string()),
                    (
                        "topicDistributionCol",
                        model.topic_distribution_col().to_string(),
                    ),
                ] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (
                    FittedMlModel::LDA(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.classification.OneVsRestModel" => {
                let model = OneVsRestModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = model_params_proto(
                    model.features_col(),
                    model.label_col(),
                    model.prediction_col(),
                    None,
                );
                (FittedMlModel::OneVsRest(model), uid, params)
            }
            "org.apache.spark.ml.feature.StringIndexerModel" => {
                let model =
                    StringIndexerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                if model.is_multi() {
                    let columns = model.columns();
                    for (key, values) in [
                        ("inputCols", columns.iter().map(|c| c.0).collect::<Vec<_>>()),
                        ("outputCols", columns.iter().map(|c| c.1).collect::<Vec<_>>()),
                    ] {
                        params_map.insert(key.to_string(), string_list_literal(&values));
                    }
                } else {
                    for (key, value) in [
                        ("inputCol", model.input_col().to_string()),
                        ("outputCol", model.output_col().to_string()),
                    ] {
                        if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                            params_map.insert(key.to_string(), lit);
                        }
                    }
                }
                (
                    FittedMlModel::StringIndexer(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.feature.OneHotEncoderModel" => {
                let model =
                    OneHotEncoderModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                params_map.insert(
                    "inputCols".to_string(),
                    connect_string_array_literal(model.input_cols()),
                );
                params_map.insert(
                    "outputCols".to_string(),
                    connect_string_array_literal(model.output_cols()),
                );
                (
                    FittedMlModel::OneHotEncoder(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.feature.StandardScalerModel" => {
                let model =
                    FittedStandardScaler::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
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
                (
                    FittedMlModel::StandardScaler(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            name if VectorFeatureFitted::class_names().contains(&name) => {
                let model = VectorFeatureFitted::load(name, path)?;
                let uid = model.uid();
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [(model.input_param(), model.input_col.clone()), ("outputCol", model.output_col.clone())] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::VectorFeature(Arc::new(model)), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.fpm.FPGrowthModel" => {
                let persisted = engine_ml::read_fpgrowth_model(std::path::Path::new(path)).map_err(ml_err)?;
                let item_type = persisted.items.first().map_or(ArrowDataType::Utf8, |a| a.data_type().clone());
                let text = ArrowDataType::Utf8;
                let mut itemsets = Vec::with_capacity(persisted.items.len());
                for (items, freq) in persisted.items.iter().zip(&persisted.freqs) {
                    let items = datafusion::arrow::compute::cast(items, &text)?;
                    let items = items.as_any().downcast_ref::<StringArray>().ok_or_else(|| ml_err("FPGrowth items"))?;
                    itemsets.push(((0..items.len()).map(|i| items.value(i).to_string()).collect(), *freq));
                }
                let uid = persisted.uid.clone();
                let model = engine_ml::FPGrowthModel::from_itemsets(
                    persisted.uid,
                    itemsets,
                    persisted.transaction_count,
                    persisted.min_confidence,
                    persisted.items_col.clone(),
                    persisted.prediction_col.clone(),
                )
                .map_err(ml_err)?;
                let mut params_map = std::collections::HashMap::new();
                for (key, value) in [("itemsCol", persisted.items_col.clone()), ("predictionCol", persisted.prediction_col.clone())] {
                    if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value))) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Float64(Some(persisted.min_confidence))) {
                    params_map.insert("minConfidence".to_string(), lit);
                }
                (
                    FittedMlModel::FPGrowth(Arc::new(FpGrowthFitted {
                        model,
                        item_type,
                        items_col: persisted.items_col,
                        prediction_col: persisted.prediction_col,
                    })),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.feature.RFormulaModel" => {
                let model = engine_ml::RFormulaModel::load(path).map_err(ml_err)?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                if let Ok(lit) = scalar_to_connect_literal(ScalarValue::Utf8(Some(model.formula().to_string()))) {
                    params_map.insert("formula".to_string(), lit);
                }
                (FittedMlModel::RFormula(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.feature.TargetEncoderModel" => {
                let model = engine_ml::TargetEncoderModel::load(path).map_err(ml_err)?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, values) in [("inputCols", model.input_cols()), ("outputCols", model.output_cols())] {
                    let list = ScalarValue::List(ScalarValue::new_list_nullable(
                        &values.iter().map(|v| ScalarValue::Utf8(Some(v.clone()))).collect::<Vec<_>>(),
                        &ArrowDataType::Utf8,
                    ));
                    if let Ok(lit) = scalar_to_connect_literal(list) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::TargetEncoder(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.feature.ImputerModel" => {
                let model = engine_ml::ImputerModel::load(path).map_err(ml_err)?;
                let uid = model.uid().to_string();
                let mut params_map = std::collections::HashMap::new();
                for (key, values) in [("inputCols", model.input_cols()), ("outputCols", model.output_cols())] {
                    let list = ScalarValue::List(ScalarValue::new_list_nullable(
                        &values.iter().map(|v| ScalarValue::Utf8(Some(v.clone()))).collect::<Vec<_>>(),
                        &ArrowDataType::Utf8,
                    ));
                    if let Ok(lit) = scalar_to_connect_literal(list) {
                        params_map.insert(key.to_string(), lit);
                    }
                }
                (FittedMlModel::Imputer(model), uid, proto::MlParams { params: params_map })
            }
            "org.apache.spark.ml.feature.MaxAbsScalerModel" => {
                let model =
                    MaxAbsScalerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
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
                (
                    FittedMlModel::MaxAbsScaler(model),
                    uid,
                    proto::MlParams { params: params_map },
                )
            }
            "org.apache.spark.ml.clustering.GaussianMixtureModel" => {
                let model =
                    GaussianMixtureModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params =
                    model_params_proto(model.features_col(), "label", model.prediction_col(), None);
                (FittedMlModel::GaussianMixture(model), uid, params)
            }
            "org.apache.spark.ml.clustering.BisectingKMeansModel" => {
                let model =
                    BisectingKMeansModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params =
                    model_params_proto(model.features_col(), "label", model.prediction_col(), None);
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
                    std::fs::read_to_string(path.join("data").join("assignment.json"))
                        .map_err(|e| sql_exec_err(format!("read PIC assignment: {e}")))?;
                let assignment_json: serde_json::Value = serde_json::from_str(&assignment_text)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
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
                return Ok(proto::MlCommandResult {
                    result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                        proto::ml_command_result::MlOperatorInfo {
                            uid: Some(uid),
                            params: Some(proto::MlParams {
                                params: ml_params_map,
                            }),
                            warning_message: None,
                            r#type: Some(proto::ml_command_result::ml_operator_info::Type::Name(
                                operator.name.clone(),
                            )),
                        },
                    )),
                });
            }
            "org.apache.spark.ml.feature.CountVectorizerModel" => {
                let model =
                    CountVectorizerModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
                (FittedMlModel::CountVectorizer(model), uid, params)
            }
            "org.apache.spark.ml.feature.IDFModel" => {
                let model = IDFModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
                (FittedMlModel::IDF(model), uid, params)
            }
            "org.apache.spark.ml.feature.Word2VecModel" => {
                let model = Word2VecModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
                (FittedMlModel::Word2Vec(model), uid, params)
            }
            "org.apache.spark.ml.feature.MinMaxScalerModel" => {
                let model =
                    FittedMinMaxScaler::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
                (FittedMlModel::MinMaxScaler(model), uid, params)
            }
            "org.apache.spark.ml.feature.PCAModel" => {
                let model = PCAModel::load(path).map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
                (FittedMlModel::PCA(model), uid, params)
            }
            "org.apache.spark.ml.feature.QuantileDiscretizerModel" => {
                let model = QuantileDiscretizerModel::load(path)
                    .map_err(|e| sql_exec_err(e.to_string()))?;
                let uid = model.uid().to_string();
                let params = string_params_proto([
                    ("inputCol", model.input_col()),
                    ("outputCol", model.output_col()),
                ]);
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
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into())
            })?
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
        let evaluator = evaluate
            .evaluator
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Evaluate has no evaluator".into()))?;
        let dataset = evaluate
            .dataset
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Evaluate has no dataset".into()))?;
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
                multiclass_metric(
                    &labels,
                    &predictions,
                    metric_name.as_deref().unwrap_or("accuracy"),
                )?
            }
            "org.apache.spark.ml.evaluation.RegressionEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let predictions = extract_labels(&schema, &batches, &prediction_col)?;
                regression_metric(
                    &labels,
                    &predictions,
                    metric_name.as_deref().unwrap_or("rmse"),
                )?
            }
            "org.apache.spark.ml.evaluation.MultilabelClassificationEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let labels = extract_features(&schema, &batches, &label_col)?;
                let predictions = extract_features(&schema, &batches, &prediction_col)?;
                multilabel_metric(
                    &labels,
                    &predictions,
                    metric_name.as_deref().unwrap_or("f1"),
                )?
            }
            "org.apache.spark.ml.evaluation.RankingEvaluator" => {
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let k = param_usize(params, "k").unwrap_or(20);
                let labels = extract_features(&schema, &batches, &label_col)?;
                let predictions = extract_features(&schema, &batches, &prediction_col)?;
                ranking_metric(
                    &labels,
                    &predictions,
                    metric_name.as_deref().unwrap_or("ndcg"),
                    k,
                )?
            }
            "org.apache.spark.ml.evaluation.ClusteringEvaluator" => {
                let features_col =
                    param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
                let prediction_col =
                    param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let features = extract_features(&schema, &batches, &features_col)?;
                let clusters = extract_labels(&schema, &batches, &prediction_col)?;
                let weights = match param_string(params, "weightCol") {
                    Some(col) => Some(extract_labels(&schema, &batches, &col)?),
                    None => None,
                };
                if let Some(metric) = metric_name.as_deref() {
                    if metric != "silhouette" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "ClusteringEvaluator metricName {metric:?} is not supported (silhouette only)"
                        )));
                    }
                }
                clustering_metric(
                    &features,
                    &clusters,
                    weights.as_deref(),
                    param_string(params, "distanceMeasure")
                        .as_deref()
                        .unwrap_or("squaredEuclidean"),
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
        self.ml_summary_for(create, true).await
    }

    /// Summary of `model` over `dataset`; `training` also keeps it as the
    /// model's `<model>.summary` (CreateSummary), `evaluate` does not.
    async fn ml_summary_for(
        &self,
        create: &proto::ml_command::CreateSummary,
        training: bool,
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
            | FittedMlModel::Imputer(_)
            | FittedMlModel::TargetEncoder(_)
            | FittedMlModel::FPGrowth(_)
            | FittedMlModel::RFormula(_)
            | FittedMlModel::VectorFeature(_)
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
            FittedMlModel::GeneralizedLinearRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::IsotonicRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::AFTSurvivalRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::LinearRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::LogisticRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::MulticlassLogisticRegression(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::DecisionTreeClassifier(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::DecisionTreeRegressor(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::RandomForestClassifier(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::RandomForestRegressor(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::GBTClassifier(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::GBTRegressor(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::LinearSVC(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::NaiveBayes(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::KMeans(m) => {
                (m.features_col().to_string(), m.prediction_col().to_string())
            }
            FittedMlModel::MultilayerPerceptronClassifier(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::FMClassifier(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::FMRegressor(_) => ("features".to_string(), "label".to_string()),
            FittedMlModel::OneVsRest(m) => {
                (m.features_col().to_string(), m.label_col().to_string())
            }
            FittedMlModel::ALS(_)
            | FittedMlModel::LDA(_)
            | FittedMlModel::StringIndexer(_)
            | FittedMlModel::StandardScaler(_)
            | FittedMlModel::MaxAbsScaler(_)
            | FittedMlModel::Imputer(_)
            | FittedMlModel::TargetEncoder(_)
            | FittedMlModel::FPGrowth(_)
            | FittedMlModel::RFormula(_)
            | FittedMlModel::VectorFeature(_)
            | FittedMlModel::GaussianMixture(_)
            | FittedMlModel::BisectingKMeans(_)
            | FittedMlModel::PowerIterationClustering(_)
            | FittedMlModel::CountVectorizer(_)
            | FittedMlModel::IDF(_)
            | FittedMlModel::Word2Vec(_)
            | FittedMlModel::MinMaxScaler(_)
            | FittedMlModel::PCA(_)
            | FittedMlModel::QuantileDiscretizer(_)
            | FittedMlModel::OneHotEncoder(_) => unreachable!(),
        };
        let features = extract_features(&schema, &batches, &features_col)?;
        let labels = extract_labels(&schema, &batches, &label_col)?;
        let mut predictions = Vec::with_capacity(features.len());
        let mut log_loss_sum = 0.0_f64;
        let mut has_log_loss = true;
        // Probability of class 1 (binary logistic regression).
        let mut binary_scores: Vec<f64> = Vec::new();
        for (vector, label) in features.iter().zip(&labels) {
            let exec_err =
                |e: String| ConnectError::Sql(datafusion::common::DataFusionError::Execution(e));
            match &model {
                FittedMlModel::GeneralizedLinearRegression(_)
                | FittedMlModel::IsotonicRegression(_)
                | FittedMlModel::AFTSurvivalRegression(_) => {
                    predictions.push(regression_predict(&model, vector)?);
                    has_log_loss = false;
                }
                FittedMlModel::LinearRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    has_log_loss = false;
                }
                FittedMlModel::LogisticRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let p1 = m
                        .predict_probability(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    binary_scores.push(p1);
                    let p_true = if *label == 1.0 { p1 } else { 1.0 - p1 };
                    log_loss_sum += -p_true.clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::MulticlassLogisticRegression(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .probabilities(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m.classes().iter().position(|c| c == label).unwrap_or(0);
                    log_loss_sum += -probs[class_index].clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::DecisionTreeClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .predict_probabilities(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m
                        .class_labels()
                        .iter()
                        .position(|c| c == label)
                        .unwrap_or(0);
                    log_loss_sum += -probs
                        .get(class_index)
                        .copied()
                        .unwrap_or(0.0)
                        .clamp(1e-15, 1.0)
                        .ln();
                }
                FittedMlModel::RandomForestClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .predict_probabilities(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m
                        .class_labels()
                        .iter()
                        .position(|c| c == label)
                        .unwrap_or(0);
                    log_loss_sum += -probs
                        .get(class_index)
                        .copied()
                        .unwrap_or(0.0)
                        .clamp(1e-15, 1.0)
                        .ln();
                }
                FittedMlModel::GBTClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let p1 = m
                        .predict_probability(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let p_true = if *label == 1.0 { p1 } else { 1.0 - p1 };
                    log_loss_sum += -p_true.clamp(1e-15, 1.0).ln();
                }
                FittedMlModel::NaiveBayes(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .predict_proba(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = m
                        .class_labels()
                        .iter()
                        .position(|c| c == label)
                        .unwrap_or(0);
                    log_loss_sum += -probs
                        .get(class_index)
                        .copied()
                        .unwrap_or(0.0)
                        .clamp(1e-15, 1.0)
                        .ln();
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
                    predictions
                        .push(m.predict(vector).map_err(|e| exec_err(e.to_string()))? as f64);
                    has_log_loss = false;
                }
                FittedMlModel::MultilayerPerceptronClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .predict_proba(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = (*label).round().max(0.0) as usize;
                    log_loss_sum += -probs
                        .get(class_index)
                        .copied()
                        .unwrap_or(0.0)
                        .clamp(1e-15, 1.0)
                        .ln();
                }
                FittedMlModel::FMClassifier(m) => {
                    predictions.push(m.predict(vector).map_err(|e| exec_err(e.to_string()))?);
                    let probs = m
                        .predict_proba(vector)
                        .map_err(|e| exec_err(e.to_string()))?;
                    let class_index = (*label).round().max(0.0) as usize;
                    log_loss_sum += -probs
                        .get(class_index)
                        .copied()
                        .unwrap_or(0.0)
                        .clamp(1e-15, 1.0)
                        .ln();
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
                | FittedMlModel::Imputer(_)
                | FittedMlModel::TargetEncoder(_)
                | FittedMlModel::FPGrowth(_)
                | FittedMlModel::RFormula(_)
                | FittedMlModel::VectorFeature(_)
                | FittedMlModel::GaussianMixture(_)
                | FittedMlModel::BisectingKMeans(_)
                | FittedMlModel::PowerIterationClustering(_)
                | FittedMlModel::CountVectorizer(_)
                | FittedMlModel::IDF(_)
                | FittedMlModel::Word2Vec(_)
                | FittedMlModel::MinMaxScaler(_)
                | FittedMlModel::PCA(_)
                | FittedMlModel::QuantileDiscretizer(_)
                | FittedMlModel::OneHotEncoder(_) => unreachable!(),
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
            FittedMlModel::GeneralizedLinearRegression(_)
            | FittedMlModel::IsotonicRegression(_)
            | FittedMlModel::AFTSurvivalRegression(_)
            | FittedMlModel::LinearRegression(_)
            | FittedMlModel::DecisionTreeRegressor(_)
            | FittedMlModel::RandomForestRegressor(_)
            | FittedMlModel::FMRegressor(_)
            | FittedMlModel::GBTRegressor(_) => {
                let mse_v = labels
                    .iter()
                    .zip(&predictions)
                    .map(|(l, p)| (l - p) * (l - p))
                    .sum::<f64>()
                    / n;
                let mae_v = labels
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
                let r2_v = if ss_tot > 0.0 {
                    1.0 - ss_res / ss_tot
                } else {
                    0.0
                };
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
            FittedMlModel::GeneralizedLinearRegression(_)
                | FittedMlModel::IsotonicRegression(_)
                | FittedMlModel::AFTSurvivalRegression(_)
                | FittedMlModel::LinearRegression(_)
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
                FittedMlModel::GeneralizedLinearRegression(_)
                | FittedMlModel::IsotonicRegression(_)
                | FittedMlModel::AFTSurvivalRegression(_)
                | FittedMlModel::LinearRegression(_)
                | FittedMlModel::DecisionTreeRegressor(_)
                | FittedMlModel::RandomForestRegressor(_)
                | FittedMlModel::GBTRegressor(_)
                | FittedMlModel::LinearSVC(_)
                | FittedMlModel::FMRegressor(_)
                | FittedMlModel::KMeans(_) => None,
                _ => Some(accuracy_value),
            },
            log_loss: if has_log_loss {
                Some(log_loss_sum / n)
            } else {
                None
            },
            rmse,
            mse,
            mae,
            r2,
            area_under_roc: None,
            area_under_pr: None,
            ..Default::default()
        };
        let mut summary = summary;
        if binary_scores.len() == labels.len() && !labels.is_empty() {
            // Spark's BinaryLogisticRegressionSummary bins the curve at 100.
            if let Ok(curves) = engine_ml::BinaryCurves::compute(&binary_scores, &labels, None, 100) {
                let area = |points: &[(f64, f64)]| -> f64 {
                    points.windows(2).map(|w| (w[1].0 - w[0].0) * (w[1].1 + w[0].1) / 2.0).sum()
                };
                summary.area_under_roc = Some(area(&curves.roc));
                summary.area_under_pr = Some(area(&curves.pr));
                summary.curves = Some(curves);
            }
        }
        if let FittedMlModel::LogisticRegression(m) = &model {
            summary.objective_history = Some(m.objective_history().to_vec());
        }
        summary.model_id = model_ref.id.clone();
        // ponytail: the snapshot stays in memory with the summary, like Spark's cached predictions.
        summary.dataset = Some((schema.clone(), batches.clone()));
        summary.num_instances = labels.len() as i64;
        if !has_class_metrics {
            summary.residuals = labels.iter().zip(&predictions).map(|(l, p)| l - p).collect();
            let mean = labels.iter().sum::<f64>() / n;
            summary.explained_variance =
                Some(predictions.iter().map(|p| (p - mean) * (p - mean)).sum::<f64>() / n);
            if let FittedMlModel::LinearRegression(m) = &model {
                let p = features.first().map_or(0, |v| v.size()) as f64;
                // ponytail: the model does not keep fitIntercept; a zero intercept reads as "not fitted".
                let fit_intercept = m.intercept() != 0.0;
                let intercept = if fit_intercept { 1.0 } else { 0.0 };
                let dof = n - p - intercept;
                summary.degrees_of_freedom = Some(dof as i64);
                // Spark's normal solver: diag((A'A)^-1) * rss / dof, A = [X | 1].
                let width = p as usize + usize::from(fit_intercept);
                // ponytail: local O(n·p²) Gram; bounded, a distributed Gram if bigger inputs matter.
                if p as usize <= 4096 && dof > 0.0 && (features.len() as f64) * (width * width) as f64 <= 2e9 {
                    let mut gram = vec![vec![0.0; width]; width];
                    for vector in &features {
                        let mut row = vector.to_dense();
                        if fit_intercept {
                            row.push(1.0);
                        }
                        for i in 0..width {
                            for j in 0..width {
                                gram[i][j] += row[i] * row[j];
                            }
                        }
                    }
                    if let Some(inverse_diag) = inverse_diagonal(gram) {
                        let rss: f64 = summary.residuals.iter().map(|r| r * r).sum();
                        let sigma2 = rss / dof;
                        let mut coefficients = m.coefficients().to_vec();
                        if fit_intercept {
                            coefficients.push(m.intercept());
                        }
                        summary.coefficient_standard_errors =
                            inverse_diag.iter().map(|d| (d * sigma2).sqrt()).collect();
                        summary.t_values = coefficients
                            .iter()
                            .zip(&summary.coefficient_standard_errors)
                            .map(|(c, se)| c / se)
                            .collect();
                        summary.p_values = summary
                            .t_values
                            .iter()
                            .map(|t| engine_ml::student_t_two_sided_p_value(*t, dof))
                            .collect();
                    }
                }
                summary.r2adj = summary.r2.map(|r2| {
                    if fit_intercept {
                        1.0 - (1.0 - r2) * (n - 1.0) / dof
                    } else {
                        1.0 - (1.0 - r2) * n / dof
                    }
                });
            }
        }
        if let FittedMlModel::KMeans(m) = &model {
            summary.cluster = predictions.iter().map(|p| *p as i32).collect();
            summary.k = m.centroids().len();
            summary.training_cost = Some(m.training_cost());
            summary.num_iter = Some(m.iterations() as i32);
        }
        // The client asks `<model>.summary.<metric>`: keep it under that name too.
        if training {
            if let Ok(mut summaries) = self.ml_summaries.write() {
                summaries.insert(format!("{}.summary", model_ref.id), summary.clone());
            }
        }
        let summary_id = uuid::Uuid::new_v4().to_string();
        self.ml_summaries
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
            })?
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
        let r2 = if ss_tot > 0.0 {
            1.0 - ss_res / ss_tot
        } else {
            0.0
        };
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
            area_under_roc: None,
            area_under_pr: None,
            ..Default::default()
        };
        let summary_id = uuid::Uuid::new_v4().to_string();
        self.ml_summaries
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
            })?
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
        if reference.id == ML_CONNECT_HELPER_ID {
            return self.ml_helper_attr(fetch, &method);
        }
        // `model.summary.<metric>` arrives as methods [summary, metric] on
        // the model; the summary is kept as `<model>.summary`.
        let summary_key = match fetch.methods.as_slice() {
            [first, _] if first.method == "summary" => Some(format!("{}.summary", reference.id)),
            _ => None,
        };
        if let Some(key) = &summary_key {
            let known = self
                .ml_summaries
                .read()
                .map_err(|_| ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into()))?
                .contains_key(key);
            if !known {
                // The client then sends CreateSummary with the training data.
                return Err(ConnectError::UnsupportedPlan(
                    "[CONNECT_ML.MODEL_SUMMARY_LOST] Generic Spark Connect ML error. The model summary is lost because the cached model is offloaded. SQLSTATE: XX000".into(),
                ));
            }
        }
        // Summary attribute fetch.
        {
            let summaries = self.ml_summaries.read().map_err(|_| {
                ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into())
            })?;
            if let Some(summary) = summaries.get(summary_key.as_deref().unwrap_or(&reference.id)) {
                let scalar = match method.as_str() {
                    "accuracy" => summary.accuracy,
                    "logLoss" | "weightedLogLoss" => summary.log_loss,
                    "rmse" => summary.rmse,
                    "mse" => summary.mse,
                    "mae" => summary.mae,
                    "r2" => summary.r2,
                    "areaUnderROC" => summary.area_under_roc,
                    "areaUnderPR" => summary.area_under_pr,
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
                let n = summary.num_instances.max(1) as f64;
                let false_positive_rates = || -> Vec<f64> {
                    let m = &summary.confusion_matrix;
                    (0..m.len())
                        .map(|i| {
                            let tp = m[i][i];
                            let col: f64 = m.iter().map(|r| r[i]).sum();
                            let row: f64 = m[i].iter().sum();
                            let negatives = n - row;
                            if negatives > 0.0 { (col - tp) / negatives } else { 0.0 }
                        })
                        .collect()
                };
                match method.as_str() {
                    "labels" => return double_array_param_result(&summary.classes),
                    "precisionByLabel" => return double_array_param_result(&summary.precision_by_label),
                    "recallByLabel" | "truePositiveRateByLabel" => {
                        return double_array_param_result(&summary.recall_by_label)
                    }
                    "fMeasureByLabel" => return double_array_param_result(&summary.f_measure_by_label),
                    "falsePositiveRateByLabel" => return double_array_param_result(&false_positive_rates()),
                    "weightedFalsePositiveRate" => {
                        let rates = false_positive_rates();
                        let total: f64 = summary
                            .confusion_matrix
                            .iter()
                            .zip(&rates)
                            .map(|(row, rate)| rate * row.iter().sum::<f64>() / n)
                            .sum();
                        return param_result(ScalarValue::Float64(Some(total)));
                    }
                    "rootMeanSquaredError" if summary.rmse.is_some() => return param_result(ScalarValue::Float64(summary.rmse)),
                    "meanSquaredError" if summary.mse.is_some() => return param_result(ScalarValue::Float64(summary.mse)),
                    "meanAbsoluteError" if summary.mae.is_some() => return param_result(ScalarValue::Float64(summary.mae)),
                    "explainedVariance" if summary.explained_variance.is_some() => {
                        return param_result(ScalarValue::Float64(summary.explained_variance))
                    }
                    "r2adj" if summary.r2adj.is_some() => return param_result(ScalarValue::Float64(summary.r2adj)),
                    "degreesOfFreedom" if summary.degrees_of_freedom.is_some() => {
                        return param_result(ScalarValue::Int64(summary.degrees_of_freedom))
                    }
                    "numInstances" => return param_result(ScalarValue::Int64(Some(summary.num_instances))),
                    "coefficientStandardErrors" | "tValues" | "pValues"
                        if !summary.coefficient_standard_errors.is_empty() =>
                    {
                        return double_array_param_result(match method.as_str() {
                            "coefficientStandardErrors" => &summary.coefficient_standard_errors,
                            "tValues" => &summary.t_values,
                            _ => &summary.p_values,
                        });
                    }
                    "k" if summary.k > 0 => return param_result(ScalarValue::Int32(Some(summary.k as i32))),
                    "trainingCost" if summary.training_cost.is_some() => {
                        return param_result(ScalarValue::Float64(summary.training_cost))
                    }
                    "numIter" if summary.num_iter.is_some() => return param_result(ScalarValue::Int32(summary.num_iter)),
                    "objectiveHistory" if summary.objective_history.is_some() => {
                        return double_array_param_result(summary.objective_history.as_deref().unwrap_or_default());
                    }
                    "totalIterations" if summary.objective_history.is_some() => {
                        let total = summary.objective_history.as_ref().map_or(0, |h| h.len().saturating_sub(1));
                        return param_result(ScalarValue::Int32(Some(total as i32)));
                    }
                    "clusterSizes" if summary.k > 0 => {
                        let mut sizes = vec![0_i64; summary.k];
                        for c in &summary.cluster {
                            if let Some(slot) = sizes.get_mut(*c as usize) {
                                *slot += 1;
                            }
                        }
                        return long_array_param_result(&sizes);
                    }
                    _ => {}
                }
                let json_value = match method.as_str() {
                    "classes" => serde_json::to_string(&summary.classes).map_err(|e| {
                        ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                            e.to_string(),
                        ))
                    })?,
                    "precisionByLabel" => serde_json::to_string(&summary.precision_by_label)
                        .map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?,
                    "recallByLabel" => {
                        serde_json::to_string(&summary.recall_by_label).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?
                    }
                    "fMeasureByLabel" => serde_json::to_string(&summary.f_measure_by_label)
                        .map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?,
                    "labelDistribution" => serde_json::to_string(&summary.label_distribution)
                        .map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?,
                    "predictedLabelDistribution" => {
                        serde_json::to_string(&summary.prediction_distribution).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?
                    }
                    "confusionMatrix" => {
                        serde_json::to_string(&summary.confusion_matrix).map_err(|e| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                e.to_string(),
                            ))
                        })?
                    }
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
            "coefficients" | "coefficientMatrix" => {
                let json_value = match &model {
                    FittedMlModel::GeneralizedLinearRegression(m) => {
                        serde_json::to_string(m.coefficients()).unwrap()
                    }
                    FittedMlModel::AFTSurvivalRegression(m) => {
                        serde_json::to_string(m.coefficients()).unwrap()
                    }
                    FittedMlModel::LinearRegression(m) => {
                        serde_json::to_string(m.coefficients()).unwrap()
                    }
                    FittedMlModel::LogisticRegression(m) => {
                        serde_json::to_string(m.coefficients()).unwrap()
                    }
                    FittedMlModel::MulticlassLogisticRegression(m) => {
                        let num_features = m.coefficients().len() / m.num_classes().max(1);
                        let rows: Vec<Vec<f64>> = (0..m.num_classes())
                            .map(|k| {
                                m.coefficients()[k * num_features..(k + 1) * num_features].to_vec()
                            })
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
                match serde_json::from_str::<Vec<f64>>(&json_value) {
                    Ok(values) => vector_param_result(&values),
                    Err(_) => match serde_json::from_str::<Vec<Vec<f64>>>(&json_value) {
                        Ok(rows) => matrix_param_result(&rows),
                        Err(_) => Ok(param_result(ScalarValue::Utf8(Some(json_value)))?),
                    },
                }
            }
            "interceptVector" => match &model {
                FittedMlModel::MulticlassLogisticRegression(m) => vector_param_result(m.intercepts()),
                FittedMlModel::LogisticRegression(m) => vector_param_result(&[m.intercept()]),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "intercept" => match &model {
                FittedMlModel::GeneralizedLinearRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::AFTSurvivalRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::LinearRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::LogisticRegression(m) => {
                    Ok(param_result(ScalarValue::Float64(Some(m.intercept())))?)
                }
                FittedMlModel::MulticlassLogisticRegression(m) => vector_param_result(m.intercepts()),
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
                FittedMlModel::MulticlassLogisticRegression(m) => Ok(param_result(
                    ScalarValue::Int64(Some(m.num_classes() as i64)),
                )?),
                FittedMlModel::DecisionTreeClassifier(m) => Ok(param_result(ScalarValue::Int64(
                    Some(m.num_classes() as i64),
                ))?),
                FittedMlModel::RandomForestClassifier(m) => Ok(param_result(ScalarValue::Int64(
                    Some(m.num_classes() as i64),
                ))?),
                FittedMlModel::GBTClassifier(_) => Ok(param_result(ScalarValue::Int64(Some(2)))?),
                FittedMlModel::NaiveBayes(m) => Ok(param_result(ScalarValue::Int64(Some(
                    m.class_labels().len() as i64,
                )))?),
                FittedMlModel::MultilayerPerceptronClassifier(m) => Ok(param_result(
                    ScalarValue::Int64(Some(m.layers().last().copied().unwrap_or(0) as i64)),
                )?),
                FittedMlModel::FMClassifier(_) => Ok(param_result(ScalarValue::Int64(Some(2)))?),
                FittedMlModel::OneVsRest(m) => Ok(param_result(ScalarValue::Int64(Some(
                    m.num_classes() as i64,
                )))?),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "trees" => {
                // Each tree becomes a model object; the client reads the ids.
                let trees: Vec<FittedMlModel> = match &model {
                    FittedMlModel::RandomForestClassifier(m) => {
                        m.trees().iter().cloned().map(FittedMlModel::DecisionTreeClassifier).collect()
                    }
                    FittedMlModel::RandomForestRegressor(m) => {
                        m.trees().iter().cloned().map(FittedMlModel::DecisionTreeRegressor).collect()
                    }
                    FittedMlModel::GBTClassifier(m) => {
                        m.trees().iter().cloned().map(FittedMlModel::DecisionTreeRegressor).collect()
                    }
                    FittedMlModel::GBTRegressor(m) => {
                        m.trees().iter().cloned().map(FittedMlModel::DecisionTreeRegressor).collect()
                    }
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(
                            "fetch method trees is only supported for tree ensemble models".into(),
                        ));
                    }
                };
                let mut registry = self
                    .ml_models
                    .write()
                    .map_err(|_| ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into()))?;
                let ids: Vec<String> = trees
                    .into_iter()
                    .map(|tree| {
                        let id = uuid::Uuid::new_v4().to_string();
                        registry.insert(id.clone(), tree);
                        id
                    })
                    .collect();
                Ok(param_result(ScalarValue::Utf8(Some(ids.join(","))))?)
            }
            "vocabSize" => match &model {
                FittedMlModel::LDA(m) => Ok(param_result(ScalarValue::Int32(Some(m.vocab_size() as i32)))?),
                _ => Err(ConnectError::UnsupportedPlan(
                    "fetch method vocabSize is only supported for LDA models".into(),
                )),
            },
            "numFeatures" => {
                let num_features = match &model {
                    FittedMlModel::GeneralizedLinearRegression(m) => m.coefficients().len(),
                    FittedMlModel::AFTSurvivalRegression(m) => m.coefficients().len(),
                    FittedMlModel::IsotonicRegression(_) => 1,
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
                    FittedMlModel::KMeans(m) => {
                        m.centroids().first().map(|c| c.size()).unwrap_or(0)
                    }
                    FittedMlModel::MultilayerPerceptronClassifier(m) => {
                        m.layers().first().copied().unwrap_or(0)
                    }
                    FittedMlModel::FMClassifier(m) => m.linear().len(),
                    FittedMlModel::FMRegressor(m) => m.linear().len(),
                    FittedMlModel::OneVsRest(m) => m.num_features(),
                    FittedMlModel::ALS(_)
                    | FittedMlModel::PowerIterationClustering(_)
                    | FittedMlModel::OneHotEncoder(_) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "fetch method {method:?} is not supported for this model kind"
                        )));
                    }
                    FittedMlModel::GaussianMixture(m) => {
                        m.means().first().map(|v| v.len()).unwrap_or(0)
                    }
                    FittedMlModel::CountVectorizer(m) => m.vocabulary().len(),
                    FittedMlModel::IDF(m) => m.idf().len(),
                    FittedMlModel::Word2Vec(m) => m.vector_size(),
                    FittedMlModel::MinMaxScaler(m) => m.minima().len(),
                    FittedMlModel::PCA(m) => m.k(),
                    FittedMlModel::QuantileDiscretizer(m) => m.num_buckets(),
                    FittedMlModel::BisectingKMeans(m) => m
                        .cluster_centers()
                        .iter()
                        .next()
                        .map(|c| c.size())
                        .unwrap_or(0),
                    FittedMlModel::LDA(m) => {
                        m.topics_matrix().first().map(|t| t.len()).unwrap_or(0)
                    }
                    FittedMlModel::StringIndexer(m) => m.labels().len(),
                    FittedMlModel::StandardScaler(m) => m.means().len(),
                    FittedMlModel::MaxAbsScaler(m) => m.max_abs().len(),
                    FittedMlModel::Imputer(m) => m.surrogates().len(),
                    FittedMlModel::TargetEncoder(m) => m.input_cols().len(),
                    FittedMlModel::FPGrowth(_) | FittedMlModel::RFormula(_) => 0,
                    FittedMlModel::VectorFeature(m) => m.num_features(),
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
            "selectedFeatures" => match &model {
                FittedMlModel::VectorFeature(m) => match &m.kind {
                    VectorFeatureKind::ChiSq(x) => int_array_param_result(&x.selected_features().iter().map(|i| *i as i32).collect::<Vec<_>>()),
                    VectorFeatureKind::Univariate(x) => int_array_param_result(&x.selected_features().iter().map(|i| *i as i32).collect::<Vec<_>>()),
                    VectorFeatureKind::Variance(x) => int_array_param_result(&x.selected_features().iter().map(|i| *i as i32).collect::<Vec<_>>()),
                    _ => Err(ml_err("selectedFeatures needs a selector model")),
                },
                _ => Err(ml_err("selectedFeatures needs a selector model")),
            },
            "median" | "range" => match &model {
                FittedMlModel::VectorFeature(m) => match &m.kind {
                    VectorFeatureKind::Robust(x) => vector_param_result(if method == "median" { x.medians() } else { x.ranges() }),
                    _ => Err(ml_err(format!("{method} needs a RobustScalerModel"))),
                },
                _ => Err(ml_err(format!("{method} needs a RobustScalerModel"))),
            },
            "mean" => match &model {
                FittedMlModel::StandardScaler(m) => vector_param_result(m.means()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "std" => match &model {
                FittedMlModel::StandardScaler(m) => {
                    vector_param_result(m.standard_deviations())
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "maxAbs" => match &model {
                FittedMlModel::MaxAbsScaler(m) => vector_param_result(m.max_abs()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "labelsArray" => match &model {
                FittedMlModel::StringIndexer(m) => {
                    use proto::expression::literal::{Array, LiteralType};
                    let string_type = crate::server::arrow_type_to_connect(&ArrowDataType::Utf8);
                    let inner_type = ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Utf8, false)));
                    let outer_type = ArrowDataType::List(Arc::new(Field::new("element", inner_type.clone(), false)));
                    let elements = m
                        .columns()
                        .iter()
                        .map(|(_, _, labels)| {
                            #[allow(deprecated)]
                            let arr = Array {
                                element_type: Some(string_type.clone()),
                                elements: labels
                                    .iter()
                                    .map(|l| proto::expression::Literal {
                                        data_type: None,
                                        literal_type: Some(LiteralType::String(l.clone())),
                                    })
                                    .collect(),
                            };
                            proto::expression::Literal {
                                data_type: None,
                                literal_type: Some(LiteralType::Array(arr)),
                            }
                        })
                        .collect();
                    #[allow(deprecated)]
                    let outer_arr = Array {
                        element_type: Some(crate::server::arrow_type_to_connect(&inner_type)),
                        elements,
                    };
                    Ok(proto::MlCommandResult {
                        result_type: Some(proto::ml_command_result::ResultType::Param(proto::expression::Literal {
                            data_type: Some(crate::server::arrow_type_to_connect(&outer_type)),
                            literal_type: Some(LiteralType::Array(outer_arr)),
                        })),
                    })
                }
                _ => Err(ml_err("labelsArray needs a StringIndexerModel")),
            },
            "labels" => match &model {
                FittedMlModel::StringIndexer(m) => string_array_param_result(m.labels()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "categorySizes" => match &model {
                FittedMlModel::OneHotEncoder(m) => int_array_param_result(
                    &m.category_sizes()
                        .iter()
                        .map(|size| *size as i32)
                        .collect::<Vec<_>>(),
                ),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "vocabulary" => match &model {
                FittedMlModel::CountVectorizer(m) => string_array_param_result(m.vocabulary()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "getSplits" => match &model {
                FittedMlModel::QuantileDiscretizer(m) => double_array_param_result(m.splits()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "weights" => match &model {
                FittedMlModel::GaussianMixture(m) => {
                    double_array_param_result(m.weights())
                }
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            "clusterCenters" | "clusterCenterMatrix" => {
                let centers = match &model {
                    FittedMlModel::KMeans(m) => m
                        .centroids()
                        .iter()
                        .map(MlVector::to_dense)
                        .collect::<Vec<_>>(),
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
                if method == "clusterCenterMatrix" {
                    return matrix_param_result(&centers);
                }
                json_param_result(serde_json::json!(centers))
            }
            "topicsMatrix" => match &model {
                FittedMlModel::LDA(m) => matrix_param_result(m.topics_matrix()),
                _ => Err(ConnectError::UnsupportedPlan(format!(
                    "fetch method {method:?} is not supported for this model kind"
                ))),
            },
            other => Err(ConnectError::UnsupportedPlan(format!(
                "ML fetch method {other:?} is not supported by the native engine yet (coefficients/intercept/numClasses/numFeatures/rank/mean/std/maxAbs/labels/categorySizes/vocabulary/getSplits/weights/clusterCenters/topicsMatrix on models; summary metrics on summaries)"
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

/// `org.apache.spark.ml.linalg` UDT literal, as pyspark's ML deserializer reads it.
#[allow(deprecated)]
fn ml_udt_param_result(
    jvm_class: &str,
    elements: Vec<proto::expression::Literal>,
) -> Result<proto::MlCommandResult, ConnectError> {
    let udt = proto::DataType {
        kind: Some(proto::data_type::Kind::Udt(Box::new(proto::data_type::Udt {
            r#type: "udt".into(),
            jvm_class: Some(jvm_class.into()),
            ..Default::default()
        }))),
    };
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(
            proto::expression::Literal {
                data_type: None,
                literal_type: Some(proto::expression::literal::LiteralType::Struct(
                    proto::expression::literal::Struct {
                        struct_type: Some(udt),
                        elements,
                    },
                )),
            },
        )),
    })
}

fn ml_literal(value: proto::expression::literal::LiteralType) -> proto::expression::Literal {
    proto::expression::Literal { data_type: None, literal_type: Some(value) }
}

fn ml_doubles(values: Vec<f64>) -> proto::expression::Literal {
    use proto::expression::literal::{specialized_array::ValueType, LiteralType, SpecializedArray};
    ml_literal(LiteralType::SpecializedArray(SpecializedArray {
        value_type: Some(ValueType::Doubles(proto::Doubles { values })),
    }))
}

fn ml_null() -> proto::expression::Literal {
    ml_literal(proto::expression::literal::LiteralType::Null(proto::DataType {
        kind: Some(proto::data_type::Kind::Null(Default::default())),
    }))
}

/// Spark returns model vectors (coefficients, mean, std ...) as DenseVector.
fn vector_param_result(values: &[f64]) -> Result<proto::MlCommandResult, ConnectError> {
    use proto::expression::literal::LiteralType;
    ml_udt_param_result(
        "org.apache.spark.ml.linalg.VectorUDT",
        vec![ml_literal(LiteralType::Byte(1)), ml_null(), ml_null(), ml_doubles(values.to_vec())],
    )
}

/// Row-major `rows` as a column-major DenseMatrix.
fn matrix_param_result(rows: &[Vec<f64>]) -> Result<proto::MlCommandResult, ConnectError> {
    use proto::expression::literal::LiteralType;
    let num_rows = rows.len();
    let num_cols = rows.first().map_or(0, Vec::len);
    let values = (0..num_cols)
        .flat_map(|col| rows.iter().map(move |row| row.get(col).copied().unwrap_or(0.0)))
        .collect();
    ml_udt_param_result(
        "org.apache.spark.ml.linalg.MatrixUDT",
        vec![
            ml_literal(LiteralType::Byte(1)),
            ml_literal(LiteralType::Integer(num_rows as i32)),
            ml_literal(LiteralType::Integer(num_cols as i32)),
            ml_null(),
            ml_null(),
            ml_doubles(values),
            ml_literal(LiteralType::Boolean(false)),
        ],
    )
}

fn json_param_result(value: serde_json::Value) -> Result<proto::MlCommandResult, ConnectError> {
    param_result(ScalarValue::Utf8(Some(value.to_string())))
}

#[allow(deprecated)]
fn string_array_param_result(values: &[String]) -> Result<proto::MlCommandResult, ConnectError> {
    let array_type =
        ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Utf8, false)));
    let elements = values
        .iter()
        .map(|value| proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::String(
                value.clone(),
            )),
        })
        .collect();
    let array = proto::expression::literal::Array {
        element_type: Some(crate::server::arrow_type_to_connect(&ArrowDataType::Utf8)),
        elements,
    };
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(
            proto::expression::Literal {
                data_type: Some(crate::server::arrow_type_to_connect(&array_type)),
                literal_type: Some(proto::expression::literal::LiteralType::Array(array)),
            },
        )),
    })
}

#[allow(deprecated)]
fn int_array_param_result(values: &[i32]) -> Result<proto::MlCommandResult, ConnectError> {
    let array_type =
        ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, false)));
    let elements = values
        .iter()
        .map(|value| proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Integer(*value)),
        })
        .collect();
    let array = proto::expression::literal::Array {
        element_type: Some(crate::server::arrow_type_to_connect(&ArrowDataType::Int32)),
        elements,
    };
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(
            proto::expression::Literal {
                data_type: Some(crate::server::arrow_type_to_connect(&array_type)),
                literal_type: Some(proto::expression::literal::LiteralType::Array(array)),
            },
        )),
    })
}

#[allow(deprecated)]
fn connect_string_array_literal(values: &[String]) -> proto::expression::Literal {
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(proto::expression::literal::LiteralType::Array(
            proto::expression::literal::Array {
                element_type: Some(crate::server::arrow_type_to_connect(&ArrowDataType::Utf8)),
                elements: values
                    .iter()
                    .map(|value| proto::expression::Literal {
                        data_type: None,
                        literal_type: Some(proto::expression::literal::LiteralType::String(
                            value.clone(),
                        )),
                    })
                    .collect(),
            },
        )),
    }
}

#[allow(deprecated)]
fn long_array_param_result(values: &[i64]) -> Result<proto::MlCommandResult, ConnectError> {
    let array_type = ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int64, false)));
    let elements = values
        .iter()
        .map(|value| proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Long(*value)),
        })
        .collect();
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(proto::expression::Literal {
            data_type: Some(crate::server::arrow_type_to_connect(&array_type)),
            literal_type: Some(proto::expression::literal::LiteralType::Array(proto::expression::literal::Array {
                element_type: Some(crate::server::arrow_type_to_connect(&ArrowDataType::Int64)),
                elements,
            })),
        })),
    })
}

fn double_array_param_result(values: &[f64]) -> Result<proto::MlCommandResult, ConnectError> {
    let array_type = ArrowDataType::List(Arc::new(Field::new(
        "element",
        ArrowDataType::Float64,
        false,
    )));
    let elements = values
        .iter()
        .map(|value| proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Double(*value)),
        })
        .collect();
    #[allow(deprecated)]
    let array = proto::expression::literal::Array {
        element_type: Some(crate::server::arrow_type_to_connect(
            &ArrowDataType::Float64,
        )),
        elements,
    };
    Ok(proto::MlCommandResult {
        result_type: Some(proto::ml_command_result::ResultType::Param(
            proto::expression::Literal {
                data_type: Some(crate::server::arrow_type_to_connect(&array_type)),
                literal_type: Some(proto::expression::literal::LiteralType::Array(array)),
            },
        )),
    })
}

fn string_params_proto<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> proto::MlParams {
    let mut params = std::collections::HashMap::new();
    for (key, value) in pairs {
        if let Ok(literal) = scalar_to_connect_literal(ScalarValue::Utf8(Some(value.to_string())))
        {
            params.insert(key.to_string(), literal);
        }
    }
    proto::MlParams { params }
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
    insert(
        "featuresCol",
        ScalarValue::Utf8(Some(features_col.to_string())),
    );
    insert("labelCol", ScalarValue::Utf8(Some(label_col.to_string())));
    insert(
        "predictionCol",
        ScalarValue::Utf8(Some(prediction_col.to_string())),
    );
    if let Some(threshold) = threshold {
        insert("threshold", ScalarValue::Float64(Some(threshold)));
    }
    proto::MlParams { params }
}

/// Prediction of the single-output regressors (GLR, isotonic, AFT).
fn regression_predict(model: &FittedMlModel, vector: &MlVector) -> Result<f64, ConnectError> {
    let err = |e: String| ConnectError::Sql(datafusion::common::DataFusionError::Execution(e));
    match model {
        FittedMlModel::GeneralizedLinearRegression(m) => m.predict(vector).map_err(|e| err(e.to_string())),
        FittedMlModel::AFTSurvivalRegression(m) => m.predict(vector).map_err(|e| err(e.to_string())),
        FittedMlModel::IsotonicRegression(m) => {
            Ok(m.predict(vector.get(m.feature_index()).unwrap_or(f64::NAN)))
        }
        _ => Err(err("not a single-output regression model".into())),
    }
}

fn ml_model_class_name(model: &FittedMlModel) -> String {
    match model {
        FittedMlModel::GeneralizedLinearRegression(_) => {
            "org.apache.spark.ml.regression.GeneralizedLinearRegressionModel".to_string()
        }
        FittedMlModel::IsotonicRegression(_) => {
            "org.apache.spark.ml.regression.IsotonicRegressionModel".to_string()
        }
        FittedMlModel::AFTSurvivalRegression(_) => {
            "org.apache.spark.ml.regression.AFTSurvivalRegressionModel".to_string()
        }
        FittedMlModel::LinearRegression(_) => {
            "org.apache.spark.ml.regression.LinearRegressionModel".to_string()
        }
        FittedMlModel::LogisticRegression(_) | FittedMlModel::MulticlassLogisticRegression(_) => {
            "org.apache.spark.ml.classification.LogisticRegressionModel".to_string()
        }
        FittedMlModel::DecisionTreeClassifier(_) => {
            "org.apache.spark.ml.classification.DecisionTreeClassificationModel".to_string()
        }
        FittedMlModel::DecisionTreeRegressor(_) => {
            "org.apache.spark.ml.regression.DecisionTreeRegressionModel".to_string()
        }
        FittedMlModel::RandomForestClassifier(_) => {
            "org.apache.spark.ml.classification.RandomForestClassificationModel".to_string()
        }
        FittedMlModel::RandomForestRegressor(_) => {
            "org.apache.spark.ml.regression.RandomForestRegressionModel".to_string()
        }
        FittedMlModel::GBTClassifier(_) => {
            "org.apache.spark.ml.classification.GBTClassificationModel".to_string()
        }
        FittedMlModel::GBTRegressor(_) => {
            "org.apache.spark.ml.regression.GBTRegressionModel".to_string()
        }
        FittedMlModel::LinearSVC(_) => {
            "org.apache.spark.ml.classification.LinearSVCModel".to_string()
        }
        FittedMlModel::NaiveBayes(_) => {
            "org.apache.spark.ml.classification.NaiveBayesModel".to_string()
        }
        FittedMlModel::KMeans(_) => "org.apache.spark.ml.clustering.KMeansModel".to_string(),
        FittedMlModel::MultilayerPerceptronClassifier(_) => {
            "org.apache.spark.ml.classification.MultilayerPerceptronClassificationModel".to_string()
        }
        FittedMlModel::FMClassifier(_) => {
            "org.apache.spark.ml.classification.FMClassificationModel".to_string()
        }
        FittedMlModel::FMRegressor(_) => {
            "org.apache.spark.ml.regression.FMRegressionModel".to_string()
        }
        FittedMlModel::ALS(_) => "org.apache.spark.ml.recommendation.ALSModel".to_string(),
        FittedMlModel::LDA(_) => "org.apache.spark.ml.clustering.LDAModel".to_string(),
        FittedMlModel::OneVsRest(_) => {
            "org.apache.spark.ml.classification.OneVsRestModel".to_string()
        }
        FittedMlModel::StringIndexer(_) => {
            "org.apache.spark.ml.feature.StringIndexerModel".to_string()
        }
        FittedMlModel::OneHotEncoder(_) => {
            "org.apache.spark.ml.feature.OneHotEncoderModel".to_string()
        }
        FittedMlModel::StandardScaler(_) => {
            "org.apache.spark.ml.feature.StandardScalerModel".to_string()
        }
        FittedMlModel::MaxAbsScaler(_) => {
            "org.apache.spark.ml.feature.MaxAbsScalerModel".to_string()
        }
        FittedMlModel::Imputer(_) => "org.apache.spark.ml.feature.ImputerModel".to_string(),
        FittedMlModel::TargetEncoder(_) => "org.apache.spark.ml.feature.TargetEncoderModel".to_string(),
        FittedMlModel::FPGrowth(_) => "org.apache.spark.ml.fpm.FPGrowthModel".to_string(),
        FittedMlModel::RFormula(_) => "org.apache.spark.ml.feature.RFormulaModel".to_string(),
        FittedMlModel::VectorFeature(m) => m.class_name().to_string(),
        FittedMlModel::GaussianMixture(_) => {
            "org.apache.spark.ml.clustering.GaussianMixtureModel".to_string()
        }
        FittedMlModel::BisectingKMeans(_) => {
            "org.apache.spark.ml.clustering.BisectingKMeansModel".to_string()
        }
        FittedMlModel::PowerIterationClustering(_) => {
            "org.apache.spark.ml.clustering.PowerIterationClusteringModel".to_string()
        }
        FittedMlModel::CountVectorizer(_) => {
            "org.apache.spark.ml.feature.CountVectorizerModel".to_string()
        }
        FittedMlModel::IDF(_) => "org.apache.spark.ml.feature.IDFModel".to_string(),
        FittedMlModel::Word2Vec(_) => "org.apache.spark.ml.feature.Word2VecModel".to_string(),
        FittedMlModel::MinMaxScaler(_) => {
            "org.apache.spark.ml.feature.MinMaxScalerModel".to_string()
        }
        FittedMlModel::PCA(_) => "org.apache.spark.ml.feature.PCAModel".to_string(),
        FittedMlModel::QuantileDiscretizer(_) => {
            "org.apache.spark.ml.feature.QuantileDiscretizerModel".to_string()
        }
    }
}

fn ml_model_size_bytes(model: &FittedMlModel) -> usize {
    // Estimated in-memory size (coefficient/intercept storage plus a
    // fixed per-model overhead), mirroring GetModelSize semantics.
    match model {
        FittedMlModel::GeneralizedLinearRegression(m) => 8 * (m.coefficients().len() + 1) + 256,
        FittedMlModel::AFTSurvivalRegression(m) => 8 * (m.coefficients().len() + 2) + 256,
        FittedMlModel::IsotonicRegression(m) => 16 * m.boundaries().len() + 256,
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
            8 * (m
                .log_feature_probabilities()
                .iter()
                .map(|v| v.len())
                .sum::<usize>()
                + m.log_priors().len())
                + 256
        }
        FittedMlModel::KMeans(m) => 8 * m.centroids().iter().map(|c| c.size()).sum::<usize>() + 256,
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
        FittedMlModel::StringIndexer(m) => {
            8 * m.labels().iter().map(|l| l.len()).sum::<usize>() + 256
        }
        FittedMlModel::OneHotEncoder(_) => 264,
        FittedMlModel::StandardScaler(m) => {
            8 * (m.means().len() + m.standard_deviations().len()) + 256
        }
        FittedMlModel::MaxAbsScaler(m) => 8 * m.max_abs().len() + 256,
        FittedMlModel::Imputer(m) => 8 * m.surrogates().len() + 256,
        FittedMlModel::TargetEncoder(m) => 64 * m.input_cols().len() + 256,
        FittedMlModel::FPGrowth(m) => 64 * m.model.freq_itemsets().len() + 256,
        FittedMlModel::RFormula(_) => 4096,
        FittedMlModel::VectorFeature(m) => 64 * m.num_features() + 256,
        FittedMlModel::GaussianMixture(m) => {
            8 * (m.weights().len() + m.means().iter().map(|v| v.len()).sum::<usize>()) + 256
        }
        FittedMlModel::BisectingKMeans(m) => {
            8 * m.cluster_centers().iter().map(|c| c.size()).sum::<usize>() + 256
        }
        FittedMlModel::PowerIterationClustering(m) => 16 * m.assignment.len() + 256,
        FittedMlModel::CountVectorizer(m) => {
            8 * m.vocabulary().iter().map(|v| v.len()).sum::<usize>() + 256
        }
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
) -> (
    serde_json::Map<String, serde_json::Value>,
    serde_json::Map<String, serde_json::Value>,
) {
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
                ArrowDataType::Float64
                | ArrowDataType::Float32
                | ArrowDataType::Int32
                | ArrowDataType::Int64 => {
                    let scalar =
                        ScalarValue::try_from_array(array, row).map_err(ConnectError::Sql)?;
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
                let relevant_total: f64 =
                    label_dense[..n].iter().filter(|v| **v > 0.0).count() as f64;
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
    weights: Option<&[f64]>,
    distance_measure: &str,
) -> Result<f64, ConnectError> {
    let error = |e: engine_ml::ClusteringEvaluatorError| ConnectError::UnsupportedPlan(e.to_string());
    if features.len() != clusters.len() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must have matching feature/cluster counts".into(),
        ));
    }
    let examples: Vec<engine_ml::ClusteringExample> = features
        .iter()
        .zip(clusters)
        .map(|(v, c)| engine_ml::ClusteringExample::new(*c, v.to_dense()))
        .collect();
    engine_ml::ClusteringEvaluator::new()
        .with_distance_measure(distance_measure)
        .map_err(error)?
        .evaluate(&examples, weights)
        .map_err(error)
}

fn multiclass_metric(
    labels: &[f64],
    predictions: &[f64],
    metric: &str,
) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let mut all_labels: Vec<f64> = labels.iter().chain(predictions).copied().collect();
    all_labels.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    all_labels.dedup();
    let n = labels.len() as f64;
    let correct = labels
        .iter()
        .zip(predictions)
        .filter(|(l, p)| l == p)
        .count() as f64;
    match metric {
        "accuracy" => Ok(correct / n),
        "weightedPrecision"
        | "weightedRecall"
        | "weightedF1"
        | "f1"
        | "weightedTruePositiveRate" => {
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

fn regression_metric(
    labels: &[f64],
    predictions: &[f64],
    metric: &str,
) -> Result<f64, ConnectError> {
    if labels.len() != predictions.len() || labels.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "ML evaluator dataset must be non-empty with matching label/prediction counts".into(),
        ));
    }
    let n = labels.len() as f64;
    let mse = labels
        .iter()
        .zip(predictions)
        .map(|(l, p)| (l - p) * (l - p))
        .sum::<f64>()
        / n;
    match metric {
        "mse" => Ok(mse),
        "rmse" => Ok(mse.sqrt()),
        "mae" => Ok(labels
            .iter()
            .zip(predictions)
            .map(|(l, p)| (l - p).abs())
            .sum::<f64>()
            / n),
        "r2" => {
            let mean = labels.iter().sum::<f64>() / n;
            let ss_tot: f64 = labels.iter().map(|l| (l - mean) * (l - mean)).sum();
            let ss_res: f64 = labels
                .iter()
                .zip(predictions)
                .map(|(l, p)| (l - p) * (l - p))
                .sum();
            Ok(if ss_tot > 0.0 {
                1.0 - ss_res / ss_tot
            } else {
                0.0
            })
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
                let arrays: Vec<ArrayRef> = scalars
                    .iter()
                    .map(|v| v.clone().to_array_of_size(1).unwrap())
                    .collect();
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
            Field::new("size", ArrowDataType::Int32, true),
            Field::new(
                "indices",
                ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, false))),
                true,
            ),
            Field::new(
                "values",
                ArrowDataType::List(Arc::new(Field::new(
                    "element",
                    ArrowDataType::Float64,
                    false,
                ))),
                true,
            ),
        ]
        .into(),
    )
}

fn dense_vector_udt_array(rows: &[Vec<f64>]) -> ArrayRef {
    use datafusion::arrow::array::{Int8Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
    let n = rows.len();
    let types = Int8Array::from(vec![1_i8; n]);
    let sizes = Int32Array::new_null(n);
    let indices_offsets = datafusion::arrow::buffer::OffsetBuffer::new(
        datafusion::arrow::buffer::ScalarBuffer::new(vec![0_i32; n + 1].into(), 0, n + 1),
    );
    let indices = ListArray::new(
        Arc::new(Field::new("element", ArrowDataType::Int32, false)),
        indices_offsets,
        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
        Some(NullBuffer::new(BooleanBuffer::from(vec![false; n]))),
    );
    let mut values_flat = Vec::new();
    let mut values_offsets = vec![0_i32];
    for row in rows {
        values_flat.extend(row.iter().copied());
        values_offsets.push(values_flat.len() as i32);
    }
    let values =
        ListArray::new(
            Arc::new(Field::new("element", ArrowDataType::Float64, false)),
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
            Arc::new(Field::new("size", ArrowDataType::Int32, true)),
            Arc::new(sizes) as ArrayRef,
        ),
        (
            Arc::new(Field::new(
                "indices",
                ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, false))),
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
                    false,
                ))),
                true,
            )),
            Arc::new(values) as ArrayRef,
        ),
    ]);
    Arc::new(struct_array)
}

#[cfg(test)]
mod tests {
    use super::{
        ConnectSession, CountVectorizerModel, FittedMlModel, OneHotEncoderHandleInvalid,
        StringIndexer, StringIndexerHandleInvalid, distributed_idf_statistics,
        distributed_max_abs_statistics, distributed_minmax_statistics, distributed_quantile_splits,
        distributed_standard_scaler_statistics, proto,
    };
    use datafusion::arrow::array::{
        Array, Float64Array, Int8Array, Int32Array, ListArray, StringArray, StructArray,
    };
    use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ScalarValue;
    use std::sync::Arc;

    #[allow(deprecated)]
    fn bucketizer_test_params(handle_invalid: &str) -> proto::MlParams {
        let split_values = [f64::NEG_INFINITY, 19.0, 39.0, 59.0, 79.0, f64::INFINITY];
        proto::MlParams {
            params: std::collections::HashMap::from([
                (
                    "inputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("value".into())))
                        .unwrap(),
                ),
                (
                    "outputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("bucket".into())))
                        .unwrap(),
                ),
                (
                    "handleInvalid".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some(
                        handle_invalid.to_string(),
                    )))
                    .unwrap(),
                ),
                (
                    "splits".to_string(),
                    proto::expression::Literal {
                        data_type: None,
                        literal_type: Some(proto::expression::literal::LiteralType::Array(
                            proto::expression::literal::Array {
                                element_type: None,
                                elements: split_values
                                    .into_iter()
                                    .map(|value| proto::expression::Literal {
                                        data_type: None,
                                        literal_type: Some(
                                            proto::expression::literal::LiteralType::Double(value),
                                        ),
                                    })
                                    .collect(),
                            },
                        )),
                    },
                ),
            ]),
        }
    }

    #[tokio::test]
    async fn string_indexer_fit_aggregates_partition_counts_before_collecting() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new("input", DataType::Utf8, true)]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some("b"),
                Some("a"),
                None,
            ]))],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some("a"),
                Some("a"),
                Some("b"),
                Some("c"),
            ]))],
        )
        .unwrap();
        session
            .register_batches("training_labels", schema, vec![vec![first], vec![second]])
            .unwrap();

        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.StringIndexer".into(),
                uid: "distributed_string_indexer_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: None,
            dataset: Some(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                    query: "SELECT input FROM training_labels".into(),
                    ..Default::default()
                })),
            }),
        };

        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the fitted model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::StringIndexer(model)) = models.get(&reference.id) else {
            panic!("cached object should be a StringIndexer model");
        };
        assert_eq!(
            model.labels(),
            &["a".to_string(), "b".to_string(), "c".to_string()]
        );
    }

    #[tokio::test]
    async fn one_hot_encoder_fit_fetch_and_transform_are_distributed() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("idx", DataType::Float64, true),
        ]));
        let train_first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(1.0)])),
            ],
        )
        .unwrap();
        let train_second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(Float64Array::from(vec![Some(2.0)])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "one_hot_training",
                schema.clone(),
                vec![vec![train_first], vec![train_second]],
            )
            .unwrap();
        let training = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, idx FROM one_hot_training".into(),
                ..Default::default()
            })),
        };
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.OneHotEncoder".into(),
                uid: "distributed_one_hot_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams {
                params: std::collections::HashMap::from([
                    ("inputCols".into(), string_array_connect_literal(&["idx"])),
                    (
                        "outputCols".into(),
                        string_array_connect_literal(&["encoded"]),
                    ),
                ]),
            }),
            dataset: Some(training),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("OneHotEncoder Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("OneHotEncoder Fit should cache the fitted model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::OneHotEncoder(model)) = models.get(&reference.id) else {
            panic!("cached object should be an OneHotEncoder model");
        };
        assert_eq!(model.category_size(), 3);
        assert_eq!(model.drop_last(), true);
        assert_eq!(model.handle_invalid(), OneHotEncoderHandleInvalid::Error);
        drop(models);

        let fetched = session
            .ml_fetch(&proto::Fetch {
                obj_ref: Some(reference.clone()),
                methods: vec![proto::fetch::Method {
                    method: "categorySizes".into(),
                    args: Vec::new(),
                }],
            })
            .unwrap();
        let Some(proto::ml_command_result::ResultType::Param(value)) = fetched.result_type else {
            panic!("categorySizes fetch should return an array literal");
        };
        let Some(proto::expression::literal::LiteralType::Array(array)) = value.literal_type else {
            panic!("categorySizes fetch should return an array literal");
        };
        assert_eq!(array.elements.len(), 1);
        assert!(matches!(
            array.elements[0].literal_type,
            Some(proto::expression::literal::LiteralType::Integer(3))
        ));

        let transform_schema = schema.clone();
        let transform_first = RecordBatch::try_new(
            transform_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(1.5)])),
            ],
        )
        .unwrap();
        let transform_second = RecordBatch::try_new(
            transform_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(Float64Array::from(vec![Some(2.0), None])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "one_hot_transform",
                transform_schema,
                vec![vec![transform_first], vec![transform_second]],
            )
            .unwrap();
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, idx FROM one_hot_transform".into(),
                ..Default::default()
            })),
        };
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(input.clone())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(
                reference.clone(),
            )),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1, "transform should preserve partitions");
        let mut rows = std::collections::BTreeMap::new();
        for partition in partitions {
            for batch in partition {
                let id_index = batch.schema().index_of("id").unwrap();
                let output_index = batch.schema().index_of("encoded").unwrap();
                for row in 0..batch.num_rows() {
                    let id = batch
                        .column(id_index)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .value(row);
                    let output = batch.column(output_index);
                    let dense = if output.is_null(row) {
                        None
                    } else {
                        Some(
                            super::arrow_row_to_ml_vector(output, row)
                                .unwrap()
                                .to_dense(),
                        )
                    };
                    rows.insert(id, dense);
                }
            }
        }
        assert_eq!(rows[&0], Some(vec![1.0, 0.0]));
        assert_eq!(rows[&1], Some(vec![0.0, 1.0]));
        assert_eq!(rows[&2], Some(vec![0.0, 0.0]));
        assert_eq!(rows[&3], None);

        let invalid_schema = Arc::new(Schema::new(vec![Field::new(
            "idx",
            DataType::Float64,
            true,
        )]));
        let invalid_batch = RecordBatch::try_new(
            invalid_schema.clone(),
            vec![Arc::new(Float64Array::from(vec![Some(3.0)]))],
        )
        .unwrap();
        session
            .register_batches("one_hot_invalid", invalid_schema, vec![vec![invalid_batch]])
            .unwrap();
        let invalid_input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT idx FROM one_hot_invalid".into(),
                ..Default::default()
            })),
        };
        let invalid_transform = proto::ml_relation::Transform {
            input: Some(Box::new(invalid_input.clone())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(
                reference.clone(),
            )),
            params: Some(proto::MlParams::default()),
        };
        assert!(
            session
                .ml_transform_query(&invalid_transform)
                .await
                .is_err()
        );

        // Spark's `keep` policy maps unknown values to an extra category only
        // when dropLast=false; the transform params override the fitted model.
        let keep_params = proto::MlParams {
            params: std::collections::HashMap::from([
                (
                    "handleInvalid".into(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("keep".into())))
                        .unwrap(),
                ),
                (
                    "dropLast".into(),
                    super::scalar_to_connect_literal(ScalarValue::Boolean(Some(false))).unwrap(),
                ),
            ]),
        };
        let keep_transform = proto::ml_relation::Transform {
            input: Some(Box::new(invalid_input)),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(reference)),
            params: Some(keep_params),
        };
        let kept = session.ml_transform_query(&keep_transform).await.unwrap();
        let kept_batches = kept.collect_partitioned().await.unwrap();
        let kept_vector = super::arrow_row_to_ml_vector(&kept_batches[0][0].column(1), 0)
            .unwrap()
            .to_dense();
        assert_eq!(kept_vector, [0.0, 0.0, 0.0, 1.0]);
    }

    #[tokio::test]
    async fn one_hot_encoder_multi_column_fit_fetch_and_transform_are_distributed() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Float64, true),
        ]));
        let train_first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(1.0)])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(2.0)])),
            ],
        )
        .unwrap();
        let train_second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(Float64Array::from(vec![Some(1.0)])),
                Arc::new(Float64Array::from(vec![Some(1.0)])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "one_hot_multi_training",
                schema.clone(),
                vec![vec![train_first], vec![train_second]],
            )
            .unwrap();
        let training = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, a, b FROM one_hot_multi_training".into(),
                ..Default::default()
            })),
        };
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.OneHotEncoder".into(),
                uid: "distributed_multi_one_hot_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams {
                params: std::collections::HashMap::from([
                    (
                        "inputCols".into(),
                        string_array_connect_literal(&["a", "b"]),
                    ),
                    (
                        "outputCols".into(),
                        string_array_connect_literal(&["encoded_a", "encoded_b"]),
                    ),
                    (
                        "handleInvalid".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("keep".into())))
                            .unwrap(),
                    ),
                    (
                        "dropLast".into(),
                        super::scalar_to_connect_literal(ScalarValue::Boolean(Some(false)))
                            .unwrap(),
                    ),
                ]),
            }),
            dataset: Some(training),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("OneHotEncoder Fit should return a fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("OneHotEncoder Fit should return an object reference");
        };
        {
            let models = session.ml_models.read().unwrap();
            let Some(FittedMlModel::OneHotEncoder(model)) = models.get(&reference.id) else {
                panic!("cached object should be an OneHotEncoder model");
            };
            assert_eq!(model.category_sizes(), [2, 3]);
            assert_eq!(model.input_cols(), ["a", "b"]);
            assert_eq!(model.output_cols(), ["encoded_a", "encoded_b"]);
        }

        let fetched = session
            .ml_fetch(&proto::Fetch {
                obj_ref: Some(reference.clone()),
                methods: vec![proto::fetch::Method {
                    method: "categorySizes".into(),
                    args: Vec::new(),
                }],
            })
            .unwrap();
        let Some(proto::ml_command_result::ResultType::Param(value)) = fetched.result_type else {
            panic!("categorySizes fetch should return an array literal");
        };
        let Some(proto::expression::literal::LiteralType::Array(array)) = value.literal_type else {
            panic!("categorySizes fetch should return an array literal");
        };
        assert_eq!(array.elements.len(), 2);
        assert!(matches!(
            array.elements[0].literal_type,
            Some(proto::expression::literal::LiteralType::Integer(2))
        ));
        assert!(matches!(
            array.elements[1].literal_type,
            Some(proto::expression::literal::LiteralType::Integer(3))
        ));

        let transform_first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(1.0)])),
                Arc::new(Float64Array::from(vec![Some(0.0), Some(2.0)])),
            ],
        )
        .unwrap();
        let transform_second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(Float64Array::from(vec![Some(0.9), None])),
                Arc::new(Float64Array::from(vec![Some(1.0), Some(3.0)])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "one_hot_multi_transform",
                schema,
                vec![vec![transform_first], vec![transform_second]],
            )
            .unwrap();
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, a, b FROM one_hot_multi_transform".into(),
                ..Default::default()
            })),
        };
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(input)),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(reference)),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1, "transform should preserve partitions");
        let mut rows = std::collections::BTreeMap::new();
        for partition in partitions {
            for batch in partition {
                let id = batch
                    .column(batch.schema().index_of("id").unwrap())
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let encoded_a = batch.column(batch.schema().index_of("encoded_a").unwrap());
                let encoded_b = batch.column(batch.schema().index_of("encoded_b").unwrap());
                for row in 0..batch.num_rows() {
                    rows.insert(
                        id.value(row),
                        (
                            if encoded_a.is_null(row) {
                                None
                            } else {
                                Some(
                                    super::arrow_row_to_ml_vector(encoded_a, row)
                                        .unwrap()
                                        .to_dense(),
                                )
                            },
                            if encoded_b.is_null(row) {
                                None
                            } else {
                                Some(
                                    super::arrow_row_to_ml_vector(encoded_b, row)
                                        .unwrap()
                                        .to_dense(),
                                )
                            },
                        ),
                    );
                }
            }
        }
        assert_eq!(
            rows[&0],
            (Some(vec![1.0, 0.0, 0.0]), Some(vec![1.0, 0.0, 0.0, 0.0]))
        );
        assert_eq!(
            rows[&1],
            (Some(vec![0.0, 1.0, 0.0]), Some(vec![0.0, 0.0, 1.0, 0.0]))
        );
        assert_eq!(
            rows[&2],
            (Some(vec![1.0, 0.0, 0.0]), Some(vec![0.0, 1.0, 0.0, 0.0]))
        );
        assert_eq!(rows[&3], (None, Some(vec![0.0, 0.0, 0.0, 1.0])));
    }

    #[tokio::test]
    async fn string_indexer_model_transform_is_partitioned_and_matches_spark_modes() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(StringArray::from(vec![Some("unknown"), None::<&str>])),
            ],
        )
        .unwrap();
        let empty = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(Vec::<i32>::new())),
                Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "string_indexer_transform_input",
                schema,
                vec![vec![first], vec![second], vec![empty]],
            )
            .unwrap();
        let model = StringIndexer::new("value", "indexed")
            .unwrap()
            .with_handle_invalid(StringIndexerHandleInvalid::Error)
            .fit_from_frequencies(&[("a".into(), 2), ("b".into(), 1)]);
        session.ml_models.write().unwrap().insert(
            "string_indexer_transform_model".into(),
            FittedMlModel::StringIndexer(model),
        );
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, value FROM string_indexer_transform_input".into(),
                ..Default::default()
            })),
        };
        let transform = |handle_invalid: &str| proto::ml_relation::Transform {
            input: Some(Box::new(input.clone())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(
                proto::ObjectRef {
                    id: "string_indexer_transform_model".into(),
                },
            )),
            params: Some(proto::MlParams {
                params: std::collections::HashMap::from([
                    (
                        "handleInvalid".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some(
                            handle_invalid.to_string(),
                        )))
                        .unwrap(),
                    ),
                    (
                        "inputCol".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("value".into())))
                            .unwrap(),
                    ),
                    (
                        "outputCol".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("indexed".into())))
                            .unwrap(),
                    ),
                ]),
            }),
        };

        let keep = session
            .ml_transform_query(&transform("keep"))
            .await
            .unwrap();
        let keep_partitions = keep.collect_partitioned().await.unwrap();
        assert!(keep_partitions.len() > 1);
        let mut keep_rows = Vec::new();
        for partition in keep_partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let indexes = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                keep_rows
                    .extend((0..batch.num_rows()).map(|row| (ids.value(row), indexes.value(row))));
            }
        }
        keep_rows.sort_by_key(|(id, _)| *id);
        assert_eq!(keep_rows, [(0, 0.0), (1, 1.0), (2, 2.0), (3, 2.0)]);

        let skip = session
            .ml_transform_query(&transform("skip"))
            .await
            .unwrap();
        let skip_partitions = skip.collect_partitioned().await.unwrap();
        assert!(skip_partitions.len() > 1);
        let mut skip_ids = Vec::new();
        for partition in skip_partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                skip_ids.extend(ids.values().iter().copied());
            }
        }
        skip_ids.sort_unstable();
        assert_eq!(skip_ids, [0, 1]);

        let error = match session.ml_transform_query(&transform("error")).await {
            Err(error) => error,
            Ok(_) => panic!("StringIndexer should fail for null or unseen labels"),
        };
        assert!(error.to_string().contains("FAILED_EXECUTE_UDF"), "{error}");
    }

    #[tokio::test]
    async fn index_to_string_transform_is_partitioned_and_matches_spark_casts() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("idx", DataType::Float64, true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![Some(-0.9), Some(0.9)])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(Float64Array::from(vec![Some(1.9), Some(2.0)])),
            ],
        )
        .unwrap();
        let empty = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(Vec::<i32>::new())),
                Arc::new(Float64Array::from(Vec::<Option<f64>>::new())),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "index_to_string_transform_input",
                schema,
                vec![vec![first], vec![second], vec![empty]],
            )
            .unwrap();
        let input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, idx FROM index_to_string_transform_input".into(),
                ..Default::default()
            })),
        };
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(input)),
            operator: Some(proto::ml_relation::transform::Operator::Transformer(
                proto::MlOperator {
                    name: "org.apache.spark.ml.feature.IndexToString".into(),
                    uid: "index_to_string_test".into(),
                    r#type: proto::ml_operator::OperatorType::Transformer as i32,
                },
            )),
            params: Some(proto::MlParams {
                params: std::collections::HashMap::from([
                    (
                        "inputCol".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("idx".into())))
                            .unwrap(),
                    ),
                    (
                        "outputCol".into(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("label".into())))
                            .unwrap(),
                    ),
                    (
                        "labels".into(),
                        string_array_connect_literal(&["zero", "one", "two"]),
                    ),
                ]),
            }),
        };

        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut rows = Vec::new();
        for partition in partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let labels = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                rows.extend(
                    (0..batch.num_rows())
                        .map(|row| (ids.value(row), labels.value(row).to_string())),
                );
            }
        }
        rows.sort_by_key(|(id, _)| *id);
        assert_eq!(
            rows,
            [
                (0, "zero".into()),
                (1, "zero".into()),
                (2, "one".into()),
                (3, "two".into())
            ]
        );

        let mut overwrite_transform = transform.clone();
        let params = overwrite_transform.params.as_mut().unwrap();
        params.params.insert(
            "outputCol".into(),
            super::scalar_to_connect_literal(ScalarValue::Utf8(Some("idx".into()))).unwrap(),
        );
        let overwrite_error = match session.ml_transform_query(&overwrite_transform).await {
            Err(error) => error,
            Ok(_) => panic!("IndexToString should reject an existing output column"),
        };
        assert!(overwrite_error.to_string().contains("already exists"));

        let invalid_schema = Arc::new(Schema::new(vec![Field::new(
            "idx",
            DataType::Float64,
            true,
        )]));
        let invalid_batch = RecordBatch::try_new(
            invalid_schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(3.0),
                Some(f64::NAN),
                None,
            ]))],
        )
        .unwrap();
        session
            .register_batches(
                "index_to_string_invalid_input",
                invalid_schema,
                vec![vec![invalid_batch]],
            )
            .unwrap();
        let invalid_transform = proto::ml_relation::Transform {
            input: Some(Box::new(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                    query: "SELECT idx FROM index_to_string_invalid_input".into(),
                    ..Default::default()
                })),
            })),
            ..transform
        };
        let error = match session.ml_transform_query(&invalid_transform).await {
            Err(error) => error,
            Ok(_) => panic!("IndexToString should fail on null, NaN, and out-of-range indices"),
        };
        assert!(error.to_string().contains("cast overflow"));
    }

    #[tokio::test]
    async fn count_vectorizer_fit_aggregates_term_and_document_frequencies() {
        use super::distributed_count_vectorizer_statistics;

        let session = ConnectSession::new();
        let element = Arc::new(Field::new("element", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "words",
            DataType::List(element.clone()),
            true,
        )]));
        let first_values = Arc::new(StringArray::from(vec![
            "rust", "spark", "rust", "rust", "sql",
        ]));
        let first_array = ListArray::new(
            element.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 3, 5])),
            first_values,
            None,
        );
        let first = RecordBatch::try_new(schema.clone(), vec![Arc::new(first_array)]).unwrap();
        let second_values = Arc::new(StringArray::from(vec!["spark", "sql", "sql"]));
        let second_array = ListArray::new(
            element,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 3])),
            second_values,
            None,
        );
        let second = RecordBatch::try_new(schema.clone(), vec![Arc::new(second_array)]).unwrap();
        session
            .register_batches("training_words", schema, vec![vec![first], vec![second]])
            .unwrap();

        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT words FROM training_words".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let statistics = distributed_count_vectorizer_statistics(&session.sql, &query, "words")
            .await
            .unwrap()
            .expect("non-null token arrays should use grouped statistics");
        assert_eq!(statistics.document_count, 3);
        let mut term_counts = statistics.term_counts.clone();
        term_counts.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            term_counts,
            vec![
                ("rust".into(), 3, 2),
                ("spark".into(), 2, 2),
                ("sql".into(), 3, 2),
            ]
        );

        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.CountVectorizer".into(),
                uid: "distributed_count_vectorizer_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: None,
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the fitted model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::CountVectorizer(model)) = models.get(&reference.id) else {
            panic!("cached object should be a CountVectorizer model");
        };
        assert_eq!(
            model.vocabulary(),
            &["rust".to_string(), "sql".to_string(), "spark".to_string()]
        );
        let expected_model = model.clone();
        drop(models);
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(fit.dataset.clone().unwrap())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(reference)),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1, "CountVectorizer must retain multiple partitions");
        let mut count = 0;
        for partition in partitions {
            for batch in partition {
                let input_index = batch.schema().index_of("words").unwrap();
                let output_index = batch.schema().index_of("features").unwrap();
                let input = batch.column(input_index).as_any().downcast_ref::<ListArray>().unwrap();
                for row in 0..batch.num_rows() {
                    let words = input.value(row);
                    let words = words.as_any().downcast_ref::<StringArray>().unwrap();
                    let words = words.iter().map(|word| word.unwrap().to_string()).collect::<Vec<_>>();
                    let actual = super::arrow_row_to_ml_vector(batch.column(output_index), row).unwrap();
                    assert_eq!(actual, expected_model.transform(&words).unwrap());
                    count += 1;
                }
            }
        }
        assert_eq!(count, 3);

    }

    #[tokio::test]
    async fn idf_fit_aggregates_dense_and_sparse_vector_frequencies() {
        use datafusion::common::ScalarValue;

        let session = ConnectSession::new();
        let indices_field = Arc::new(Field::new("element", DataType::Int32, false));
        let values_field = Arc::new(Field::new("element", DataType::Float64, false));
        let vector_fields = vec![
            Field::new("type", DataType::Int8, false),
            Field::new("size", DataType::Int32, true),
            Field::new("indices", DataType::List(indices_field.clone()), true),
            Field::new("values", DataType::List(values_field.clone()), true),
        ];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "features",
            DataType::Struct(vector_fields.clone().into()),
            true,
        )]));
        let make_batch = |kinds: Vec<i8>,
                          sizes: Vec<Option<i32>>,
                          index_offsets: Vec<i32>,
                          indices: Vec<i32>,
                          index_validity: Vec<bool>,
                          value_offsets: Vec<i32>,
                          values: Vec<f64>| {
            let indices = ListArray::new(
                indices_field.clone(),
                OffsetBuffer::new(ScalarBuffer::from(index_offsets)),
                Arc::new(Int32Array::from(indices)),
                Some(NullBuffer::new(BooleanBuffer::from(index_validity))),
            );
            let values = ListArray::new(
                values_field.clone(),
                OffsetBuffer::new(ScalarBuffer::from(value_offsets)),
                Arc::new(Float64Array::from(values)),
                None,
            );
            let vectors = StructArray::new(
                vector_fields.clone().into(),
                vec![
                    Arc::new(Int8Array::from(kinds)),
                    Arc::new(Int32Array::from(sizes)),
                    Arc::new(indices),
                    Arc::new(values),
                ],
                None,
            );
            RecordBatch::try_new(schema.clone(), vec![Arc::new(vectors)]).unwrap()
        };
        let first = make_batch(
            vec![1, 0],
            vec![None, Some(4)],
            vec![0, 0, 2],
            vec![0, 2],
            vec![false, true],
            vec![0, 4, 6],
            vec![1.0, 0.0, 2.0, 0.0, 0.0, 3.0],
        );
        let second = make_batch(
            vec![1],
            vec![None],
            vec![0, 0],
            vec![],
            vec![false],
            vec![0, 4],
            vec![0.0, 4.0, 0.0, 0.0],
        );
        session
            .register_batches("training_vectors", schema, vec![vec![first], vec![second]])
            .unwrap();

        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_vectors".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let statistics = distributed_idf_statistics(&session.sql, &query, "features")
            .await
            .unwrap()
            .expect("VectorUDT inputs should use grouped IDF statistics");
        assert_eq!(statistics.vector_size, 4);
        assert_eq!(statistics.document_count, 3);
        assert_eq!(
            statistics.document_frequencies,
            vec![(0, 1), (1, 1), (2, 2)]
        );

        let mut params = std::collections::HashMap::new();
        params.insert(
            "inputCol".to_string(),
            super::scalar_to_connect_literal(ScalarValue::Utf8(Some("features".into()))).unwrap(),
        );
        params.insert(
            "outputCol".to_string(),
            super::scalar_to_connect_literal(ScalarValue::Utf8(Some("idf".into()))).unwrap(),
        );
        params.insert(
            "minDocFreq".to_string(),
            super::scalar_to_connect_literal(ScalarValue::Int32(Some(2))).unwrap(),
        );
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.IDF".into(),
                uid: "distributed_idf_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams { params }),
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the fitted model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::IDF(model)) = models.get(&reference.id) else {
            panic!("cached object should be an IDF model");
        };
        assert_eq!(model.input_col(), "features");
        assert_eq!(model.output_col(), "idf");
        assert_eq!(model.doc_freq(), &[0, 0, 2, 0]);
        assert_eq!(model.num_docs(), 3);
        assert!((model.idf()[2] - ((4.0_f64 / 3.0).ln())).abs() < 1e-12);
        let expected_model = model.clone();
        drop(models);
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(fit.dataset.clone().unwrap())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(reference)),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1, "IDF must retain partitioned execution");
        let mut count = 0;
        for partition in partitions {
            for batch in partition {
                let input_index = batch.schema().index_of("features").unwrap();
                let output_index = batch.schema().index_of("idf").unwrap();
                for row in 0..batch.num_rows() {
                    let input = super::arrow_row_to_ml_vector(batch.column(input_index), row).unwrap();
                    let actual = super::arrow_row_to_ml_vector(batch.column(output_index), row).unwrap();
                    assert_eq!(actual, expected_model.transform(&input).unwrap());
                    count += 1;
                }
            }
        }
        assert_eq!(count, 3);

    }

    #[tokio::test]
    async fn max_abs_scaler_fit_aggregates_dense_and_sparse_vectors() {
        use datafusion::common::ScalarValue;

        let session = ConnectSession::new();
        let indices_field = Arc::new(Field::new("element", DataType::Int32, false));
        let values_field = Arc::new(Field::new("element", DataType::Float64, false));
        let vector_fields = vec![
            Field::new("type", DataType::Int8, false),
            Field::new("size", DataType::Int32, true),
            Field::new("indices", DataType::List(indices_field.clone()), true),
            Field::new("values", DataType::List(values_field.clone()), true),
        ];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "features",
            DataType::Struct(vector_fields.clone().into()),
            true,
        )]));
        let dense_indices = ListArray::new(
            indices_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 0, 0])),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            Some(NullBuffer::new(BooleanBuffer::from(vec![false, false]))),
        );
        let dense_values = ListArray::new(
            values_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 4, 8])),
            Arc::new(Float64Array::from(vec![
                1.0, 0.0, 2.0, 0.0, 0.0, 4.0, 0.0, 0.0,
            ])),
            None,
        );
        let dense_vectors = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8, 1])),
                Arc::new(Int32Array::new_null(2)),
                Arc::new(dense_indices),
                Arc::new(dense_values),
            ],
            None,
        );
        let dense_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(dense_vectors)]).unwrap();

        let sparse_indices = ListArray::new(
            indices_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
            Arc::new(Int32Array::from(vec![0_i32, 2])),
            None,
        );
        let sparse_values = ListArray::new(
            values_field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
            Arc::new(Float64Array::from(vec![-7.0, 3.0])),
            None,
        );
        let sparse_vectors = StructArray::new(
            vector_fields.into(),
            vec![
                Arc::new(Int8Array::from(vec![0_i8])),
                Arc::new(Int32Array::from(vec![Some(4)])),
                Arc::new(sparse_indices),
                Arc::new(sparse_values),
            ],
            None,
        );
        let sparse_batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(sparse_vectors)]).unwrap();
        session
            .register_batches(
                "training_max_abs_vectors",
                schema,
                vec![vec![dense_batch], vec![sparse_batch]],
            )
            .unwrap();

        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_max_abs_vectors".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let statistics = distributed_max_abs_statistics(&session.sql, &query, "features")
            .await
            .unwrap()
            .expect("VectorUDT inputs should use grouped MaxAbsScaler statistics");
        assert_eq!(statistics.max_abs, [7.0, 4.0, 3.0, 0.0]);

        let mut params = std::collections::HashMap::new();
        params.insert(
            "inputCol".to_string(),
            super::scalar_to_connect_literal(ScalarValue::Utf8(Some("features".into()))).unwrap(),
        );
        params.insert(
            "outputCol".to_string(),
            super::scalar_to_connect_literal(ScalarValue::Utf8(Some("scaled".into()))).unwrap(),
        );
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.MaxAbsScaler".into(),
                uid: "distributed_max_abs_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams { params }),
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the fitted model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::MaxAbsScaler(model)) = models.get(&reference.id) else {
            panic!("cached object should be a MaxAbsScaler model");
        };
        assert_eq!(model.max_abs(), [7.0, 4.0, 3.0, 0.0]);
        assert_eq!(model.input_col(), "features");
        assert_eq!(model.output_col(), "scaled");
        drop(models);

        let transform_input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_max_abs_vectors".into(),
                ..Default::default()
            })),
        };
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(transform_input)),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(
                reference.clone(),
            )),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(
            partitions.len() > 1,
            "MaxAbsScaler should preserve partitions"
        );
        let mut scaled_rows = Vec::new();
        let mut sparse_output_count = 0;
        for partition in partitions {
            for batch in partition {
                let index = batch.schema().index_of("scaled").unwrap();
                for row in 0..batch.num_rows() {
                    let vector = super::arrow_row_to_ml_vector(batch.column(index), row).unwrap();
                    if matches!(vector, engine_ml::MlVector::Sparse(_)) {
                        sparse_output_count += 1;
                    }
                    scaled_rows.push(vector.to_dense());
                }
            }
        }
        assert_eq!(scaled_rows.len(), 3);
        assert_eq!(scaled_rows[0], [1.0 / 7.0, 0.0, 2.0 / 3.0, 0.0]);
        assert_eq!(scaled_rows[1], [0.0, 1.0, 0.0, 0.0]);
        assert_eq!(scaled_rows[2], [-1.0, 0.0, 1.0, 0.0]);
        assert_eq!(sparse_output_count, 1, "sparse VectorUDT must stay sparse");

        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_max_abs_vectors".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let statistics = distributed_minmax_statistics(&session.sql, &query, "features")
            .await
            .unwrap()
            .expect("VectorUDT inputs should use grouped MinMaxScaler statistics");
        assert_eq!(statistics.minima, [-7.0, 0.0, 0.0, 0.0]);
        assert_eq!(statistics.maxima, [1.0, 4.0, 3.0, 0.0]);

        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.MinMaxScaler".into(),
                uid: "distributed_minmax_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams {
                params: [
                    (
                        "inputCol".to_string(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some(
                            "features".into(),
                        )))
                        .unwrap(),
                    ),
                    (
                        "outputCol".to_string(),
                        super::scalar_to_connect_literal(ScalarValue::Utf8(Some("scaled".into())))
                            .unwrap(),
                    ),
                ]
                .into_iter()
                .collect(),
            }),
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted MinMaxScaler model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the MinMaxScaler model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::MinMaxScaler(model)) = models.get(&reference.id) else {
            panic!("cached object should be a MinMaxScaler model");
        };
        assert_eq!(model.minima(), [-7.0, 0.0, 0.0, 0.0]);
        assert_eq!(model.maxima(), [1.0, 4.0, 3.0, 0.0]);
        assert_eq!(model.input_col(), "features");
        assert_eq!(model.output_col(), "scaled");
        drop(models);

        let transform_input = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_max_abs_vectors".into(),
                ..Default::default()
            })),
        };
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(transform_input)),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(
                reference.clone(),
            )),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(
            partitions.len() > 1,
            "MinMaxScaler should preserve partitions"
        );
        let mut minmax_rows = Vec::new();
        for partition in partitions {
            for batch in partition {
                let index = batch.schema().index_of("scaled").unwrap();
                for row in 0..batch.num_rows() {
                    minmax_rows.push(
                        super::arrow_row_to_ml_vector(batch.column(index), row)
                            .unwrap()
                            .to_dense(),
                    );
                }
            }
        }
        let expected_minmax = [
            [1.0, 0.0, 2.0 / 3.0, 0.5],
            [7.0 / 8.0, 1.0, 0.0, 0.5],
            [0.0, 0.0, 1.0, 0.5],
        ];
        assert_eq!(minmax_rows.len(), expected_minmax.len());
        for (actual, expected) in minmax_rows.iter().zip(expected_minmax) {
            for (actual_value, expected_value) in actual.iter().zip(expected) {
                assert!((actual_value - expected_value).abs() < 1e-12);
            }
        }

        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT features FROM training_max_abs_vectors".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let statistics = distributed_standard_scaler_statistics(&session.sql, &query, "features")
            .await
            .unwrap()
            .expect("VectorUDT inputs should use grouped StandardScaler statistics");
        assert_eq!(statistics.means, [-2.0, 4.0 / 3.0, 5.0 / 3.0, 0.0]);
        let expected_std = [
            19.0_f64.sqrt(),
            (16.0_f64 / 3.0).sqrt(),
            (7.0_f64 / 3.0).sqrt(),
            0.0,
        ];
        for (actual, expected) in statistics.standard_deviations.iter().zip(expected_std) {
            assert!((actual - expected).abs() < 1e-12);
        }

        let standard_params = [
            (
                "inputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("features".into())))
                    .unwrap(),
            ),
            (
                "outputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("standard".into())))
                    .unwrap(),
            ),
            (
                "withMean".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Boolean(Some(true))).unwrap(),
            ),
            (
                "withStd".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Boolean(Some(true))).unwrap(),
            ),
        ]
        .into_iter()
        .collect();
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.StandardScaler".into(),
                uid: "distributed_standard_scaler_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams {
                params: standard_params,
            }),
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted StandardScaler model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the StandardScaler model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::StandardScaler(model)) = models.get(&reference.id) else {
            panic!("cached object should be a StandardScaler model");
        };
        assert_eq!(model.means(), [-2.0, 4.0 / 3.0, 5.0 / 3.0, 0.0]);
        assert_eq!(model.input_col(), "features");
        assert_eq!(model.output_col(), "standard");
        let expected_model = model.clone();
        drop(models);
        let transform = proto::ml_relation::Transform {
            input: Some(Box::new(fit.dataset.clone().unwrap())),
            operator: Some(proto::ml_relation::transform::Operator::ObjRef(reference)),
            params: Some(proto::MlParams::default()),
        };
        let transformed = session.ml_transform_query(&transform).await.unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1, "StandardScaler must preserve partitioned execution");
        let mut count = 0;
        for partition in partitions {
            for batch in partition {
                let input_index = batch.schema().index_of("features").unwrap();
                let output_index = batch.schema().index_of("standard").unwrap();
                for row in 0..batch.num_rows() {
                    let input = super::arrow_row_to_ml_vector(batch.column(input_index), row).unwrap();
                    let actual = super::arrow_row_to_ml_vector(batch.column(output_index), row).unwrap();
                    assert_eq!(actual, expected_model.transform(&input).unwrap());
                    count += 1;
                }
            }
        }
        assert_eq!(count, 3);

    }

    #[tokio::test]
    async fn quantile_discretizer_fit_aggregates_numeric_values() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float64,
            true,
        )]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(0.0),
                Some(1.0),
                Some(2.0),
                Some(f64::NAN),
            ]))],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(3.0),
                Some(4.0),
                Some(5.0),
                None,
            ]))],
        )
        .unwrap();
        session
            .register_batches("quantile_training", schema, vec![vec![first], vec![second]])
            .unwrap();
        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT value FROM quantile_training".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let quantiles = distributed_quantile_splits(&session.sql, &query, "value", 3, 0.001)
            .await
            .unwrap()
            .expect("numeric input should use the Spark GK aggregate");
        assert_eq!(quantiles, [1.0, 3.0]);

        let params = [
            (
                "inputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("value".into()))).unwrap(),
            ),
            (
                "outputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("bucket".into()))).unwrap(),
            ),
            (
                "numBuckets".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Int32(Some(3))).unwrap(),
            ),
            (
                "relativeError".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Float64(Some(0.001))).unwrap(),
            ),
        ]
        .into_iter()
        .collect();
        let fit = proto::ml_command::Fit {
            estimator: Some(proto::MlOperator {
                name: "org.apache.spark.ml.feature.QuantileDiscretizer".into(),
                uid: "distributed_quantile_discretizer_test".into(),
                r#type: proto::ml_operator::OperatorType::Estimator as i32,
            }),
            params: Some(proto::MlParams { params }),
            dataset: Some(dataset),
        };
        let result = session.execute_ml_fit(&fit).await.unwrap();
        let Some(proto::ml_command_result::ResultType::OperatorInfo(info)) = result.result_type
        else {
            panic!("ML Fit should return the fitted model reference");
        };
        let Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(reference)) = info.r#type
        else {
            panic!("ML Fit should cache the QuantileDiscretizer model");
        };
        let models = session.ml_models.read().unwrap();
        let Some(FittedMlModel::QuantileDiscretizer(model)) = models.get(&reference.id) else {
            panic!("cached object should be a QuantileDiscretizer model");
        };
        assert_eq!(model.splits(), [f64::NEG_INFINITY, 1.0, 3.0, f64::INFINITY]);
    }

    #[tokio::test]
    async fn bucketizer_transform_keeps_partitioned_execution_and_invalid_semantics() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float64,
            true,
        )]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(0.0),
                Some(19.0),
                Some(20.0),
            ]))],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(39.0),
                Some(79.0),
                Some(99.0),
                None,
                Some(f64::NAN),
            ]))],
        )
        .unwrap();
        session
            .register_batches("bucketizer_input", schema, vec![vec![first], vec![second]])
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT value FROM bucketizer_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        let input_partition_count = query.collect_partitioned().await.unwrap().len();
        assert!(input_partition_count > 1);

        let keep = session
            .ml_transform_bucketizer(&query, Some(&bucketizer_test_params("keep")))
            .await
            .unwrap();
        let keep_partitions = keep.collect_partitioned().await.unwrap();
        assert!(keep_partitions.len() > 1);
        let mut keep_values = Vec::new();
        for partition in keep_partitions {
            for batch in partition {
                let buckets = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                keep_values.extend(buckets.iter());
            }
        }
        assert_eq!(
            keep_values,
            [
                Some(0.0),
                Some(1.0),
                Some(1.0),
                Some(2.0),
                Some(4.0),
                Some(4.0),
                None,
                Some(5.0),
            ]
        );

        let skip = session
            .ml_transform_bucketizer(&query, Some(&bucketizer_test_params("skip")))
            .await
            .unwrap();
        let skip_partitions = skip.collect_partitioned().await.unwrap();
        assert!(skip_partitions.len() > 1);
        let mut skip_values = Vec::new();
        for partition in skip_partitions {
            for batch in partition {
                let buckets = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                skip_values.extend(buckets.iter());
            }
        }
        assert_eq!(
            skip_values,
            [
                Some(0.0),
                Some(1.0),
                Some(1.0),
                Some(2.0),
                Some(4.0),
                Some(4.0)
            ]
        );

        let error = match session
            .ml_transform_bucketizer(&query, Some(&bucketizer_test_params("error")))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("handleInvalid=error should reject NaN input"),
        };
        assert!(error.to_string().contains("Bucketizer input contains NaN"));
    }

    #[tokio::test]
    async fn scalar_binarizer_transform_stays_partitioned_and_matches_spark_values() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float64,
            true,
        )]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(-1.0),
                Some(0.0),
                Some(0.5),
            ]))],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(0.5001),
                Some(1.0),
                Some(f64::NAN),
                None,
            ]))],
        )
        .unwrap();
        session
            .register_batches("binarizer_input", schema, vec![vec![first], vec![second]])
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT value FROM binarizer_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        let input_partitions = query.collect_partitioned().await.unwrap().len();
        assert!(input_partitions > 1);
        let params = proto::MlParams {
            params: std::collections::HashMap::from([
                (
                    "inputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("value".into())))
                        .unwrap(),
                ),
                (
                    "outputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("bucket".into())))
                        .unwrap(),
                ),
                (
                    "threshold".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Float64(Some(0.5))).unwrap(),
                ),
            ]),
        };
        let transformed = session
            .ml_transform_binarizer(&query, Some(&params))
            .unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert_eq!(partitions.len(), input_partitions);
        let mut output = Vec::new();
        for partition in partitions {
            for batch in partition {
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                output.extend(values.iter());
            }
        }
        assert_eq!(
            output,
            [
                Some(0.0),
                Some(0.0),
                Some(0.0),
                Some(1.0),
                Some(1.0),
                Some(0.0),
                Some(0.0),
            ]
        );
    }

    #[tokio::test]
    async fn tokenizer_transform_is_partitioned_and_matches_spark_whitespace() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("sentence", DataType::Utf8, true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(StringArray::from(vec![
                    Some("Spark  Rust\tEngine "),
                    Some(""),
                    Some("  leading"),
                ])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![4])),
                Arc::new(StringArray::from(vec![Some("A\u{00a0}B")])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "tokenizer_input",
                schema.clone(),
                vec![vec![first], vec![second]],
            )
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, sentence FROM tokenizer_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        let input_partitions = query.collect_partitioned().await.unwrap().len();
        assert!(input_partitions > 1);
        let params = proto::MlParams {
            params: std::collections::HashMap::from([
                (
                    "inputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("sentence".into())))
                        .unwrap(),
                ),
                (
                    "outputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("words".into())))
                        .unwrap(),
                ),
            ]),
        };
        let transformed = session
            .ml_transform_tokenizer(&query, Some(&params))
            .await
            .unwrap();
        let partitions = transformed.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut actual = std::collections::BTreeMap::new();
        for partition in partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let words = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let values = words.value(row);
                    let values = values.as_any().downcast_ref::<StringArray>().unwrap();
                    actual.insert(
                        ids.value(row),
                        values
                            .iter()
                            .map(|value| value.unwrap().to_string())
                            .collect::<Vec<_>>(),
                    );
                }
            }
        }
        assert_eq!(actual.get(&0).unwrap(), &["spark", "", "rust", "engine"]);
        assert_eq!(actual.get(&1).unwrap(), &[""]);
        assert_eq!(actual.get(&2).unwrap(), &["", "", "leading"]);
        assert_eq!(actual.get(&4).unwrap(), &["a\u{00a0}b"]);

        let null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        session
            .register_batches("tokenizer_null_input", schema, vec![vec![null_batch]])
            .unwrap();
        let null_relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, sentence FROM tokenizer_null_input".into(),
                ..Default::default()
            })),
        };
        let null_query = session.plan_relation(&null_relation).await.unwrap();
        let null_error = match session
            .ml_transform_tokenizer(&null_query, Some(&params))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("Spark Tokenizer should fail when the input is null"),
        };
        assert!(
            null_error
                .to_string()
                .contains("Tokenizer input column contains null")
        );
    }

    fn regex_tokenizer_test_params(
        pattern: Option<&str>,
        gaps: Option<bool>,
        min_token_length: Option<i32>,
        to_lowercase: Option<bool>,
    ) -> proto::MlParams {
        let mut params = std::collections::HashMap::from([
            (
                "inputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("sentence".into())))
                    .unwrap(),
            ),
            (
                "outputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("words".into()))).unwrap(),
            ),
        ]);
        if let Some(pattern) = pattern {
            params.insert(
                "pattern".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some(pattern.into()))).unwrap(),
            );
        }
        if let Some(gaps) = gaps {
            params.insert(
                "gaps".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Boolean(Some(gaps))).unwrap(),
            );
        }
        if let Some(min_token_length) = min_token_length {
            params.insert(
                "minTokenLength".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Int32(Some(min_token_length)))
                    .unwrap(),
            );
        }
        if let Some(to_lowercase) = to_lowercase {
            params.insert(
                "toLowercase".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Boolean(Some(to_lowercase))).unwrap(),
            );
        }
        proto::MlParams { params }
    }

    async fn collect_regex_tokenizer_rows(
        query: &super::NativeQuery,
    ) -> std::collections::BTreeMap<i32, Vec<String>> {
        let partitions = query.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut rows = std::collections::BTreeMap::new();
        for partition in partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let words = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let values = words.value(row);
                    let values = values.as_any().downcast_ref::<StringArray>().unwrap();
                    rows.insert(
                        ids.value(row),
                        values
                            .iter()
                            .map(|value| value.unwrap().to_string())
                            .collect(),
                    );
                }
            }
        }
        rows
    }

    fn string_array_connect_literal(values: &[&str]) -> proto::expression::Literal {
        proto::expression::Literal {
            data_type: None,
            literal_type: Some(proto::expression::literal::LiteralType::Array(
                proto::expression::literal::Array {
                    element_type: None,
                    elements: values
                        .iter()
                        .map(|value| proto::expression::Literal {
                            data_type: None,
                            literal_type: Some(proto::expression::literal::LiteralType::String(
                                (*value).to_string(),
                            )),
                        })
                        .collect(),
                },
            )),
        }
    }

    fn nullable_string_list_array(rows: &[Option<Vec<Option<&str>>>]) -> ListArray {
        let mut offsets = vec![0_i32];
        let mut flat: Vec<Option<String>> = Vec::new();
        let mut validity = Vec::with_capacity(rows.len());
        for row in rows {
            match row {
                None => validity.push(false),
                Some(tokens) => {
                    flat.extend(
                        tokens
                            .iter()
                            .map(|token| token.map(|token| token.to_string())),
                    );
                    validity.push(true);
                }
            }
            offsets.push(flat.len() as i32);
        }
        let values = Arc::new(StringArray::from(
            flat.iter()
                .map(|token| token.as_deref())
                .collect::<Vec<_>>(),
        ));
        let validity = BooleanBuffer::from(validity);
        let nulls = if validity.iter().all(|valid| valid) {
            None
        } else {
            Some(NullBuffer::new(validity))
        };
        ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            nulls,
        )
    }

    async fn collect_stop_words_rows(
        query: &super::NativeQuery,
        output_index: usize,
    ) -> std::collections::BTreeMap<i32, Vec<Option<String>>> {
        let partitions = query.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut rows = std::collections::BTreeMap::new();
        for partition in partitions {
            for batch in partition {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let output = batch
                    .column(output_index)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let tokens = output.value(row);
                    let tokens = tokens.as_any().downcast_ref::<StringArray>().unwrap();
                    rows.insert(
                        ids.value(row),
                        tokens
                            .iter()
                            .map(|token| token.map(str::to_owned))
                            .collect(),
                    );
                }
            }
        }
        rows
    }

    fn stop_words_scalar_test_params(
        stop_words: Option<&[&str]>,
        case_sensitive: Option<bool>,
        locale: Option<&str>,
    ) -> proto::MlParams {
        let mut params = std::collections::HashMap::from([
            (
                "inputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("words".into()))).unwrap(),
            ),
            (
                "outputCol".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some("filtered".into())))
                    .unwrap(),
            ),
        ]);
        if let Some(stop_words) = stop_words {
            params.insert(
                "stopWords".to_string(),
                string_array_connect_literal(stop_words),
            );
        }
        if let Some(case_sensitive) = case_sensitive {
            params.insert(
                "caseSensitive".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Boolean(Some(case_sensitive)))
                    .unwrap(),
            );
        }
        if let Some(locale) = locale {
            params.insert(
                "locale".to_string(),
                super::scalar_to_connect_literal(ScalarValue::Utf8(Some(locale.into()))).unwrap(),
            );
        }
        proto::MlParams { params }
    }

    #[tokio::test]
    async fn regex_tokenizer_transform_is_partitioned_and_matches_spark_modes() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("sentence", DataType::Utf8, true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(StringArray::from(vec![
                    Some("Spark  Rust\tEngine "),
                    Some("aa---b-c"),
                    Some("  leading  "),
                ])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    Some("A\u{00a0}B"),
                    Some("😀a"),
                    Some(""),
                ])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "regex_tokenizer_input",
                schema.clone(),
                vec![vec![first], vec![second]],
            )
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, sentence FROM regex_tokenizer_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        assert!(query.collect_partitioned().await.unwrap().len() > 1);

        let default = session
            .ml_transform_regex_tokenizer(
                &query,
                Some(&regex_tokenizer_test_params(None, None, None, None)),
            )
            .await
            .unwrap();
        let default_rows = collect_regex_tokenizer_rows(&default).await;
        assert_eq!(default_rows[&0], ["spark", "rust", "engine"]);
        assert_eq!(default_rows[&1], ["aa---b-c"]);
        assert_eq!(default_rows[&2], ["leading"]);
        assert_eq!(default_rows[&3], ["a\u{00a0}b"]);
        assert_eq!(default_rows[&4], ["😀a"]);
        assert!(default_rows[&5].is_empty());

        let gaps = session
            .ml_transform_regex_tokenizer(
                &query,
                Some(&regex_tokenizer_test_params(
                    Some("[-]+"),
                    Some(true),
                    Some(2),
                    None,
                )),
            )
            .await
            .unwrap();
        let gaps_rows = collect_regex_tokenizer_rows(&gaps).await;
        assert_eq!(gaps_rows[&0], ["spark  rust\tengine "]);
        assert_eq!(gaps_rows[&1], ["aa"]);
        assert_eq!(gaps_rows[&2], ["  leading  "]);
        assert_eq!(gaps_rows[&3], ["a\u{00a0}b"]);
        assert_eq!(gaps_rows[&4], ["😀a"]);
        assert!(gaps_rows[&5].is_empty());

        let matches = session
            .ml_transform_regex_tokenizer(
                &query,
                Some(&regex_tokenizer_test_params(
                    Some("[A-Za-z]+|😀"),
                    Some(false),
                    Some(2),
                    Some(false),
                )),
            )
            .await
            .unwrap();
        let matches_rows = collect_regex_tokenizer_rows(&matches).await;
        assert_eq!(matches_rows[&0], ["Spark", "Rust", "Engine"]);
        assert_eq!(matches_rows[&1], ["aa"]);
        assert_eq!(matches_rows[&2], ["leading"]);
        assert!(matches_rows[&3].is_empty());
        assert_eq!(matches_rows[&4], ["😀"]);
        assert!(matches_rows[&5].is_empty());

        let null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![6])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        session
            .register_batches("regex_tokenizer_null_input", schema, vec![vec![null_batch]])
            .unwrap();
        let null_relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, sentence FROM regex_tokenizer_null_input".into(),
                ..Default::default()
            })),
        };
        let null_query = session.plan_relation(&null_relation).await.unwrap();
        let null_error = match session
            .ml_transform_regex_tokenizer(
                &null_query,
                Some(&regex_tokenizer_test_params(None, None, None, None)),
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("Spark RegexTokenizer should fail when the input is null"),
        };
        assert!(
            null_error
                .to_string()
                .contains("RegexTokenizer input column contains null")
        );
    }

    #[tokio::test]
    async fn stop_words_remover_transform_is_partitioned_and_matches_spark() {
        let session = ConnectSession::new();
        let item = Arc::new(Field::new("item", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("words", DataType::List(item.clone()), true),
            Field::new("other_words", DataType::List(item), true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![Some("The"), Some("quick"), Some("and"), None]),
                    Some(vec![Some("I"), Some("İ"), Some("ı"), Some("i")]),
                ])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![Some("the"), Some("spare")]),
                    Some(vec![Some("on"), Some("field")]),
                ])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![]),
                    Some(vec![Some("Alpha"), Some("alpha"), Some("ALPHA")]),
                ])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![Some("a")]),
                    Some(vec![Some("and"), Some("green")]),
                ])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "stop_words_input",
                schema.clone(),
                vec![vec![first], vec![second]],
            )
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, words, other_words FROM stop_words_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        assert!(query.collect_partitioned().await.unwrap().len() > 1);

        let default = session
            .ml_transform_stop_words_remover(
                &query,
                Some(&stop_words_scalar_test_params(None, None, None)),
            )
            .await
            .unwrap();
        let default_rows = collect_stop_words_rows(&default, 3).await;
        assert_eq!(default_rows[&0], [Some("quick".into()), None]);
        assert_eq!(default_rows[&1], [Some("İ".into()), Some("ı".into())]);
        assert!(default_rows[&2].is_empty());
        assert_eq!(
            default_rows[&3],
            [
                Some("Alpha".into()),
                Some("alpha".into()),
                Some("ALPHA".into())
            ]
        );

        let case_sensitive = session
            .ml_transform_stop_words_remover(
                &query,
                Some(&stop_words_scalar_test_params(
                    Some(&["Alpha"]),
                    Some(true),
                    None,
                )),
            )
            .await
            .unwrap();
        let case_rows = collect_stop_words_rows(&case_sensitive, 3).await;
        assert_eq!(case_rows[&3], [Some("alpha".into()), Some("ALPHA".into())]);
        assert_eq!(
            case_rows[&0],
            [
                Some("The".into()),
                Some("quick".into()),
                Some("and".into()),
                None,
            ]
        );

        let turkish = session
            .ml_transform_stop_words_remover(
                &query,
                Some(&stop_words_scalar_test_params(
                    Some(&["i"]),
                    Some(false),
                    Some("tr"),
                )),
            )
            .await
            .unwrap();
        let turkish_rows = collect_stop_words_rows(&turkish, 3).await;
        assert_eq!(turkish_rows[&1], [Some("I".into()), Some("ı".into())]);

        let multi_params = proto::MlParams {
            params: std::collections::HashMap::from([
                (
                    "inputCols".to_string(),
                    string_array_connect_literal(&["words", "other_words"]),
                ),
                (
                    "outputCols".to_string(),
                    string_array_connect_literal(&["filtered_words", "filtered_other"]),
                ),
            ]),
        };
        let multi = session
            .ml_transform_stop_words_remover(&query, Some(&multi_params))
            .await
            .unwrap();
        let multi_words = collect_stop_words_rows(&multi, 3).await;
        let multi_other = collect_stop_words_rows(&multi, 4).await;
        assert_eq!(multi_words[&0], [Some("quick".into()), None]);
        assert_eq!(multi_other[&0], [Some("spare".into())]);
        assert_eq!(multi_other[&1], [Some("field".into())]);
        assert!(multi_words[&2].is_empty());
        assert_eq!(multi_other[&3], [Some("green".into())]);

        let null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![4])),
                Arc::new(nullable_string_list_array(&[None])),
                Arc::new(nullable_string_list_array(&[Some(vec![Some("field")])])),
            ],
        )
        .unwrap();
        session
            .register_batches("stop_words_null_array", schema, vec![vec![null_batch]])
            .unwrap();
        let null_relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, words, other_words FROM stop_words_null_array".into(),
                ..Default::default()
            })),
        };
        let null_query = session.plan_relation(&null_relation).await.unwrap();
        let null_error = match session
            .ml_transform_stop_words_remover(
                &null_query,
                Some(&stop_words_scalar_test_params(None, None, None)),
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("Spark StopWordsRemover should fail for a null array"),
        };
        assert!(null_error.to_string().contains("contains null arrays"));
    }

    #[tokio::test]
    async fn binarizer_multi_columns_reuse_inputs_and_validate_configuration() {
        use proto::expression::literal::LiteralType as L;
        let literal = |literal_type| proto::expression::Literal {
            literal_type: Some(literal_type),
            ..Default::default()
        };
        let strings = |values: Vec<&str>| {
            literal(L::Array(proto::expression::literal::Array {
                element_type: None,
                elements: values
                    .into_iter()
                    .map(|value| literal(L::String(value.into())))
                    .collect(),
            }))
        };
        let numbers = |values: Vec<f64>| {
            literal(L::Array(proto::expression::literal::Array {
                element_type: None,
                elements: values
                    .into_iter()
                    .map(|value| literal(L::Double(value)))
                    .collect(),
            }))
        };
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("v", super::vector_udt_field_type(), true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![Some(0.25)])),
                super::dense_vector_udt_array(&[vec![-1., 0., 0.5, 1.]]),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![None])),
                super::dense_vector_udt_array(&[vec![0.; 4]]),
            ],
        )
        .unwrap();
        session
            .register_batches("binarizer_multi", schema, vec![vec![first], vec![second]])
            .unwrap();
        let query = session
            .sql
            .sql("SELECT * FROM binarizer_multi")
            .await
            .unwrap();
        let params = proto::MlParams {
            params: [
                ("inputCols".into(), strings(vec!["x", "v", "x"])),
                ("outputCols".into(), strings(vec!["a", "b", "c"])),
                ("thresholds".into(), numbers(vec![-0.5, -0.5, 0.5])),
            ]
            .into_iter()
            .collect(),
        };
        let output = session
            .ml_transform_binarizer_multi(&query, Some(&params))
            .unwrap();
        let metadata = super::super::arrow_metadata_to_connect(
            output
                .arrow_schema()
                .field_with_name("a")
                .unwrap()
                .metadata(),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&metadata).unwrap(),
            serde_json::json!({"ml_attr":{"type":"binary"}})
        );
        let partitions = output.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut scalars = Vec::new();
        let mut vectors = Vec::new();
        for partition in partitions {
            for batch in partition {
                let schema = batch.schema();
                let a = batch
                    .column(schema.index_of("a").unwrap())
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let c = batch
                    .column(schema.index_of("c").unwrap())
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let index = schema.index_of("b").unwrap();
                for row in 0..batch.num_rows() {
                    scalars.push((a.value(row), c.value(row)));
                    vectors.push(
                        super::arrow_row_to_ml_vector(batch.column(index), row)
                            .unwrap()
                            .to_dense(),
                    );
                }
            }
        }
        assert_eq!(scalars, vec![(1., 0.), (0., 0.)]);
        assert_eq!(vectors, vec![vec![0., 1., 1., 1.], vec![1.; 4]]);
        let mut invalid = params.clone();
        invalid
            .params
            .insert("threshold".into(), literal(L::Double(0.)));
        assert!(
            session
                .ml_transform_binarizer_multi(&query, Some(&invalid))
                .is_err()
        );
        let mut invalid = params.clone();
        invalid
            .params
            .insert("outputCols".into(), strings(vec!["a", "a", "c"]));
        assert!(
            session
                .ml_transform_binarizer_multi(&query, Some(&invalid))
                .is_err()
        );
        let empty = proto::MlParams {
            params: [
                ("inputCols".into(), strings(vec![])),
                ("outputCols".into(), strings(vec![])),
            ]
            .into_iter()
            .collect(),
        };
        assert_eq!(
            session
                .ml_transform_binarizer_multi(&query, Some(&empty))
                .unwrap()
                .arrow_schema(),
            query.arrow_schema()
        );
    }

    #[tokio::test]
    async fn binarizer_vector_transform_keeps_partitions_and_implicit_zeros() {
        let session=ConnectSession::new();
        let schema=Arc::new(Schema::new(vec![Field::new("input",super::vector_udt_field_type(),true)]));
        let first=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![-1.0,0.0,0.5,1.0]])]).unwrap();
        let second=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![0.0;4]])]).unwrap();
        session.register_batches("binarizer_vectors",schema,vec![vec![first],vec![second]]).unwrap();
        let query=session.sql.sql("SELECT * FROM binarizer_vectors").await.unwrap();
        let params=proto::MlParams{params:[("threshold".into(),super::scalar_to_connect_literal(ScalarValue::Float64(Some(-0.5))).unwrap())].into_iter().collect()};
        let output=session.ml_transform_binarizer_vector(&query,Some(&params)).unwrap();
        let partitions=output.collect_partitioned().await.unwrap();assert!(partitions.len()>1);
        let mut values=Vec::new();for partition in partitions {for batch in partition {
            let index=batch.schema().index_of("output").unwrap();for row in 0..batch.num_rows(){values.push(super::arrow_row_to_ml_vector(batch.column(index),row).unwrap().to_dense());}
        }}
        assert_eq!(values,vec![vec![0.0,1.0,1.0,1.0],vec![1.0;4]]);
        let nan=proto::MlParams{params:[("threshold".into(),super::scalar_to_connect_literal(ScalarValue::Float64(Some(f64::NAN))).unwrap())].into_iter().collect()};
        assert!(session.ml_transform_binarizer_vector(&query,Some(&nan)).is_err());
    }

    #[tokio::test]
    async fn vector_slicer_resolves_names_and_keeps_partitioned_metadata() {
        use proto::expression::literal::LiteralType as L;
        let literal=|literal_type|proto::expression::Literal{literal_type:Some(literal_type),..Default::default()};
        let array=|elements|literal(L::Array(proto::expression::literal::Array{element_type:None,elements}));
        let metadata=serde_json::json!({"ml_attr":{"num_attrs":3,"attrs":{"numeric":[{"idx":0,"name":"a"},{"idx":1,"name":"b"},{"idx":2,"name":"c"}]}}}).to_string();
        let field=Field::new("features",super::vector_udt_field_type(),true).with_metadata(super::super::connect_metadata_to_arrow(Some(&metadata)).unwrap());
        let schema=Arc::new(Schema::new(vec![field]));
        let first=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![1.,2.,3.]])]).unwrap();
        let second=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![0.,4.,5.]])]).unwrap();
        let session=ConnectSession::new();
        session.register_batches("slicer_vectors",schema,vec![vec![first],vec![second]]).unwrap();
        let query=session.sql.sql("SELECT * FROM slicer_vectors").await.unwrap();
        let params=proto::MlParams{params:[("inputCol".into(),literal(L::String("features".into()))),("outputCol".into(),literal(L::String("scaled".into()))),("indices".into(),array(vec![literal(L::Integer(2))])),("names".into(),array(vec![literal(L::String("a".into()))]))].into_iter().collect()};
        let output=session.ml_transform_vector_slicer(&query,Some(&params)).unwrap();
        let schema=output.arrow_schema();
        let meta=super::super::arrow_metadata_to_connect(schema.field_with_name("scaled").unwrap().metadata()).unwrap();
        assert_eq!(serde_json::from_str::<serde_json::Value>(&meta).unwrap(),serde_json::json!({"ml_attr":{"num_attrs":2,"attrs":{"numeric":[{"idx":0,"name":"c"},{"idx":1,"name":"a"}]}}}));
        let partitions=output.collect_partitioned().await.unwrap();assert!(partitions.len()>1);
        let mut values=Vec::new();for partition in partitions {for batch in partition {
            let index=batch.schema().index_of("scaled").unwrap();for row in 0..batch.num_rows(){values.push(super::arrow_row_to_ml_vector(batch.column(index),row).unwrap().to_dense());}
        }}
        assert_eq!(values,vec![vec![3.,1.],vec![5.,0.]]);
        let mut invalid=params.clone();invalid.params.insert("names".into(),array(vec![literal(L::String("unknown".into()))]));
        assert!(session.ml_transform_vector_slicer(&query,Some(&invalid)).is_err());
    }

    #[tokio::test]
    async fn polynomial_transform_preserves_partitions_and_rejects_invalid_degree() {
        let session=ConnectSession::new();
        let schema=Arc::new(Schema::new(vec![Field::new("input",super::vector_udt_field_type(),true)]));
        let first=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![2.0,3.0]])]).unwrap();
        let second=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![0.0,0.0]])]).unwrap();
        session.register_batches("poly_vectors",schema,vec![vec![first],vec![second]]).unwrap();
        let query=session.sql.sql("SELECT * FROM poly_vectors").await.unwrap();
        let output=session.ml_transform_polynomial_expansion(&query,None).unwrap();
        let partitions=output.collect_partitioned().await.unwrap();
        assert!(partitions.len()>1);
        let mut values=Vec::new();
        for partition in partitions {for batch in partition {
            let index=batch.schema().index_of("output").unwrap();
            for row in 0..batch.num_rows() {values.push(super::arrow_row_to_ml_vector(batch.column(index),row).unwrap().to_dense());}
        }}
        assert_eq!(values,vec![vec![2.0,4.0,3.0,6.0,9.0],vec![0.0;5]]);
        for degree in [-1,0] {
            let params=proto::MlParams {params:[("degree".into(),super::scalar_to_connect_literal(ScalarValue::Int32(Some(degree))).unwrap())].into_iter().collect()};
            assert!(session.ml_transform_polynomial_expansion(&query,Some(&params)).is_err());
        }
    }

    #[tokio::test]
    async fn dct_transform_is_partitioned_and_matches_constant_vector() {
        let session=ConnectSession::new();
        let schema=Arc::new(Schema::new(vec![Field::new("input",super::vector_udt_field_type(),true)]));
        let first=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![1.0;4]])]).unwrap();
        let second=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![0.0;4]])]).unwrap();
        session.register_batches("dct_vectors",schema,vec![vec![first],vec![second]]).unwrap();
        let query=session.sql.sql("SELECT * FROM dct_vectors").await.unwrap();
        let output=session.ml_transform_dct(&query,None).unwrap();
        let partitions=output.collect_partitioned().await.unwrap();
        assert!(partitions.len()>1);
        let mut values=Vec::new();
        for partition in partitions {for batch in partition {
            let index=batch.schema().index_of("output").unwrap();
            for row in 0..batch.num_rows() {
                let vector=super::arrow_row_to_ml_vector(batch.column(index),row).unwrap();
                assert!(matches!(vector,engine_ml::MlVector::Dense(_)));
                values.push(vector.to_dense());
            }
        }}
        assert_eq!(values.len(),2);
        assert!((values[0][0]-2.0).abs()<1e-12);
        assert!(values[0][1..].iter().all(|value|value.abs()<1e-12));
        assert_eq!(values[1],vec![0.0;4]);
    }

    #[tokio::test]
    async fn elementwise_product_decodes_vector_param_and_runs_partitioned() {
        use proto::expression::literal::LiteralType as L;
        let literal = |literal_type| proto::expression::Literal { literal_type: Some(literal_type), ..Default::default() };
        let weights = literal(L::Struct(proto::expression::literal::Struct {
            struct_type: None,
            elements: vec![literal(L::Byte(0)), literal(L::Integer(2)),
                literal(L::Array(proto::expression::literal::Array { element_type: None,elements:vec![literal(L::Integer(1))] })),
                literal(L::Array(proto::expression::literal::Array { element_type: None,elements:vec![literal(L::Double(-2.0))] }))],
        }));
        let params = proto::MlParams { params: [("inputCol".into(),literal(L::String("features".into()))),("outputCol".into(),literal(L::String("scaled".into()))),("scalingVec".into(),weights)].into_iter().collect() };
        let model = super::param_ml_vector(Some(&params),"scalingVec").unwrap();
        assert!(matches!(model,engine_ml::MlVector::Sparse(_)));
        assert_eq!(model.to_dense(),vec![0.0,-2.0]);
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new("features",super::vector_udt_field_type(),true)]));
        let first=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![3.0,4.0]])]).unwrap();
        let second=RecordBatch::try_new(schema.clone(),vec![super::dense_vector_udt_array(&[vec![-3.0,0.0]])]).unwrap();
        session.register_batches("elementwise_vectors",schema,vec![vec![first],vec![second]]).unwrap();
        let query=session.sql.sql("SELECT * FROM elementwise_vectors").await.unwrap();
        let output=session.ml_transform_elementwise_product(&query,Some(&params)).unwrap();
        let partitions=output.collect_partitioned().await.unwrap();
        assert!(partitions.len()>1);
        let mut values=Vec::new();
        for partition in partitions { for batch in partition {
            let index=batch.schema().index_of("scaled").unwrap();
            for row in 0..batch.num_rows() {values.push(super::arrow_row_to_ml_vector(batch.column(index),row).unwrap().to_dense());}
        }}
        assert_eq!(values,vec![vec![0.0,-8.0],vec![-0.0,-0.0]]);
        let mut missing=params.clone(); missing.params.remove("scalingVec");
        assert!(session.ml_transform_elementwise_product(&query,Some(&missing)).is_err());
    }

    #[tokio::test]
    async fn normalizer_transform_is_partitioned_and_validates_p() {
        let session = ConnectSession::new();
        let schema = Arc::new(Schema::new(vec![Field::new("input", super::vector_udt_field_type(), true)]));
        let first = RecordBatch::try_new(schema.clone(), vec![super::dense_vector_udt_array(&[vec![3.0,4.0], vec![0.0,0.0]])]).unwrap();
        let second = RecordBatch::try_new(schema.clone(), vec![super::dense_vector_udt_array(&[vec![-3.0,4.0]])]).unwrap();
        session.register_batches("normalizer_vectors", schema, vec![vec![first],vec![second]]).unwrap();
        let query = session.sql.sql("SELECT * FROM normalizer_vectors").await.unwrap();
        let output = session.ml_transform_normalizer(&query, None).unwrap();
        let partitions = output.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut values = Vec::new();
        for partition in partitions {
            for batch in partition {
                let index = batch.schema().index_of("output").unwrap();
                for row in 0..batch.num_rows() { values.push(super::arrow_row_to_ml_vector(batch.column(index),row).unwrap().to_dense()); }
            }
        }
        assert_eq!(values,vec![vec![0.6,0.8],vec![0.0,0.0],vec![-0.6,0.8]]);
        let params = proto::MlParams { params: [("p".into(),super::scalar_to_connect_literal(ScalarValue::Float64(Some(0.5))).unwrap())].into_iter().collect() };
        assert!(session.ml_transform_normalizer(&query,Some(&params)).is_err());
    }

    #[tokio::test]
    async fn hashing_tf_transform_keeps_partitions_and_null_terms() {
        let session = ConnectSession::new();
        let item = Arc::new(Field::new("item", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![Field::new("words", DataType::List(item), true)]));
        let first = RecordBatch::try_new(schema.clone(), vec![Arc::new(nullable_string_list_array(&[Some(vec![Some("a"), Some("a"), None]), Some(vec![])]))]).unwrap();
        let second = RecordBatch::try_new(schema.clone(), vec![Arc::new(nullable_string_list_array(&[Some(vec![Some("rust"), Some("é")])]))]).unwrap();
        session.register_batches("hashing_words", schema, vec![vec![first], vec![second]]).unwrap();
        let query = session.sql.sql("SELECT * FROM hashing_words").await.unwrap();
        let params = proto::MlParams { params: [
            ("numFeatures".to_string(), super::scalar_to_connect_literal(ScalarValue::Int32(Some(1))).unwrap())
        ].into_iter().collect() };
        let output = session.ml_transform_hashing_tf(&query, Some(&params)).unwrap();
        let partitions = output.collect_partitioned().await.unwrap();
        assert!(partitions.len() > 1);
        let mut actual = Vec::new();
        for partition in partitions {
            for batch in partition {
                let output_index = batch.schema().index_of("featuresTF").unwrap();
                for row in 0..batch.num_rows() {
                    actual.push(super::arrow_row_to_ml_vector(batch.column(output_index), row).unwrap().to_dense());
                }
            }
        }
        assert_eq!(actual, vec![vec![3.0], vec![0.0], vec![2.0]]);
    }

    #[tokio::test]
    async fn ngram_transform_is_partitioned_and_matches_spark_windows() {
        let session = ConnectSession::new();
        let item = Arc::new(Field::new("item", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("words", DataType::List(item.clone()), true),
        ]));
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![Some("Spark"), Some("Rust"), Some("Engine")]),
                    Some(vec![Some("only")]),
                    Some(vec![]),
                ])),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(nullable_string_list_array(&[
                    Some(vec![Some("x"), None, Some("y"), Some("z")]),
                    Some(vec![Some("😀"), Some("a"), Some("b")]),
                ])),
            ],
        )
        .unwrap();
        session
            .register_batches(
                "ngram_input",
                schema.clone(),
                vec![vec![first], vec![second]],
            )
            .unwrap();
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, words FROM ngram_input".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&relation).await.unwrap();
        assert!(query.collect_partitioned().await.unwrap().len() > 1);
        let params = |n: Option<i32>| {
            let mut values = std::collections::HashMap::from([
                (
                    "inputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("words".into())))
                        .unwrap(),
                ),
                (
                    "outputCol".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Utf8(Some("ngrams".into())))
                        .unwrap(),
                ),
            ]);
            if let Some(n) = n {
                values.insert(
                    "n".to_string(),
                    super::scalar_to_connect_literal(ScalarValue::Int32(Some(n))).unwrap(),
                );
            }
            proto::MlParams { params: values }
        };

        let default = session
            .ml_transform_ngram(&query, Some(&params(None)))
            .await
            .unwrap();
        let default_rows = collect_stop_words_rows(&default, 2).await;
        assert_eq!(
            default_rows[&0],
            [Some("Spark Rust".into()), Some("Rust Engine".into())]
        );
        assert!(default_rows[&1].is_empty());
        assert!(default_rows[&2].is_empty());
        assert_eq!(
            default_rows[&3],
            [
                Some("x null".into()),
                Some("null y".into()),
                Some("y z".into())
            ]
        );
        assert_eq!(default_rows[&4], [Some("😀 a".into()), Some("a b".into())]);

        let unigram = session
            .ml_transform_ngram(&query, Some(&params(Some(1))))
            .await
            .unwrap();
        let unigram_rows = collect_stop_words_rows(&unigram, 2).await;
        assert_eq!(
            unigram_rows[&3],
            [
                Some("x".into()),
                Some("null".into()),
                Some("y".into()),
                Some("z".into()),
            ]
        );

        let trigram = session
            .ml_transform_ngram(&query, Some(&params(Some(3))))
            .await
            .unwrap();
        let trigram_rows = collect_stop_words_rows(&trigram, 2).await;
        assert_eq!(
            trigram_rows[&3],
            [Some("x null y".into()), Some("null y z".into())]
        );

        let zero = session
            .ml_transform_ngram(&query, Some(&params(Some(0))))
            .await
            .unwrap();
        let zero_error = match zero.collect_partitioned().await {
            Err(error) => error,
            Ok(_) => panic!("Spark NGram must fail when n is zero"),
        };
        assert!(zero_error.to_string().contains("at least 1"));

        let null_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![5])),
                Arc::new(nullable_string_list_array(&[None])),
            ],
        )
        .unwrap();
        session
            .register_batches("ngram_null_array", schema, vec![vec![null_batch]])
            .unwrap();
        let null_relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT id, words FROM ngram_null_array".into(),
                ..Default::default()
            })),
        };
        let null_query = session.plan_relation(&null_relation).await.unwrap();
        let null_error = match session
            .ml_transform_ngram(&null_query, Some(&params(None)))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("Spark NGram should fail for a null input array"),
        };
        assert!(null_error.to_string().contains("contains null arrays"));
    }

    #[tokio::test]
    async fn count_vectorizer_distributed_statistics_reject_null_tokens() {
        let session = ConnectSession::new();
        let element = Arc::new(Field::new("element", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "words",
            DataType::List(element.clone()),
            false,
        )]));
        let array = ListArray::new(
            element,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
            Arc::new(StringArray::from(vec![Some("spark"), None])),
            None,
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
        session
            .register_batches("training_words_with_null_token", schema, vec![vec![batch]])
            .unwrap();
        let dataset = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                query: "SELECT words FROM training_words_with_null_token".into(),
                ..Default::default()
            })),
        };
        let query = session.plan_relation(&dataset).await.unwrap();
        let error = super::distributed_count_vectorizer_statistics(&session.sql, &query, "words")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("null token"));
    }

    #[test]
    fn count_vectorizer_document_extraction_rejects_null_arrays() {
        let element = Arc::new(Field::new("element", DataType::Utf8, true));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "words",
            DataType::List(element.clone()),
            true,
        )]));
        let array = ListArray::new(
            element,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1, 1])),
            Arc::new(StringArray::from(vec![Some("spark")])),
            Some(datafusion::arrow::buffer::NullBuffer::new(
                datafusion::arrow::buffer::BooleanBuffer::from(vec![true, false]),
            )),
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
        let error =
            super::extract_count_vectorizer_documents(&schema, &[batch], "words").unwrap_err();
        assert!(error.to_string().contains("null document array"));
    }

    #[test]
    fn count_vectorizer_model_fetch_returns_vocabulary() {
        let session = ConnectSession::new();
        session.ml_models.write().unwrap().insert(
            "count_vectorizer_fetch_test".into(),
            FittedMlModel::CountVectorizer(
                CountVectorizerModel::new(vec![
                    "common".into(),
                    "dominant".into(),
                    "second".into(),
                ])
                .unwrap(),
            ),
        );

        let result = session
            .ml_fetch(&proto::Fetch {
                obj_ref: Some(proto::ObjectRef {
                    id: "count_vectorizer_fetch_test".into(),
                }),
                methods: vec![proto::fetch::Method {
                    method: "vocabulary".into(),
                    args: Vec::new(),
                }],
            })
            .unwrap();
        let Some(proto::ml_command_result::ResultType::Param(value)) = result.result_type else {
            panic!("vocabulary fetch should return a literal parameter");
        };
        let Some(proto::expression::literal::LiteralType::Array(array)) = value.literal_type else {
            panic!("vocabulary fetch should return an array literal");
        };
        assert_eq!(
            array
                .elements
                .into_iter()
                .map(|value| match value.literal_type {
                    Some(proto::expression::literal::LiteralType::String(value)) => value,
                    other => panic!("vocabulary elements should be strings, got {other:?}"),
                })
                .collect::<Vec<_>>(),
            ["common", "dominant", "second"]
        );
    }

    #[test]
    fn string_indexer_model_fetch_returns_labels_as_array() {
        let session = ConnectSession::new();
        let model = super::StringIndexer::new("input", "indexed")
            .unwrap()
            .fit(&[Some("b".into()), Some("a".into()), Some("a".into())]);
        session.ml_models.write().unwrap().insert(
            "string_indexer_fetch_test".into(),
            FittedMlModel::StringIndexer(model),
        );

        let result = session
            .ml_fetch(&proto::Fetch {
                obj_ref: Some(proto::ObjectRef {
                    id: "string_indexer_fetch_test".into(),
                }),
                methods: vec![proto::fetch::Method {
                    method: "labels".into(),
                    args: Vec::new(),
                }],
            })
            .unwrap();
        let Some(proto::ml_command_result::ResultType::Param(value)) = result.result_type else {
            panic!("labels fetch should return a literal parameter");
        };
        let Some(proto::expression::literal::LiteralType::Array(array)) = value.literal_type else {
            panic!("labels fetch should return an array literal");
        };
        let labels = array
            .elements
            .into_iter()
            .map(|value| match value.literal_type {
                Some(proto::expression::literal::LiteralType::String(value)) => value,
                other => panic!("label elements should be strings, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(labels, ["a", "b"]);
    }

    #[test]
    fn quantile_discretizer_fetch_returns_splits_as_double_array() {
        let session = ConnectSession::new();
        let model = super::QuantileDiscretizer::new()
            .with_num_buckets(5)
            .unwrap()
            .fit_from_quantiles(&[19.0, 39.0, 59.0, 79.0])
            .unwrap();
        session.ml_models.write().unwrap().insert(
            "quantile_discretizer_fetch_test".into(),
            FittedMlModel::QuantileDiscretizer(model),
        );

        let result = session
            .ml_fetch(&proto::Fetch {
                obj_ref: Some(proto::ObjectRef {
                    id: "quantile_discretizer_fetch_test".into(),
                }),
                methods: vec![proto::fetch::Method {
                    method: "getSplits".into(),
                    args: Vec::new(),
                }],
            })
            .unwrap();
        let Some(proto::ml_command_result::ResultType::Param(value)) = result.result_type else {
            panic!("getSplits fetch should return a literal parameter");
        };
        let Some(proto::expression::literal::LiteralType::Array(array)) = value.literal_type else {
            panic!("getSplits fetch should return an array literal");
        };
        let splits = array
            .elements
            .into_iter()
            .map(|value| match value.literal_type {
                Some(proto::expression::literal::LiteralType::Double(value)) => value,
                other => panic!("split elements should be doubles, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            splits,
            [f64::NEG_INFINITY, 19.0, 39.0, 59.0, 79.0, f64::INFINITY]
        );
    }

    #[test]
    fn double_list_parameter_accepts_connect_array_literals() {
        let params = proto::MlParams {
            params: std::collections::HashMap::from([(
                "splits".to_string(),
                proto::expression::Literal {
                    data_type: None,
                    literal_type: Some(proto::expression::literal::LiteralType::Array(
                        proto::expression::literal::Array {
                            element_type: None,
                            elements: [f64::NEG_INFINITY, 1.0, f64::INFINITY]
                                .into_iter()
                                .map(|value| proto::expression::Literal {
                                    data_type: None,
                                    literal_type: Some(
                                        proto::expression::literal::LiteralType::Double(value),
                                    ),
                                })
                                .collect(),
                        },
                    )),
                },
            )]),
        };
        assert_eq!(
            super::param_double_list(Some(&params), "splits"),
            Some(vec![f64::NEG_INFINITY, 1.0, f64::INFINITY])
        );
    }

    #[test]
    fn optional_double_extraction_preserves_nullable_float_values() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                Some(1.5),
                None,
                Some(f64::NAN),
            ]))],
        )
        .unwrap();
        let values = super::extract_optional_doubles(&schema, &[batch], "value").unwrap();
        assert_eq!(values[0], Some(1.5));
        assert_eq!(values[1], None);
        assert!(values[2].unwrap().is_nan());
    }

    #[test]
    fn string_list_extraction_rejects_null_tokens() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "words",
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
            false,
        )]));
        let array = ListArray::new(
            Arc::new(Field::new("element", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2])),
            Arc::new(StringArray::from(vec![Some("spark"), None])),
            None,
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
        let error = super::extract_string_list_col(&schema, &[batch], "words").unwrap_err();
        assert!(error.to_string().contains("null token"));
    }
}

const ML_CONNECT_HELPER_ID: &str = "______ML_CONNECT_HELPER______";

/// One-row-per-entry dense VectorUDT column from owned rows.
fn vector_column(rows: Vec<Vec<f64>>) -> ArrayRef {
    dense_vector_udt_array(&rows)
}

/// DenseMatrix (column-major) MatrixUDT storage column.
fn dense_matrix_udt_array(matrices: &[Vec<Vec<f64>>]) -> ArrayRef {
    use datafusion::arrow::array::{BooleanArray, new_null_array};
    use datafusion::arrow::datatypes::Float64Type;
    let n = matrices.len();
    let list_i32 = ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Int32, false)));
    let rows = Int32Array::from(matrices.iter().map(|m| m.len() as i32).collect::<Vec<_>>());
    let cols = Int32Array::from(
        matrices.iter().map(|m| m.first().map_or(0, Vec::len) as i32).collect::<Vec<_>>(),
    );
    let values = ListArray::from_iter_primitive::<Float64Type, _, _>(matrices.iter().map(|m| {
        let num_cols = m.first().map_or(0, Vec::len);
        Some(
            (0..num_cols)
                .flat_map(|c| m.iter().map(move |row| Some(row.get(c).copied().unwrap_or(0.0))))
                .collect::<Vec<_>>(),
        )
    }));
    let columns: Vec<(Arc<Field>, ArrayRef)> = vec![
        (Arc::new(Field::new("type", ArrowDataType::Int8, false)), Arc::new(Int8Array::from(vec![1_i8; n]))),
        (Arc::new(Field::new("numRows", ArrowDataType::Int32, false)), Arc::new(rows)),
        (Arc::new(Field::new("numCols", ArrowDataType::Int32, false)), Arc::new(cols)),
        (Arc::new(Field::new("colPtrs", list_i32.clone(), true)), new_null_array(&list_i32, n)),
        (Arc::new(Field::new("rowIndices", list_i32.clone(), true)), new_null_array(&list_i32, n)),
        (Arc::new(Field::new("values", values.data_type().clone(), true)), Arc::new(values)),
        (Arc::new(Field::new("isTransposed", ArrowDataType::Boolean, false)), Arc::new(BooleanArray::from(vec![false; n]))),
    ];
    Arc::new(StructArray::from(columns))
}

fn ml_err(message: impl std::fmt::Display) -> ConnectError {
    sql_exec_err(message.to_string())
}

impl ConnectSession {
    /// `MlRelation.Fetch`: model attributes and helper functions that return
    /// a DataFrame (Word2Vec.getVectors, ALS.recommendForAllUsers,
    /// Correlation.corr, ChiSquareTest.test, KS test, PIC.assignClusters,
    /// PrefixSpan.findFrequentSequentialPatterns).
    /// DataFrame attributes of a summary (`roc`, `pr`, `*ByThreshold`,
    /// `predictions`, `residuals`, `cluster`). A lost training summary is
    /// rebuilt from the dataset the client sends with the relation.
    async fn ml_summary_relation(
        &self,
        fetch: &proto::Fetch,
        summary_dataset: Option<&proto::Relation>,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        let Some(reference) = fetch.obj_ref.as_ref() else { return Ok(None) };
        let Some(method) = fetch.methods.last() else { return Ok(None) };
        let key = match fetch.methods.as_slice() {
            [first, _] if first.method == "summary" => format!("{}.summary", reference.id),
            [_] => reference.id.clone(),
            _ => return Ok(None),
        };
        let lookup = |key: &str| -> Result<Option<MlSummaryData>, ConnectError> {
            Ok(self
                .ml_summaries
                .read()
                .map_err(|_| ConnectError::UnsupportedPlan("ML summary registry lock is poisoned".into()))?
                .get(key)
                .cloned())
        };
        let mut summary = lookup(&key)?;
        if summary.is_none() && key.ends_with(".summary") {
            if let Some(dataset) = summary_dataset {
                let create = proto::ml_command::CreateSummary {
                    model_ref: Some(reference.clone()),
                    dataset: Some(dataset.clone()),
                };
                self.ml_summary_for(&create, true).await?;
                summary = lookup(&key)?;
            }
        }
        let Some(summary) = summary else { return Ok(None) };
        let pairs = |names: [&str; 2], rows: Vec<(f64, f64)>| -> Result<NativeQuery, ConnectError> {
            let schema = Arc::new(Schema::new(vec![
                Field::new(names[0], ArrowDataType::Float64, false),
                Field::new(names[1], ArrowDataType::Float64, false),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(datafusion::arrow::array::Float64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                    Arc::new(datafusion::arrow::array::Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                ],
            )?;
            self.sql.read_batches(schema, vec![vec![batch]]).map_err(ConnectError::Sql)
        };
        let curves = || {
            summary
                .curves
                .clone()
                .ok_or_else(|| ml_err(format!("{} needs a binary classification summary", method.method)))
        };
        let single = |name: &str, column: ArrayRef| -> Result<NativeQuery, ConnectError> {
            let schema = Arc::new(Schema::new(vec![Field::new(name, column.data_type().clone(), false)]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
            self.sql.read_batches(schema, vec![vec![batch]]).map_err(ConnectError::Sql)
        };
        let query = match method.method.as_str() {
            "roc" => pairs(["FPR", "TPR"], curves()?.roc)?,
            "pr" => pairs(["recall", "precision"], curves()?.pr)?,
            "precisionByThreshold" => {
                pairs(["threshold", "precision"], curves()?.by_threshold.iter().map(|t| (t.0, t.1)).collect())?
            }
            "recallByThreshold" => {
                pairs(["threshold", "recall"], curves()?.by_threshold.iter().map(|t| (t.0, t.2)).collect())?
            }
            "fMeasureByThreshold" => pairs(
                ["threshold", "F-Measure"],
                curves()?
                    .by_threshold
                    .iter()
                    .map(|t| (t.0, if t.1 + t.2 > 0.0 { 2.0 * t.1 * t.2 / (t.1 + t.2) } else { 0.0 }))
                    .collect(),
            )?,
            "residuals" if !summary.residuals.is_empty() => single(
                "residuals",
                Arc::new(datafusion::arrow::array::Float64Array::from(summary.residuals.clone())),
            )?,
            "cluster" if summary.k > 0 => {
                single("prediction", Arc::new(Int32Array::from(summary.cluster.clone())))?
            }
            "predictions" => {
                let (schema, batches) = summary
                    .dataset
                    .clone()
                    .ok_or_else(|| ml_err("summary has no dataset"))?;
                let input = self.sql.read_batches(schema, vec![batches]).map_err(ConnectError::Sql)?;
                let operator = proto::ml_relation::transform::Operator::ObjRef(proto::ObjectRef {
                    id: summary.model_id.clone(),
                });
                self.ml_transform_planned(input, None, &operator).await?
            }
            _ => return Ok(None),
        };
        Ok(Some(query))
    }

    pub(crate) async fn ml_fetch_relation(
        &self,
        fetch: &proto::Fetch,
        summary_dataset: Option<&proto::Relation>,
    ) -> Result<NativeQuery, ConnectError> {
        use proto::fetch::method::args::ArgsType;
        let reference = fetch
            .obj_ref
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Fetch has no object reference".into()))?;
        let method = fetch
            .methods
            .last()
            .ok_or_else(|| ConnectError::UnsupportedPlan("ML Fetch has no method".into()))?;
        let args = &method.args;
        let scalar = |i: usize| -> Result<ScalarValue, ConnectError> {
            match args.get(i).and_then(|a| a.args_type.as_ref()) {
                Some(ArgsType::Param(literal)) => connect_literal_scalar(literal),
                _ => Err(ml_err(format!("{} argument {i} must be a value", method.method))),
            }
        };
        let text = |i: usize| -> Result<String, ConnectError> {
            match scalar(i)? {
                ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => Ok(v),
                other => Err(ml_err(format!("{} argument {i} must be a string, got {other}", method.method))),
            }
        };
        let number = |i: usize| -> Result<f64, ConnectError> {
            match scalar(i)? {
                ScalarValue::Float64(Some(v)) => Ok(v),
                ScalarValue::Float32(Some(v)) => Ok(f64::from(v)),
                ScalarValue::Int32(Some(v)) => Ok(f64::from(v)),
                ScalarValue::Int64(Some(v)) => Ok(v as f64),
                other => Err(ml_err(format!("{} argument {i} must be numeric, got {other}", method.method))),
            }
        };
        let dataset = |i: usize| -> Result<&proto::Relation, ConnectError> {
            match args.get(i).and_then(|a| a.args_type.as_ref()) {
                Some(ArgsType::Input(relation)) => Ok(relation),
                _ => Err(ml_err(format!("{} argument {i} must be a DataFrame", method.method))),
            }
        };
        let batch = |fields: Vec<Field>, columns: Vec<ArrayRef>| -> Result<NativeQuery, ConnectError> {
            let schema = Arc::new(Schema::new(fields));
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
            self.sql.read_batches(schema, vec![vec![batch]]).map_err(ConnectError::Sql)
        };
        if reference.id == ML_CONNECT_HELPER_ID {
            let query = self.plan_relation(dataset(0)?).await?;
            let schema = query.arrow_schema();
            let batches = query.collect().await.map_err(ConnectError::Sql)?;
            return match method.method.as_str() {
                "correlation" => {
                    let column = text(1)?;
                    let name = text(2).unwrap_or_else(|_| "pearson".into());
                    let method = match name.as_str() {
                        "pearson" => engine_ml::CorrelationMethod::Pearson,
                        "spearman" => engine_ml::CorrelationMethod::Spearman,
                        other => return Err(ml_err(format!("Cannot find a correlation method {other}. Only pearson and spearman are supported."))),
                    };
                    let vectors = extract_features(&schema, &batches, &column)?;
                    let matrix = engine_ml::Statistics::corr(&vectors, method).map_err(ml_err)?;
                    let column_array = dense_matrix_udt_array(&[matrix]);
                    batch(
                        vec![Field::new(format!("{name}({column})"), column_array.data_type().clone(), true)],
                        vec![column_array],
                    )
                }
                "chiSquareTest" => {
                    let vectors = extract_features(&schema, &batches, &text(1)?)?;
                    let labels = extract_labels(&schema, &batches, &text(2)?)?;
                    let flatten = matches!(scalar(3), Ok(ScalarValue::Boolean(Some(true))));
                    let result = engine_ml::Statistics::chi_square_test(&vectors, &labels).map_err(ml_err)?;
                    if flatten {
                        let n = result.p_values.len();
                        batch(
                            vec![
                                Field::new("featureIndex", ArrowDataType::Int32, false),
                                Field::new("pValue", ArrowDataType::Float64, false),
                                Field::new("degreesOfFreedom", ArrowDataType::Int32, false),
                                Field::new("statistic", ArrowDataType::Float64, false),
                            ],
                            vec![
                                Arc::new(Int32Array::from((0..n as i32).collect::<Vec<_>>())),
                                Arc::new(Float64Array::from(result.p_values.clone())),
                                Arc::new(Int32Array::from(result.degrees_of_freedom.iter().map(|d| *d as i32).collect::<Vec<_>>())),
                                Arc::new(Float64Array::from(result.statistics.clone())),
                            ],
                        )
                    } else {
                        let p_values = vector_column(vec![result.p_values.clone()]);
                        let statistics = vector_column(vec![result.statistics.clone()]);
                        let dof = ListArray::from_iter_primitive::<datafusion::arrow::datatypes::Int32Type, _, _>(
                            [Some(result.degrees_of_freedom.iter().map(|d| Some(*d as i32)).collect::<Vec<_>>())],
                        );
                        batch(
                            vec![
                                Field::new("pValues", p_values.data_type().clone(), true),
                                Field::new("degreesOfFreedom", dof.data_type().clone(), true),
                                Field::new("statistics", statistics.data_type().clone(), true),
                            ],
                            vec![p_values, Arc::new(dof), statistics],
                        )
                    }
                }
                "kolmogorovSmirnovTest" => {
                    let samples = extract_labels(&schema, &batches, &text(1)?)?;
                    let dist = text(2)?;
                    let params: Vec<f64> = match scalar(3) {
                        Ok(ScalarValue::List(list)) => {
                            let values = list.value(0);
                            (0..values.len())
                                .map(|i| match ScalarValue::try_from_array(&values, i) {
                                    Ok(ScalarValue::Float64(Some(v))) => v,
                                    _ => f64::NAN,
                                })
                                .collect()
                        }
                        _ => Vec::new(),
                    };
                    let distribution = match dist.as_str() {
                        "norm" => engine_ml::KsDistribution::Normal {
                            mean: params.first().copied().unwrap_or(0.0),
                            sigma: params.get(1).copied().unwrap_or(1.0),
                        },
                        other => {
                            return Err(ml_err(format!(
                                "{other} not currently supported, only distributions: norm"
                            )));
                        }
                    };
                    let result = engine_ml::Statistics::kolmogorov_smirnov_test(&samples, distribution)
                        .map_err(ml_err)?;
                    batch(
                        vec![
                            Field::new("pValue", ArrowDataType::Float64, false),
                            Field::new("statistic", ArrowDataType::Float64, false),
                        ],
                        vec![
                            Arc::new(Float64Array::from(vec![result.p_value])),
                            Arc::new(Float64Array::from(vec![result.statistic])),
                        ],
                    )
                }
                "powerIterationClusteringAssignClusters" => {
                    let mut params = std::collections::HashMap::new();
                    for (i, key) in [(1, "k"), (2, "maxIter"), (3, "initMode"), (4, "srcCol"), (5, "dstCol"), (6, "weightCol")] {
                        if let Some(ArgsType::Param(literal)) = args.get(i).and_then(|a| a.args_type.as_ref()) {
                            let empty = matches!(connect_literal_scalar(literal), Ok(ScalarValue::Utf8(Some(ref v))) if v.is_empty());
                            if !empty {
                                params.insert(key.to_string(), literal.clone());
                            }
                        }
                    }
                    let params = proto::MlParams { params };
                    let edges = extract_pic_edges(&schema, &batches, Some(&params))?;
                    let mut est = PowerIterationClustering::new();
                    if let Some(k) = param_usize(Some(&params), "k") {
                        est = est.with_k(k).map_err(ml_err)?;
                    }
                    if let Some(max_iter) = param_usize(Some(&params), "maxIter") {
                        est = est.with_max_iter(max_iter);
                    }
                    if param_string(Some(&params), "initMode").as_deref() == Some("degree") {
                        est = est.with_init_mode(PicInitMode::Degree);
                    }
                    let assignment = est.assign_clusters(&edges).map_err(ml_err)?;
                    batch(
                        vec![
                            Field::new("id", ArrowDataType::Int64, false),
                            Field::new("cluster", ArrowDataType::Int32, false),
                        ],
                        vec![
                            Arc::new(datafusion::arrow::array::Int64Array::from(assignment.keys().copied().collect::<Vec<_>>())),
                            Arc::new(Int32Array::from(assignment.values().map(|c| *c as i32).collect::<Vec<_>>())),
                        ],
                    )
                }
                "prefixSpanFindFrequentSequentialPatterns" => {
                    let column = text(4).unwrap_or_else(|_| "sequence".into());
                    let index = schema.index_of(&column)?;
                    let item_type = match schema.field(index).data_type() {
                        ArrowDataType::List(outer) => match outer.data_type() {
                            ArrowDataType::List(inner) => inner.data_type().clone(),
                            _ => return Err(ml_err(format!("PrefixSpan column {column} must be array<array<T>>"))),
                        },
                        _ => return Err(ml_err(format!("PrefixSpan column {column} must be array<array<T>>"))),
                    };
                    // Items mined as text, numbers as fixed-width keys so their order holds.
                    let numeric = item_type.is_integer();
                    let mut input: Vec<Vec<Vec<String>>> = Vec::new();
                    for batch in &batches {
                        for row in 0..batch.num_rows() {
                            let sequence = ScalarValue::try_from_array(batch.column(index), row)?;
                            let mut itemsets = Vec::new();
                            if let ScalarValue::List(outer) = sequence {
                                let outer = outer.value(0);
                                for i in 0..outer.len() {
                                    let inner = ScalarValue::try_from_array(&outer, i)?;
                                    let mut items = Vec::new();
                                    if let ScalarValue::List(inner) = inner {
                                        let values = datafusion::arrow::compute::cast(&inner.value(0), &if numeric { ArrowDataType::Int64 } else { ArrowDataType::Utf8 })?;
                                        for j in 0..values.len() {
                                            if numeric {
                                                let v = values.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().map(|a| a.value(j)).unwrap_or(0);
                                                items.push(format!("{:020}", (v as i128 + i64::MAX as i128 + 1)));
                                            } else {
                                                items.push(values.as_any().downcast_ref::<StringArray>().map(|a| a.value(j).to_owned()).unwrap_or_default());
                                            }
                                        }
                                    }
                                    itemsets.push(items);
                                }
                            }
                            input.push(itemsets);
                        }
                    }
                    let mut miner = engine_ml::PrefixSpan::new();
                    if let Ok(v) = number(1) {
                        miner = miner.with_min_support(v).map_err(ml_err)?;
                    }
                    if let Ok(v) = number(2) {
                        miner = miner.with_max_pattern_length(v as usize).map_err(ml_err)?;
                    }
                    if let Ok(v) = number(3) {
                        miner = miner.with_max_local_proj_db_size(v as u64).map_err(ml_err)?;
                    }
                    let model = miner.run(&input).map_err(ml_err)?;
                    let decode = |item: &String| -> ScalarValue {
                        if numeric {
                            let v = item.parse::<i128>().unwrap_or(0) - i64::MAX as i128 - 1;
                            ScalarValue::Int64(Some(v as i64))
                        } else {
                            ScalarValue::Utf8(Some(item.clone()))
                        }
                    };
                    let mut sequences = Vec::new();
                    let mut freqs = Vec::new();
                    for found in model.freq_sequences() {
                        let itemsets = found
                            .sequence
                            .iter()
                            .map(|set| {
                                let items = set.iter().map(decode).collect::<Vec<_>>();
                                let array = ScalarValue::iter_to_array(items)?;
                                let array = datafusion::arrow::compute::cast(&array, &item_type)?;
                                Ok(ScalarValue::List(Arc::new(datafusion::arrow::array::ListArray::new(
                                    Arc::new(Field::new("element", item_type.clone(), true)),
                                    datafusion::arrow::buffer::OffsetBuffer::from_lengths([array.len()]),
                                    array,
                                    None,
                                ))))
                            })
                            .collect::<Result<Vec<_>, ConnectError>>()?;
                        let inner_type = ArrowDataType::List(Arc::new(Field::new("element", item_type.clone(), true)));
                        let array = if itemsets.is_empty() {
                            new_empty_array(&inner_type)
                        } else {
                            ScalarValue::iter_to_array(itemsets)?
                        };
                        sequences.push(ScalarValue::List(Arc::new(ListArray::new(
                            Arc::new(Field::new("element", inner_type, true)),
                            datafusion::arrow::buffer::OffsetBuffer::from_lengths([array.len()]),
                            array,
                            None,
                        ))));
                        freqs.push(found.frequency as i64);
                    }
                    let sequence_type = ArrowDataType::List(Arc::new(Field::new(
                        "element",
                        ArrowDataType::List(Arc::new(Field::new("element", item_type.clone(), true))),
                        true,
                    )));
                    let sequence_array = if sequences.is_empty() {
                        new_empty_array(&sequence_type)
                    } else {
                        ScalarValue::iter_to_array(sequences)?
                    };
                    batch(
                        vec![
                            Field::new("sequence", sequence_array.data_type().clone(), true),
                            Field::new("freq", ArrowDataType::Int64, false),
                        ],
                        vec![sequence_array, Arc::new(datafusion::arrow::array::Int64Array::from(freqs))],
                    )
                }
                other => Err(ConnectError::UnsupportedPlan(format!(
                    "ML helper relation {other:?} is not supported by the native engine yet"
                ))),
            };
        }
        if let Some(result) = self.ml_summary_relation(fetch, summary_dataset).await? {
            return Ok(result);
        }
        let model = self.ml_get_model(&reference.id)?;
        match (&model, method.method.as_str()) {
            (FittedMlModel::VectorFeature(m), "categoryMapsDF") => {
                let VectorFeatureKind::Indexer(indexer) = &m.kind else {
                    return Err(ml_err("categoryMapsDF needs a VectorIndexerModel"));
                };
                let (mut features, mut originals, mut categories) = (Vec::new(), Vec::new(), Vec::new());
                for (feature, values) in indexer.category_values().into_iter().enumerate() {
                    for (category, value) in values.unwrap_or(&[]).iter().enumerate() {
                        features.push(feature as i32);
                        originals.push(*value);
                        categories.push(category as i32);
                    }
                }
                batch(
                    vec![
                        Field::new("featureIndex", ArrowDataType::Int32, false),
                        Field::new("originalValue", ArrowDataType::Float64, false),
                        Field::new("categoryIndex", ArrowDataType::Int32, false),
                    ],
                    vec![
                        Arc::new(Int32Array::from(features)),
                        Arc::new(datafusion::arrow::array::Float64Array::from(originals)),
                        Arc::new(Int32Array::from(categories)),
                    ],
                )
            }
            (FittedMlModel::FPGrowth(m), "freqItemsets") => {
                let list_type = ArrowDataType::List(Arc::new(Field::new("element", m.item_type.clone(), true)));
                let sets = m.model.freq_itemsets();
                let items = typed_lists(&sets.iter().map(|s| s.items.clone()).collect::<Vec<_>>(), &list_type)?;
                batch(
                    vec![
                        Field::new("items", list_type, true),
                        Field::new("freq", ArrowDataType::Int64, false),
                    ],
                    vec![
                        items,
                        Arc::new(datafusion::arrow::array::Int64Array::from(sets.iter().map(|s| s.frequency as i64).collect::<Vec<_>>())),
                    ],
                )
            }
            (FittedMlModel::FPGrowth(m), "associationRules") => {
                let list_type = ArrowDataType::List(Arc::new(Field::new("element", m.item_type.clone(), true)));
                let rules = m.model.association_rules();
                let count = m.model.transaction_count().max(1) as f64;
                // Support of the rule = frequency(antecedent ∪ consequent) / transactions.
                let support: Vec<f64> = rules
                    .iter()
                    .map(|r| {
                        let mut union: Vec<String> = r.premise.iter().chain(&r.consequent).cloned().collect();
                        union.sort();
                        m.model
                            .freq_itemsets()
                            .iter()
                            .find(|s| {
                                let mut items = s.items.clone();
                                items.sort();
                                items == union
                            })
                            .map_or(f64::NAN, |s| s.frequency as f64 / count)
                    })
                    .collect();
                batch(
                    vec![
                        Field::new("antecedent", list_type.clone(), true),
                        Field::new("consequent", list_type.clone(), true),
                        Field::new("confidence", ArrowDataType::Float64, false),
                        Field::new("lift", ArrowDataType::Float64, true),
                        Field::new("support", ArrowDataType::Float64, false),
                    ],
                    vec![
                        typed_lists(&rules.iter().map(|r| r.premise.clone()).collect::<Vec<_>>(), &list_type)?,
                        typed_lists(&rules.iter().map(|r| r.consequent.clone()).collect::<Vec<_>>(), &list_type)?,
                        Arc::new(Float64Array::from(rules.iter().map(|r| r.confidence).collect::<Vec<_>>())),
                        Arc::new(Float64Array::from(rules.iter().map(|r| r.lift).collect::<Vec<_>>())),
                        Arc::new(Float64Array::from(support)),
                    ],
                )
            }
            (FittedMlModel::Word2Vec(m), "getVectors") => {
                let words = m.vocabulary().to_vec();
                let vectors = words
                    .iter()
                    .map(|w| m.transform_word(w).map_err(ml_err))
                    .collect::<Result<Vec<_>, _>>()?;
                let vectors = vector_column(vectors);
                batch(
                    vec![
                        Field::new("word", ArrowDataType::Utf8, true),
                        Field::new("vector", vectors.data_type().clone(), true),
                    ],
                    vec![Arc::new(StringArray::from(words)), vectors],
                )
            }
            (FittedMlModel::Word2Vec(m), "findSynonyms") => {
                let num = number(1)? as usize;
                let found = m.find_synonyms(&text(0)?, num).map_err(ml_err)?;
                batch(
                    vec![
                        Field::new("word", ArrowDataType::Utf8, true),
                        Field::new("similarity", ArrowDataType::Float64, false),
                    ],
                    vec![
                        Arc::new(StringArray::from(found.iter().map(|(w, _)| w.clone()).collect::<Vec<_>>())),
                        Arc::new(Float64Array::from(found.iter().map(|(_, s)| *s).collect::<Vec<_>>())),
                    ],
                )
            }
            (FittedMlModel::ALS(m), "userFactors" | "itemFactors") => {
                let factors = if method.method == "userFactors" { m.user_factors() } else { m.item_factors() };
                let features = ListArray::from_iter_primitive::<datafusion::arrow::datatypes::Float32Type, _, _>(
                    factors.values().map(|f| Some(f.iter().map(|v| Some(*v as f32)).collect::<Vec<_>>())),
                );
                batch(
                    vec![
                        Field::new("id", ArrowDataType::Int32, false),
                        Field::new("features", features.data_type().clone(), true),
                    ],
                    vec![Arc::new(Int32Array::from(factors.keys().copied().collect::<Vec<_>>())), Arc::new(features)],
                )
            }
            (FittedMlModel::ALS(m), "recommendForAllUsers" | "recommendForAllItems") => {
                let by_user = method.method == "recommendForAllUsers";
                let count = number(0)?.max(0.0) as usize;
                let (sources, targets, source_col, target_col) = if by_user {
                    (m.user_factors(), m.item_factors(), m.user_col(), m.item_col())
                } else {
                    (m.item_factors(), m.user_factors(), m.item_col(), m.user_col())
                };
                let mut ids = Vec::new();
                let mut offsets = vec![0_usize];
                let mut target_ids = Vec::new();
                let mut ratings = Vec::new();
                for (id, factor) in sources {
                    let mut scored: Vec<(i32, f32)> = targets
                        .iter()
                        .map(|(t, other)| (*t, factor.iter().zip(other).map(|(a, b)| a * b).sum::<f64>() as f32))
                        .collect();
                    scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                    scored.truncate(count);
                    ids.push(*id);
                    for (t, r) in scored {
                        target_ids.push(t);
                        ratings.push(r);
                    }
                    offsets.push(target_ids.len());
                }
                let entries = StructArray::from(vec![
                    (Arc::new(Field::new(target_col, ArrowDataType::Int32, false)), Arc::new(Int32Array::from(target_ids)) as ArrayRef),
                    (Arc::new(Field::new("rating", ArrowDataType::Float32, false)), Arc::new(datafusion::arrow::array::Float32Array::from(ratings)) as ArrayRef),
                ]);
                let recommendations = ListArray::new(
                    Arc::new(Field::new("element", entries.data_type().clone(), true)),
                    datafusion::arrow::buffer::OffsetBuffer::from_lengths(offsets.windows(2).map(|w| w[1] - w[0])),
                    Arc::new(entries),
                    None,
                );
                batch(
                    vec![
                        Field::new(source_col, ArrowDataType::Int32, false),
                        Field::new("recommendations", recommendations.data_type().clone(), true),
                    ],
                    vec![Arc::new(Int32Array::from(ids)), Arc::new(recommendations)],
                )
            }
            (_, other) => Err(ConnectError::UnsupportedPlan(format!(
                "ML relation Fetch method {other:?} is not supported for this model by the native engine yet"
            ))),
        }
    }
}

impl ConnectSession {
    /// `invoke_helper_attr` calls of PySpark ML (object id ML_CONNECT_HELPER_ID).
    fn ml_helper_attr(
        &self,
        fetch: &proto::Fetch,
        method: &str,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        use proto::fetch::method::args::ArgsType;
        let args = fetch.methods.last().map(|m| m.args.as_slice()).unwrap_or_default();
        let scalar = |i: usize| -> Option<ScalarValue> {
            match args.get(i).and_then(|a| a.args_type.as_ref()) {
                Some(ArgsType::Param(literal)) => connect_literal_scalar(literal).ok(),
                _ => None,
            }
        };
        let strings = |i: usize| -> Vec<String> {
            match scalar(i) {
                Some(ScalarValue::List(list)) => {
                    let values = list.value(0);
                    (0..values.len())
                        .filter_map(|j| match ScalarValue::try_from_array(&values, j) {
                            Ok(ScalarValue::Utf8(Some(v))) => Some(v),
                            _ => None,
                        })
                        .collect()
                }
                _ => Vec::new(),
            }
        };
        match method {
            // ML writers clear the target first (Spark FileSystemOverwrite).
            // MLCommand is already refused for restricted sessions.
            "handleOverwrite" => {
                let path = match scalar(0) {
                    Some(ScalarValue::Utf8(Some(v))) => v,
                    _ => return Err(ml_err("handleOverwrite needs a path")),
                };
                let overwrite = matches!(scalar(1), Some(ScalarValue::Boolean(Some(true))));
                let target = std::path::Path::new(path.strip_prefix("file:").unwrap_or(&path));
                if target.exists() {
                    if !overwrite {
                        return Err(ml_err(format!(
                            "Path {path} already exists. To overwrite it, please use write.overwrite().save(path) for Scala and use write().overwrite().save(path) for Java and Python."
                        )));
                    }
                    let canonical = target.canonicalize().map_err(ml_err)?;
                    if canonical.parent().is_none() || std::env::current_dir().is_ok_and(|cwd| cwd.starts_with(&canonical)) {
                        return Err(ml_err(format!("refusing to overwrite {path}")));
                    }
                    if canonical.is_dir() {
                        std::fs::remove_dir_all(&canonical).map_err(ml_err)?;
                    } else {
                        std::fs::remove_file(&canonical).map_err(ml_err)?;
                    }
                }
                param_result(ScalarValue::Null)
            }
            // ponytail: JVM Locale.getDefault is en_US on the reference server.
            "stopWordsRemoverGetDefaultOrUS" => param_result(ScalarValue::Utf8(Some("en_US".into()))),
            "stopWordsRemoverLoadDefaultStopWords" => {
                let language = match scalar(0) {
                    Some(ScalarValue::Utf8(Some(v))) => v,
                    _ => "english".into(),
                };
                let words = StopWordsRemover::load_default_stop_words(&language).map_err(ml_err)?;
                string_array_param_result(&words)
            }
            "stringIndexerModelFromLabels" | "stringIndexerModelFromLabelsArray" => {
                let uid = match scalar(0) {
                    Some(ScalarValue::Utf8(Some(v))) => Some(v),
                    _ => None,
                };
                let lists: Vec<Vec<String>> = if method == "stringIndexerModelFromLabels" {
                    vec![strings(1)]
                } else {
                    match scalar(1) {
                        Some(ScalarValue::List(array)) => {
                            let outer = array.value(0);
                            let outer = outer
                                .as_any()
                                .downcast_ref::<ListArray>()
                                .ok_or_else(|| ml_err("labelsArray must be array<array<string>>"))?;
                            (0..outer.len())
                                .map(|i| {
                                    let inner = outer.value(i);
                                    let inner = datafusion::arrow::compute::cast(&inner, &ArrowDataType::Utf8)?;
                                    let inner = inner.as_any().downcast_ref::<StringArray>().expect("cast to Utf8");
                                    Ok((0..inner.len()).map(|j| inner.value(j).to_string()).collect())
                                })
                                .collect::<Result<_, ConnectError>>()?
                        }
                        _ => return Err(ml_err("labelsArray must be array<array<string>>")),
                    }
                };
                let multi = method != "stringIndexerModelFromLabels";
                let columns = lists
                    .into_iter()
                    .enumerate()
                    .map(|(i, labels)| (format!("input{i}"), format!("output{i}"), labels))
                    .collect();
                let model = StringIndexerModel::from_columns(uid.clone(), columns, StringIndexerHandleInvalid::Error, multi)
                    .map_err(ml_err)?;
                let object_id = uuid::Uuid::new_v4().to_string();
                self.ml_models
                    .write()
                    .map_err(|_| ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into()))?
                    .insert(object_id.clone(), FittedMlModel::StringIndexer(model));
                Ok(proto::MlCommandResult {
                    result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                        proto::ml_command_result::MlOperatorInfo {
                            uid,
                            params: None,
                            warning_message: None,
                            r#type: Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(
                                proto::ObjectRef { id: object_id },
                            )),
                        },
                    )),
                })
            }
            "countVectorizerModelFromVocabulary" => {
                let uid = match scalar(0) {
                    Some(ScalarValue::Utf8(Some(v))) => Some(v),
                    _ => None,
                };
                let model = CountVectorizerModel::new(strings(1)).map_err(ml_err)?;
                let object_id = uuid::Uuid::new_v4().to_string();
                self.ml_models
                    .write()
                    .map_err(|_| ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into()))?
                    .insert(object_id.clone(), FittedMlModel::CountVectorizer(model));
                Ok(proto::MlCommandResult {
                    result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                        proto::ml_command_result::MlOperatorInfo {
                            uid,
                            params: None,
                            warning_message: None,
                            r#type: Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(
                                proto::ObjectRef { id: object_id },
                            )),
                        },
                    )),
                })
            }
            other => Err(ConnectError::UnsupportedPlan(format!(
                "ML helper method {other:?} is not supported by the native engine yet"
            ))),
        }
    }
}

/// Spark ML `Summarizer` (`aggregate_metrics(array(metrics), features, weight)`):
/// a struct with one field per requested metric, computed like Spark's
/// `SummarizerBuffer` (zeros skipped, weighted online mean/M2).
#[derive(Debug, PartialEq, Eq, Hash)]
struct SummarizerUdaf {
    metrics: Vec<String>,
    signature: datafusion::logical_expr::Signature,
}

const SUMMARIZER_METRICS: [&str; 10] =
    ["mean", "sum", "variance", "std", "count", "numNonzeros", "max", "min", "normL2", "normL1"];

pub(crate) fn summarizer_expr(
    metrics: Vec<String>,
    features: Expr,
    weight: Expr,
) -> Result<Expr, ConnectError> {
    if metrics.is_empty() {
        return Err(ml_err("Summarizer needs at least one metric"));
    }
    // Spark 4.3's MetricsAggregate fails to prepare for numNonzeros (and any
    // unknown name) with FAILED_FUNCTION_CALL.
    if metrics.iter().any(|m| m == "numNonzeros" || !SUMMARIZER_METRICS.contains(&m.as_str())) {
        return Err(ConnectError::UnsupportedPlan(
            "[_JVM_EXCEPTION:org.apache.spark.sql.AnalysisException] [FAILED_FUNCTION_CALL] Failed preparing of the function `aggregate_metrics` for call. Please, double check function's arguments. SQLSTATE: 38000".into(),
        ));
    }
    let udaf = datafusion::logical_expr::AggregateUDF::from(SummarizerUdaf {
        metrics,
        signature: datafusion::logical_expr::Signature::any(2, datafusion::logical_expr::Volatility::Immutable),
    });
    Ok(udaf.call(vec![features, datafusion::prelude::cast(weight, ArrowDataType::Float64)]))
}

impl SummarizerUdaf {
    fn output_type(&self) -> ArrowDataType {
        ArrowDataType::Struct(
            self.metrics
                .iter()
                .map(|m| {
                    let data_type = if m == "count" { ArrowDataType::Int64 } else { vector_udt_field_type() };
                    Field::new(m, data_type, false)
                })
                .collect::<Vec<_>>()
                .into(),
        )
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for SummarizerUdaf {
    fn name(&self) -> &str {
        "aggregate_metrics"
    }
    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }
    fn return_type(&self, _: &[ArrowDataType]) -> datafusion::common::Result<ArrowDataType> {
        Ok(self.output_type())
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> datafusion::common::Result<Vec<Arc<Field>>> {
        Ok(vec![Arc::new(Field::new(
            datafusion::logical_expr::utils::format_state_name(args.name, "summary"),
            ArrowDataType::Utf8,
            true,
        ))])
    }
    fn accumulator(
        &self,
        _: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> datafusion::common::Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        let ArrowDataType::Struct(output) = self.output_type() else { unreachable!() };
        Ok(Box::new(SummarizerBuffer { metrics: self.metrics.clone(), output, ..Default::default() }))
    }
}

#[derive(Debug, Default)]
struct SummarizerBuffer {
    metrics: Vec<String>,
    output: datafusion::arrow::datatypes::Fields,
    count: i64,
    total_weight: f64,
    weight_square_sum: f64,
    mean: Vec<f64>,
    m2n: Vec<f64>,
    m2: Vec<f64>,
    l1: Vec<f64>,
    weight_sum: Vec<f64>,
    nnz: Vec<i64>,
    max: Vec<f64>,
    min: Vec<f64>,
}

impl SummarizerBuffer {
    fn resize(&mut self, n: usize) -> datafusion::common::Result<()> {
        if self.mean.is_empty() && self.count == 0 {
            self.mean = vec![0.0; n];
            self.m2n = vec![0.0; n];
            self.m2 = vec![0.0; n];
            self.l1 = vec![0.0; n];
            self.weight_sum = vec![0.0; n];
            self.nnz = vec![0; n];
            self.max = vec![f64::NEG_INFINITY; n];
            self.min = vec![f64::INFINITY; n];
        } else if self.mean.len() != n {
            return Err(datafusion::common::DataFusionError::Execution(format!(
                "Dimensions mismatch when adding new sample. Expecting {} but got {n}.",
                self.mean.len()
            )));
        }
        Ok(())
    }

    fn add(&mut self, values: &[f64], weight: f64) -> datafusion::common::Result<()> {
        if !(weight >= 0.0) {
            return Err(datafusion::common::DataFusionError::Execution(format!(
                "sample weight, {weight} has to be >= 0.0"
            )));
        }
        if weight == 0.0 {
            return Ok(());
        }
        self.resize(values.len())?;
        for (i, &x) in values.iter().enumerate() {
            if x == 0.0 {
                continue;
            }
            self.max[i] = self.max[i].max(x);
            self.min[i] = self.min[i].min(x);
            let previous = self.mean[i];
            let diff = x - previous;
            self.mean[i] = previous + weight * diff / (self.weight_sum[i] + weight);
            self.m2n[i] += weight * (x - self.mean[i]) * diff;
            self.m2[i] += weight * x * x;
            self.l1[i] += weight * x.abs();
            self.weight_sum[i] += weight;
            self.nnz[i] += 1;
        }
        self.total_weight += weight;
        self.weight_square_sum += weight * weight;
        self.count += 1;
        Ok(())
    }

    fn merge(&mut self, other: SummarizerBuffer) -> datafusion::common::Result<()> {
        if other.count == 0 {
            return Ok(());
        }
        if self.count == 0 {
            let (metrics, output) = (std::mem::take(&mut self.metrics), std::mem::take(&mut self.output));
            *self = SummarizerBuffer { metrics, output, ..other };
            return Ok(());
        }
        self.resize(other.mean.len())?;
        for i in 0..self.mean.len() {
            let (wa, wb) = (self.weight_sum[i], other.weight_sum[i]);
            let total = wa + wb;
            if total > 0.0 {
                let delta = other.mean[i] - self.mean[i];
                self.mean[i] += delta * wb / total;
                self.m2n[i] += other.m2n[i] + delta * delta * wa * wb / total;
            }
            self.m2[i] += other.m2[i];
            self.l1[i] += other.l1[i];
            self.weight_sum[i] = total;
            self.nnz[i] += other.nnz[i];
            self.max[i] = self.max[i].max(other.max[i]);
            self.min[i] = self.min[i].min(other.min[i]);
        }
        self.total_weight += other.total_weight;
        self.weight_square_sum += other.weight_square_sum;
        self.count += other.count;
        Ok(())
    }

    fn metric(&self, name: &str) -> Vec<f64> {
        let n = self.mean.len();
        let total = self.total_weight;
        (0..n)
            .map(|i| match name {
                "mean" => if total > 0.0 { self.mean[i] * self.weight_sum[i] / total } else { 0.0 },
                "sum" => self.mean[i] * self.weight_sum[i],
                "variance" | "std" => {
                    let denominator = total - self.weight_square_sum / total;
                    let variance = if denominator > 0.0 {
                        let delta = self.mean[i];
                        ((self.m2n[i] + delta * delta * self.weight_sum[i] * (total - self.weight_sum[i]) / total)
                            / denominator)
                            .max(0.0)
                    } else {
                        0.0
                    };
                    if name == "std" { variance.sqrt() } else { variance }
                }
                "numNonzeros" => self.nnz[i] as f64,
                "max" => if self.nnz[i] < self.count && self.max[i] < 0.0 { 0.0 } else { self.max[i] },
                "min" => if self.nnz[i] < self.count && self.min[i] > 0.0 { 0.0 } else { self.min[i] },
                "normL2" => self.m2[i].sqrt(),
                "normL1" => self.l1[i],
                _ => f64::NAN,
            })
            .collect()
    }
}

impl datafusion::logical_expr::Accumulator for SummarizerBuffer {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let (features, weights) = (&values[0], &values[1]);
        let weights = weights.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
            datafusion::common::DataFusionError::Execution("Summarizer weight must be double".into())
        })?;
        for row in 0..features.len() {
            if features.is_null(row) || weights.is_null(row) {
                continue;
            }
            let vector = arrow_row_to_ml_vector(features, row)
                .map_err(|e| datafusion::common::DataFusionError::Execution(e.to_string()))?;
            self.add(&vector.to_dense(), weights.value(row))?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        let fields = &self.output;
        let columns: Vec<ArrayRef> = self
            .metrics
            .iter()
            .map(|m| {
                if m == "count" {
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![self.count])) as ArrayRef
                } else {
                    dense_vector_udt_array(&[self.metric(m)])
                }
            })
            .collect();
        let array = StructArray::try_new(fields.clone(), columns, None)?;
        ScalarValue::try_from_array(&array, 0)
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.mean.len() * 8 * 9
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        // Non-finite extrema (empty columns) travel as null and come back as ±inf.
        let json = serde_json::json!([
            self.count, self.total_weight, self.weight_square_sum, self.mean, self.m2n, self.m2,
            self.l1, self.weight_sum, self.nnz, self.max, self.min
        ]);
        Ok(vec![ScalarValue::Utf8(Some(json.to_string()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let states = states[0].as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            datafusion::common::DataFusionError::Execution("Summarizer state must be text".into())
        })?;
        for row in 0..states.len() {
            if states.is_null(row) {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(states.value(row))
                .map_err(|e| datafusion::common::DataFusionError::Execution(e.to_string()))?;
            let part = |i: usize, fill: f64| -> Vec<f64> {
                value[i]
                    .as_array()
                    .map(|a| a.iter().map(|v| v.as_f64().unwrap_or(fill)).collect())
                    .unwrap_or_default()
            };
            let other = SummarizerBuffer {
                count: value[0].as_i64().unwrap_or(0),
                total_weight: value[1].as_f64().unwrap_or(0.0),
                weight_square_sum: value[2].as_f64().unwrap_or(0.0),
                mean: part(3, 0.0),
                m2n: part(4, 0.0),
                m2: part(5, 0.0),
                l1: part(6, 0.0),
                weight_sum: part(7, 0.0),
                nnz: part(8, 0.0).into_iter().map(|v| v as i64).collect(),
                max: part(9, f64::NEG_INFINITY),
                min: part(10, f64::INFINITY),
                ..Default::default()
            };
            self.merge(other)?;
        }
        Ok(())
    }
}

fn columns_param(params: Option<&proto::MlParams>, single: &str, many: &str) -> Vec<String> {
    param_string_list(params, many)
        .filter(|cols| !cols.is_empty())
        .or_else(|| param_string(params, single).map(|col| vec![col]))
        .unwrap_or_default()
}

/// Spark Imputer.transform: `when(isNull or == missingValue, surrogate)
/// .otherwise(col).cast(input type)` per column.
fn ml_transform_imputer(
    query: &NativeQuery,
    model: &engine_ml::ImputerModel,
    params: Option<&proto::MlParams>,
) -> Result<NativeQuery, ConnectError> {
    let mut inputs = columns_param(params, "inputCol", "inputCols");
    if inputs.is_empty() {
        inputs = model.input_cols().to_vec();
    }
    let mut outputs = columns_param(params, "outputCol", "outputCols");
    if outputs.is_empty() {
        outputs = model.output_cols().to_vec();
    }
    let schema = query.arrow_schema();
    let missing = param_f64(params, "missingValue").unwrap_or_else(|| model.missing_value());
    let mut columns = Vec::new();
    for ((input, output), surrogate) in inputs.iter().zip(&outputs).zip(model.surrogates()) {
        let input_type = schema.field(schema.index_of(input)?).data_type().clone();
        let value = col(input.as_str());
        let as_double = datafusion::prelude::cast(value.clone(), ArrowDataType::Float64);
        let is_missing = if missing.is_nan() {
            datafusion::functions::math::expr_fn::isnan(as_double)
        } else {
            as_double.eq(lit(missing))
        };
        let replaced = datafusion::logical_expr::expr_fn::when(
            value.clone().is_null().or(is_missing),
            lit(*surrogate),
        )
        .otherwise(datafusion::prelude::cast(value, ArrowDataType::Float64))
        .map_err(ConnectError::Sql)?;
        columns.push((output.clone(), datafusion::prelude::cast(replaced, input_type)));
    }
    query.with_columns(columns).map_err(ConnectError::Sql)
}

impl ConnectSession {
    /// Estimators over plain columns (not a features vector), fitted before
    /// the vector/label extraction of `execute_ml_fit`.
    async fn ml_fit_column_estimator(
        &self,
        name: &str,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<Option<FittedMlModel>, ConnectError> {
        match name {
            "org.apache.spark.ml.feature.Imputer" => {
                let inputs = columns_param(params, "inputCol", "inputCols");
                let outputs = columns_param(params, "outputCol", "outputCols");
                if inputs.is_empty() || inputs.len() != outputs.len() {
                    return Err(ml_err("Imputer needs inputCol(s) and outputCol(s) of the same length"));
                }
                let strategy = match param_string(params, "strategy").as_deref().unwrap_or("mean") {
                    "mean" => engine_ml::ImputationStrategy::Mean,
                    "median" => engine_ml::ImputationStrategy::Median,
                    "mode" => engine_ml::ImputationStrategy::Mode,
                    other => return Err(ml_err(format!("Imputer strategy {other} is not supported (mean, median, mode)"))),
                };
                let mut imputer = engine_ml::Imputer::new(strategy)
                    .with_input_cols(inputs.clone())
                    .with_output_cols(outputs);
                if let Some(missing) = param_f64(params, "missingValue") {
                    imputer = imputer.with_missing_value(missing);
                }
                if let Some(error) = param_f64(params, "relativeError") {
                    imputer = imputer.with_relative_error(error).map_err(ml_err)?;
                }
                let schema = query.arrow_schema();
                let batches = query.collect().await.map_err(ConnectError::Sql)?;
                let indices = inputs.iter().map(|c| schema.index_of(c)).collect::<Result<Vec<_>, _>>()?;
                let mut samples = Vec::new();
                for batch in &batches {
                    let columns = indices
                        .iter()
                        .map(|i| datafusion::arrow::compute::cast(batch.column(*i), &ArrowDataType::Float64))
                        .collect::<Result<Vec<_>, _>>()?;
                    for row in 0..batch.num_rows() {
                        let values = columns
                            .iter()
                            .map(|c| match c.as_any().downcast_ref::<Float64Array>() {
                                Some(c) if !c.is_null(row) => c.value(row),
                                _ => f64::NAN,
                            })
                            .collect();
                        samples.push(MlVector::Dense(values));
                    }
                }
                Ok(Some(FittedMlModel::Imputer(imputer.fit(&samples).map_err(ml_err)?)))
            }
            name if VectorFeatureFitted::estimator_names().contains(&name) => {
                let model = VectorFeatureFitted::fit(name, query, params).await?;
                Ok(Some(FittedMlModel::VectorFeature(Arc::new(model))))
            }
            "org.apache.spark.ml.feature.RFormula" => {
                let formula = param_string(params, "formula")
                    .ok_or_else(|| ml_err("RFormula needs a formula"))?;
                let schema = query.arrow_schema();
                let batches = query.collect().await.map_err(ConnectError::Sql)?;
                let columns = formula_columns(&schema, &batches)?;
                let borrowed: Vec<(&str, engine_ml::FormulaColumn)> =
                    columns.iter().map(|(n, c)| (n.as_str(), c.clone())).collect();
                let model = engine_ml::RFormula::new(formula).fit(&borrowed).map_err(ml_err)?;
                Ok(Some(FittedMlModel::RFormula(model)))
            }
            "org.apache.spark.ml.fpm.FPGrowth" => {
                let items_col = param_string(params, "itemsCol").unwrap_or_else(|| "items".into());
                let prediction_col = param_string(params, "predictionCol").unwrap_or_else(|| "prediction".into());
                let mut est = engine_ml::FPGrowth::new()
                    .with_items_col(items_col.clone())
                    .with_prediction_col(prediction_col.clone());
                if let Some(v) = param_f64(params, "minSupport") {
                    est = est.with_min_support(v).map_err(ml_err)?;
                }
                if let Some(v) = param_f64(params, "minConfidence") {
                    est = est.with_min_confidence(v).map_err(ml_err)?;
                }
                let schema = query.arrow_schema();
                let item_type = list_item_type(&schema, &items_col)?;
                let batches = query.collect().await.map_err(ConnectError::Sql)?;
                let transactions = item_lists(&schema, &batches, &items_col)?;
                let model = est.fit(&transactions).map_err(ml_err)?;
                Ok(Some(FittedMlModel::FPGrowth(Arc::new(FpGrowthFitted { model, item_type, items_col, prediction_col }))))
            }
            "org.apache.spark.ml.feature.TargetEncoder" => {
                let inputs = columns_param(params, "inputCol", "inputCols");
                let outputs = columns_param(params, "outputCol", "outputCols");
                if inputs.is_empty() || inputs.len() != outputs.len() {
                    return Err(ml_err("TargetEncoder needs inputCol(s) and outputCol(s) of the same length"));
                }
                let label_col = param_string(params, "labelCol").unwrap_or_else(|| "label".into());
                let mut encoder = engine_ml::TargetEncoder::new()
                    .with_input_cols(inputs.clone())
                    .with_output_cols(outputs)
                    .with_label_col(label_col.clone());
                encoder = encoder.with_target_type(match param_string(params, "targetType").as_deref() {
                    Some("continuous") => engine_ml::TargetType::Continuous,
                    _ => engine_ml::TargetType::Binary,
                });
                if let Some(smoothing) = param_f64(params, "smoothing") {
                    encoder = encoder.with_smoothing(smoothing).map_err(ml_err)?;
                }
                if param_string(params, "handleInvalid").as_deref() == Some("keep") {
                    encoder = encoder.with_handle_invalid(engine_ml::TargetEncoderHandleInvalid::Keep);
                }
                let schema = query.arrow_schema();
                let batches = query.collect().await.map_err(ConnectError::Sql)?;
                let categories = double_columns(&schema, &batches, &inputs)?;
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let rows: Vec<(Vec<f64>, f64)> = categories.into_iter().zip(labels).collect();
                Ok(Some(FittedMlModel::TargetEncoder(encoder.fit(&rows).map_err(ml_err)?)))
            }
            _ => Ok(None),
        }
    }

    /// Interaction (product of numeric/vector inputs) and FeatureHasher.
    async fn ml_transform_row_hashing(
        &self,
        name: &str,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let inputs = columns_param(params, "inputCol", "inputCols");
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let indices = inputs.iter().map(|c| schema.index_of(c)).collect::<Result<Vec<_>, _>>()?;
        let interaction = name == "org.apache.spark.ml.feature.Interaction";
        let hasher = if interaction {
            None
        } else {
            let mut hasher = engine_ml::FeatureHasher::new(inputs.clone()).map_err(ml_err)?;
            if let Some(n) = param_usize(params, "numFeatures") {
                hasher = hasher.with_num_features(n).map_err(ml_err)?;
            }
            if let Some(cols) = param_string_list(params, "categoricalCols") {
                hasher = hasher.with_categorical_cols(cols);
            }
            Some(hasher)
        };
        if interaction {
            // Spark's Interaction needs the vector size from ML attributes.
            for index in &indices {
                let field = schema.field(*index);
                if !matches!(field.data_type(), ArrowDataType::Struct(_)) {
                    continue;
                }
                let has_size = super::arrow_metadata_to_connect(field.metadata())
                    .and_then(|m| serde_json::from_str::<serde_json::Value>(&m).ok())
                    .and_then(|m| m.get("ml_attr").cloned())
                    .map(|g| match g {
                        serde_json::Value::String(text) => serde_json::from_str(&text).unwrap_or_default(),
                        other => other,
                    })
                    .is_some_and(|g: serde_json::Value| g.get("num_attrs").is_some() || g.get("attrs").is_some());
                if !has_size {
                    return Err(ConnectError::UnsupportedPlan("Vector attributes must be defined for interaction.".into()));
                }
            }
        }
        let interaction = if interaction {
            Some(engine_ml::Interaction::new(inputs.clone(), output_col.clone()).map_err(ml_err)?)
        } else {
            None
        };
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new(output_col, vector_udt_field_type(), true));
        let out_schema = Arc::new(Schema::new(fields));
        let mut out = Vec::with_capacity(batches.len());
        for batch in &batches {
            let mut rows = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                let scalars = indices
                    .iter()
                    .map(|i| ScalarValue::try_from_array(batch.column(*i), row))
                    .collect::<Result<Vec<_>, _>>()?;
                let vector = if let Some(interaction) = &interaction {
                    let vectors = indices
                        .iter()
                        .zip(&scalars)
                        .map(|(i, v)| match v {
                            ScalarValue::Struct(_) => arrow_row_to_ml_vector(batch.column(*i), row).map(Some),
                            _ => Ok(None),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let values = scalars
                        .iter()
                        .zip(&vectors)
                        .map(|(v, vector)| match (v, vector) {
                            (_, Some(vector)) => engine_ml::InteractionInput::Vector(vector),
                            (ScalarValue::Boolean(Some(b)), _) => engine_ml::InteractionInput::Boolean(*b),
                            (v, _) if v.is_null() => engine_ml::InteractionInput::Null,
                            (v, _) => match v.cast_to(&ArrowDataType::Float64) {
                                Ok(ScalarValue::Float64(Some(x))) => engine_ml::InteractionInput::Numeric(x),
                                _ => engine_ml::InteractionInput::Null,
                            },
                        })
                        .collect::<Vec<_>>();
                    interaction.transform(&values).map_err(ml_err)?
                } else {
                    let hasher = hasher.as_ref().expect("FeatureHasher");
                    let texts: Vec<Option<String>> = scalars
                        .iter()
                        .map(|v| match v {
                            ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
                            _ => None,
                        })
                        .collect();
                    let values = scalars
                        .iter()
                        .zip(&texts)
                        .map(|(v, text)| match (v, text) {
                            (_, Some(text)) => engine_ml::FeatureHasherValue::String(text.as_str()),
                            (ScalarValue::Int8(Some(x)), _) => engine_ml::FeatureHasherValue::Byte(*x),
                            (ScalarValue::Int16(Some(x)), _) => engine_ml::FeatureHasherValue::Short(*x),
                            (ScalarValue::Int32(Some(x)), _) => engine_ml::FeatureHasherValue::Integer(*x),
                            (ScalarValue::Int64(Some(x)), _) => engine_ml::FeatureHasherValue::Long(*x),
                            (ScalarValue::Float32(Some(x)), _) => engine_ml::FeatureHasherValue::Float(*x),
                            (ScalarValue::Float64(Some(x)), _) => engine_ml::FeatureHasherValue::Numeric(*x),
                            (ScalarValue::Boolean(Some(x)), _) => engine_ml::FeatureHasherValue::Boolean(*x),
                            _ => engine_ml::FeatureHasherValue::Null,
                        })
                        .collect::<Vec<_>>();
                    hasher.transform(&values).map_err(ml_err)?
                };
                rows.push(vector);
            }
            let mut columns = batch.columns().to_vec();
            columns.push(ml_vectors_array(&rows));
            out.push(RecordBatch::try_new(Arc::clone(&out_schema), columns)?);
        }
        self.sql.read_batches(out_schema, vec![out]).map_err(ConnectError::Sql)
    }

    async fn ml_transform_vector_feature(
        &self,
        query: &NativeQuery,
        model: &VectorFeatureFitted,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let input_col = param_string(params, model.input_param()).unwrap_or_else(|| model.input_col.clone());
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| model.output_col.clone());
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let output_type = if model.is_lsh() {
            ArrowDataType::List(Arc::new(Field::new("element", vector_udt_field_type(), true)))
        } else {
            vector_udt_field_type()
        };
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new(output_col, output_type, true));
        let out_schema = Arc::new(Schema::new(fields));
        let mut out = Vec::with_capacity(batches.len());
        for batch in &batches {
            let vectors = extract_features(&schema, std::slice::from_ref(batch), &input_col)?;
            let (kept, column) = model.transform(&vectors)?;
            let batch = match kept {
                Some(rows) => {
                    let indices = datafusion::arrow::array::UInt32Array::from(rows.iter().map(|r| *r as u32).collect::<Vec<_>>());
                    let columns = batch
                        .columns()
                        .iter()
                        .map(|c| datafusion::arrow::compute::take(c, &indices, None))
                        .collect::<Result<Vec<_>, _>>()?;
                    RecordBatch::try_new(batch.schema(), columns)?
                }
                None => batch.clone(),
            };
            let mut columns = batch.columns().to_vec();
            columns.push(column);
            out.push(RecordBatch::try_new(Arc::clone(&out_schema), columns)?);
        }
        self.sql.read_batches(out_schema, vec![out]).map_err(ConnectError::Sql)
    }

    async fn ml_transform_rformula(
        &self,
        query: &NativeQuery,
        model: &engine_ml::RFormulaModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let features_col = param_string(params, "featuresCol").unwrap_or_else(|| "features".into());
        let label_col = param_string(params, "labelCol").unwrap_or_else(|| "label".into());
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let columns = formula_columns(&schema, &batches)?;
        let borrowed: Vec<(&str, engine_ml::FormulaColumn)> =
            columns.iter().map(|(n, c)| (n.as_str(), c.clone())).collect();
        let (features, labels) = model.transform(&borrowed).map_err(ml_err)?;
        // Spark keeps an existing label column as is.
        let add_label = schema.index_of(&label_col).is_err();
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new(features_col, vector_udt_field_type(), true));
        if add_label {
            fields.push(Field::new(label_col, ArrowDataType::Float64, true));
        }
        let out_schema = Arc::new(Schema::new(fields));
        let mut out = Vec::with_capacity(batches.len());
        let mut offset = 0;
        for batch in &batches {
            let n = batch.num_rows();
            let rows: Vec<Vec<f64>> = features[offset..offset + n].iter().map(MlVector::to_dense).collect();
            let mut columns = batch.columns().to_vec();
            columns.push(dense_vector_udt_array(&rows));
            if add_label {
                columns.push(Arc::new(Float64Array::from(labels[offset..offset + n].to_vec())));
            }
            offset += n;
            out.push(RecordBatch::try_new(Arc::clone(&out_schema), columns)?);
        }
        self.sql.read_batches(out_schema, vec![out]).map_err(ConnectError::Sql)
    }

    async fn ml_transform_fpgrowth(
        &self,
        query: &NativeQuery,
        model: &FpGrowthFitted,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let items_col = param_string(params, "itemsCol").unwrap_or_else(|| model.items_col.clone());
        let prediction_col =
            param_string(params, "predictionCol").unwrap_or_else(|| model.prediction_col.clone());
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let list_type = ArrowDataType::List(Arc::new(Field::new("element", model.item_type.clone(), true)));
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new(prediction_col, list_type.clone(), true));
        let out_schema = Arc::new(Schema::new(fields));
        let mut out = Vec::with_capacity(batches.len());
        for batch in &batches {
            let transactions = item_lists(&schema, std::slice::from_ref(batch), &items_col)?;
            let predictions = model.model.transform(&transactions);
            let mut columns = batch.columns().to_vec();
            columns.push(typed_lists(&predictions, &list_type)?);
            out.push(RecordBatch::try_new(Arc::clone(&out_schema), columns)?);
        }
        self.sql.read_batches(out_schema, vec![out]).map_err(ConnectError::Sql)
    }

    async fn ml_transform_target_encoder(
        &self,
        query: &NativeQuery,
        model: &engine_ml::TargetEncoderModel,
        params: Option<&proto::MlParams>,
    ) -> Result<NativeQuery, ConnectError> {
        let mut inputs = columns_param(params, "inputCol", "inputCols");
        if inputs.is_empty() {
            inputs = model.input_cols().to_vec();
        }
        let mut outputs = columns_param(params, "outputCol", "outputCols");
        if outputs.is_empty() {
            outputs = model.output_cols().to_vec();
        }
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.extend(outputs.iter().map(|o| Field::new(o, ArrowDataType::Float64, true)));
        let out_schema = Arc::new(Schema::new(fields));
        let mut out = Vec::with_capacity(batches.len());
        for batch in &batches {
            let rows = double_columns(&schema, std::slice::from_ref(batch), &inputs)?;
            let encoded = rows
                .iter()
                .map(|row| model.transform(row).map_err(ml_err))
                .collect::<Result<Vec<_>, _>>()?;
            let mut columns = batch.columns().to_vec();
            for i in 0..outputs.len() {
                columns.push(Arc::new(Float64Array::from(encoded.iter().map(|r| r[i]).collect::<Vec<_>>())));
            }
            out.push(RecordBatch::try_new(Arc::clone(&out_schema), columns)?);
        }
        self.sql.read_batches(out_schema, vec![out]).map_err(ConnectError::Sql)
    }

    fn ml_fitted_result(
        &self,
        estimator: &proto::MlOperator,
        fit: &proto::ml_command::Fit,
        model: FittedMlModel,
    ) -> Result<proto::MlCommandResult, ConnectError> {
        let object_id = uuid::Uuid::new_v4().to_string();
        self.ml_models
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("ML model registry lock is poisoned".into()))?
            .insert(object_id.clone(), model);
        Ok(proto::MlCommandResult {
            result_type: Some(proto::ml_command_result::ResultType::OperatorInfo(
                proto::ml_command_result::MlOperatorInfo {
                    uid: (!estimator.uid.is_empty()).then(|| estimator.uid.clone()),
                    params: fit.params.clone(),
                    warning_message: None,
                    r#type: Some(proto::ml_command_result::ml_operator_info::Type::ObjRef(
                        proto::ObjectRef { id: object_id },
                    )),
                },
            )),
        })
    }
}

/// A saved Spark ML param (metadata JSON) as a Connect value: scalars and
/// flat arrays of strings/numbers/booleans.
fn json_param_scalar(value: &serde_json::Value) -> Option<ScalarValue> {
    use serde_json::Value;
    Some(match value {
        Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
        Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
        Value::Number(n) => match n.as_i64() {
            Some(i) if i32::try_from(i).is_ok() => ScalarValue::Int32(Some(i as i32)),
            Some(i) => ScalarValue::Int64(Some(i)),
            None => ScalarValue::Float64(Some(n.as_f64()?)),
        },
        Value::Array(items) => {
            let values = items.iter().map(json_param_scalar).collect::<Option<Vec<_>>>()?;
            let data_type = match values.first() {
                Some(first) => first.data_type(),
                None => ArrowDataType::Utf8,
            };
            // Mixed int/double arrays become doubles.
            let values = if values.iter().any(|v| matches!(v, ScalarValue::Float64(_))) {
                values.iter().map(|v| v.cast_to(&ArrowDataType::Float64)).collect::<Result<Vec<_>, _>>().ok()?
            } else {
                values
            };
            let data_type = values.first().map(|v| v.data_type()).unwrap_or(data_type);
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &data_type))
        }
        _ => return None,
    })
}

/// Rows of the given numeric columns as doubles (NULL as NaN).
fn double_columns(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    names: &[String],
) -> Result<Vec<Vec<f64>>, ConnectError> {
    let indices = names.iter().map(|c| schema.index_of(c)).collect::<Result<Vec<_>, _>>()?;
    let mut rows = Vec::new();
    for batch in batches {
        let columns = indices
            .iter()
            .map(|i| datafusion::arrow::compute::cast(batch.column(*i), &ArrowDataType::Float64))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|c| match c.as_any().downcast_ref::<Float64Array>() {
                        Some(c) if !c.is_null(row) => c.value(row),
                        _ => f64::NAN,
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

/// Fitted FP-Growth with items mined as text; `item_type` restores the
/// input element type on output.
#[derive(Debug)]
pub(crate) struct FpGrowthFitted {
    model: engine_ml::FPGrowthModel<String>,
    item_type: ArrowDataType,
    items_col: String,
    prediction_col: String,
}

fn list_item_type(schema: &Arc<Schema>, column: &str) -> Result<ArrowDataType, ConnectError> {
    match schema.field(schema.index_of(column)?).data_type() {
        ArrowDataType::List(item) | ArrowDataType::LargeList(item) => Ok(item.data_type().clone()),
        other => Err(ml_err(format!("column {column} must be an array, got {other}"))),
    }
}

/// Each row's array elements as text (NULL rows as empty transactions).
fn item_lists(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    column: &str,
) -> Result<Vec<Vec<String>>, ConnectError> {
    let index = schema.index_of(column)?;
    let text_list = ArrowDataType::List(Arc::new(Field::new("element", ArrowDataType::Utf8, true)));
    let mut out = Vec::new();
    for batch in batches {
        let array = datafusion::arrow::compute::cast(batch.column(index), &text_list)?;
        let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| ml_err("expected a list column"))?;
        for row in 0..list.len() {
            if list.is_null(row) {
                out.push(Vec::new());
                continue;
            }
            let values = list.value(row);
            let values = values.as_any().downcast_ref::<StringArray>().ok_or_else(|| ml_err("expected text items"))?;
            out.push((0..values.len()).filter(|i| !values.is_null(*i)).map(|i| values.value(i).to_owned()).collect());
        }
    }
    Ok(out)
}

/// Text item lists as an array column of `list_type`.
fn typed_lists(rows: &[Vec<String>], list_type: &ArrowDataType) -> Result<ArrayRef, ConnectError> {
    let values = StringArray::from(rows.iter().flatten().map(String::as_str).collect::<Vec<_>>());
    let text = ListArray::new(
        Arc::new(Field::new("element", ArrowDataType::Utf8, true)),
        datafusion::arrow::buffer::OffsetBuffer::from_lengths(rows.iter().map(Vec::len)),
        Arc::new(values),
        None,
    );
    Ok(datafusion::arrow::compute::cast(&text, list_type)?)
}

/// Numeric and string columns as RFormula inputs (other types skipped).
fn formula_columns(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<Vec<(String, engine_ml::FormulaColumn)>, ConnectError> {
    let mut out = Vec::new();
    for (index, field) in schema.fields().iter().enumerate() {
        let data_type = field.data_type();
        if data_type.is_numeric() || matches!(data_type, ArrowDataType::Boolean) {
            let mut values = Vec::new();
            for batch in batches {
                let array = datafusion::arrow::compute::cast(batch.column(index), &ArrowDataType::Float64)?;
                let array = array.as_any().downcast_ref::<Float64Array>().ok_or_else(|| ml_err("cast"))?;
                values.extend((0..array.len()).map(|i| (!array.is_null(i)).then(|| array.value(i))));
            }
            out.push((field.name().clone(), engine_ml::FormulaColumn::Numeric(values)));
        } else if matches!(data_type, ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View) {
            let mut values = Vec::new();
            for batch in batches {
                let array = datafusion::arrow::compute::cast(batch.column(index), &ArrowDataType::Utf8)?;
                let array = array.as_any().downcast_ref::<StringArray>().ok_or_else(|| ml_err("cast"))?;
                values.extend((0..array.len()).map(|i| (!array.is_null(i)).then(|| array.value(i).to_owned())));
            }
            out.push((field.name().clone(), engine_ml::FormulaColumn::Categorical(values)));
        }
    }
    Ok(out)
}

/// Fitted vector-to-vector feature models (selectors, RobustScaler,
/// VectorIndexer, LSH), sharing one fit/transform/persist path.
#[derive(Debug)]
pub(crate) enum VectorFeatureKind {
    ChiSq(engine_ml::ChiSqSelectorModel),
    Univariate(engine_ml::UnivariateFeatureSelectorModel),
    Variance(engine_ml::VarianceThresholdSelectorModel),
    Robust(engine_ml::RobustScalerModel),
    Indexer(engine_ml::VectorIndexerModel),
    MinHash(engine_ml::MinHashLSHModel),
    Brp(engine_ml::BucketedRandomProjectionLSHModel),
}

#[derive(Debug)]
pub(crate) struct VectorFeatureFitted {
    kind: VectorFeatureKind,
    input_col: String,
    output_col: String,
    num_features: usize,
}

const VECTOR_FEATURE_CLASSES: [(&str, &str); 7] = [
    ("org.apache.spark.ml.feature.ChiSqSelector", "org.apache.spark.ml.feature.ChiSqSelectorModel"),
    ("org.apache.spark.ml.feature.UnivariateFeatureSelector", "org.apache.spark.ml.feature.UnivariateFeatureSelectorModel"),
    ("org.apache.spark.ml.feature.VarianceThresholdSelector", "org.apache.spark.ml.feature.VarianceThresholdSelectorModel"),
    ("org.apache.spark.ml.feature.RobustScaler", "org.apache.spark.ml.feature.RobustScalerModel"),
    ("org.apache.spark.ml.feature.VectorIndexer", "org.apache.spark.ml.feature.VectorIndexerModel"),
    ("org.apache.spark.ml.feature.MinHashLSH", "org.apache.spark.ml.feature.MinHashLSHModel"),
    ("org.apache.spark.ml.feature.BucketedRandomProjectionLSH", "org.apache.spark.ml.feature.BucketedRandomProjectionLSHModel"),
];

impl VectorFeatureFitted {
    fn estimator_names() -> [&'static str; 7] {
        VECTOR_FEATURE_CLASSES.map(|(e, _)| e)
    }
    fn class_names() -> [&'static str; 7] {
        VECTOR_FEATURE_CLASSES.map(|(_, m)| m)
    }
    fn index(&self) -> usize {
        match self.kind {
            VectorFeatureKind::ChiSq(_) => 0,
            VectorFeatureKind::Univariate(_) => 1,
            VectorFeatureKind::Variance(_) => 2,
            VectorFeatureKind::Robust(_) => 3,
            VectorFeatureKind::Indexer(_) => 4,
            VectorFeatureKind::MinHash(_) => 5,
            VectorFeatureKind::Brp(_) => 6,
        }
    }
    fn class_name(&self) -> &'static str {
        VECTOR_FEATURE_CLASSES[self.index()].1
    }
    fn is_lsh(&self) -> bool {
        matches!(self.kind, VectorFeatureKind::MinHash(_) | VectorFeatureKind::Brp(_))
    }
    /// Selectors read `featuresCol`, the others `inputCol`.
    fn input_param(&self) -> &'static str {
        if self.index() <= 2 { "featuresCol" } else { "inputCol" }
    }
    fn num_features(&self) -> usize {
        self.num_features
    }
    fn uid(&self) -> String {
        match &self.kind {
            VectorFeatureKind::ChiSq(m) => m.uid().to_string(),
            VectorFeatureKind::Univariate(m) => m.uid().to_string(),
            VectorFeatureKind::Variance(m) => m.uid().to_string(),
            VectorFeatureKind::Robust(m) => m.uid().to_string(),
            VectorFeatureKind::Indexer(m) => m.uid().to_string(),
            VectorFeatureKind::MinHash(m) => m.uid().to_string(),
            VectorFeatureKind::Brp(m) => m.uid().to_string(),
        }
    }

    async fn fit(
        name: &str,
        query: &NativeQuery,
        params: Option<&proto::MlParams>,
    ) -> Result<Self, ConnectError> {
        let is_selector = matches!(
            name,
            "org.apache.spark.ml.feature.ChiSqSelector"
                | "org.apache.spark.ml.feature.UnivariateFeatureSelector"
                | "org.apache.spark.ml.feature.VarianceThresholdSelector"
        );
        let input_col = if is_selector {
            param_string(params, "featuresCol").unwrap_or_else(|| "features".into())
        } else {
            param_string(params, "inputCol").ok_or_else(|| ml_err("inputCol is required"))?
        };
        let output_col = param_string(params, "outputCol").unwrap_or_else(|| "output".into());
        let label_col = param_string(params, "labelCol").unwrap_or_else(|| "label".into());
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let vectors = extract_features(&schema, &batches, &input_col)?;
        let num_features = vectors.first().map_or(0, |v| v.size());
        let seed = param_scalar(params, "seed").and_then(|v| match v {
            ScalarValue::Int64(Some(v)) => Some(v),
            ScalarValue::Int32(Some(v)) => Some(i64::from(v)),
            _ => None,
        });
        let kind = match name {
            "org.apache.spark.ml.feature.ChiSqSelector" => {
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let mut est = engine_ml::ChiSqSelector::new();
                est = est.with_selector_type(match param_string(params, "selectorType").as_deref() {
                    Some("percentile") => engine_ml::ChiSqSelectorType::Percentile,
                    Some("fpr") => engine_ml::ChiSqSelectorType::Fpr,
                    Some("fdr") => engine_ml::ChiSqSelectorType::Fdr,
                    Some("fwe") => engine_ml::ChiSqSelectorType::Fwe,
                    _ => engine_ml::ChiSqSelectorType::NumTopFeatures,
                });
                if let Some(v) = param_usize(params, "numTopFeatures") {
                    est = est.with_num_top_features(v).map_err(ml_err)?;
                }
                if let Some(v) = param_f64(params, "percentile") {
                    est = est.with_percentile(v).map_err(ml_err)?;
                }
                if let Some(v) = param_f64(params, "fpr") {
                    est = est.with_fpr(v).map_err(ml_err)?;
                }
                if let Some(v) = param_f64(params, "fdr") {
                    est = est.with_fdr(v).map_err(ml_err)?;
                }
                if let Some(v) = param_f64(params, "fwe") {
                    est = est.with_fwe(v).map_err(ml_err)?;
                }
                est = est.with_features_col(input_col.clone()).with_label_col(label_col).with_output_col(output_col.clone());
                VectorFeatureKind::ChiSq(est.fit(&vectors, &labels).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.UnivariateFeatureSelector" => {
                let labels = extract_labels(&schema, &batches, &label_col)?;
                let mut est = engine_ml::UnivariateFeatureSelector::new()
                    .with_feature_type(match param_string(params, "featureType").as_deref() {
                        Some("categorical") => engine_ml::UnivariateFeatureType::Categorical,
                        Some("continuous") => engine_ml::UnivariateFeatureType::Continuous,
                        _ => return Err(ml_err("UnivariateFeatureSelector needs featureType (categorical or continuous)")),
                    })
                    .with_label_type(match param_string(params, "labelType").as_deref() {
                        Some("categorical") => engine_ml::UnivariateLabelType::Categorical,
                        Some("continuous") => engine_ml::UnivariateLabelType::Continuous,
                        _ => return Err(ml_err("UnivariateFeatureSelector needs labelType (categorical or continuous)")),
                    })
                    .with_selection_mode(match param_string(params, "selectionMode").as_deref() {
                        Some("percentile") => engine_ml::UnivariateSelectionMode::Percentile,
                        Some("fpr") => engine_ml::UnivariateSelectionMode::Fpr,
                        Some("fdr") => engine_ml::UnivariateSelectionMode::Fdr,
                        Some("fwe") => engine_ml::UnivariateSelectionMode::Fwe,
                        _ => engine_ml::UnivariateSelectionMode::NumTopFeatures,
                    });
                if let Some(v) = param_f64(params, "selectionThreshold") {
                    est = est.with_selection_threshold(v).map_err(ml_err)?;
                }
                est = est.with_features_col(input_col.clone()).with_label_col(label_col).with_output_col(output_col.clone());
                VectorFeatureKind::Univariate(est.fit(&vectors, &labels).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.VarianceThresholdSelector" => {
                let mut est = engine_ml::VarianceThresholdSelector::new();
                if let Some(v) = param_f64(params, "varianceThreshold") {
                    est = est.with_variance_threshold(v).map_err(ml_err)?;
                }
                est = est.with_features_col(input_col.clone()).with_output_col(output_col.clone());
                VectorFeatureKind::Variance(est.fit(&vectors).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.RobustScaler" => {
                let mut est = engine_ml::RobustScaler::new().with_input_col(input_col.clone()).with_output_col(output_col.clone());
                let lower = param_f64(params, "lower").unwrap_or(0.25);
                let upper = param_f64(params, "upper").unwrap_or(0.75);
                est = est.with_quantile_range(lower, upper).map_err(ml_err)?;
                if let Some(v) = param_f64(params, "relativeError") {
                    est = est.with_relative_error(v).map_err(ml_err)?;
                }
                if let Some(v) = param_bool(params, "withCentering") {
                    est = est.with_centering(v);
                }
                if let Some(v) = param_bool(params, "withScaling") {
                    est = est.with_scaling(v);
                }
                VectorFeatureKind::Robust(est.fit(&vectors).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.VectorIndexer" => {
                let mut est = engine_ml::VectorIndexer::new().with_input_col(input_col.clone()).with_output_col(output_col.clone());
                if let Some(v) = param_usize(params, "maxCategories") {
                    est = est.with_max_categories(v).map_err(ml_err)?;
                }
                est = est.with_handle_invalid(match param_string(params, "handleInvalid").as_deref() {
                    Some("skip") => engine_ml::VectorIndexerHandleInvalid::Skip,
                    Some("keep") => engine_ml::VectorIndexerHandleInvalid::Keep,
                    _ => engine_ml::VectorIndexerHandleInvalid::Error,
                });
                VectorFeatureKind::Indexer(est.fit(&vectors).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.MinHashLSH" => {
                let mut est = engine_ml::MinHashLSH::new().with_input_col(input_col.clone()).with_output_col(output_col.clone());
                if let Some(v) = param_usize(params, "numHashTables") {
                    est = est.with_num_hash_tables(v).map_err(ml_err)?;
                }
                if let Some(seed) = seed {
                    est = est.with_seed(seed);
                }
                VectorFeatureKind::MinHash(est.fit(&vectors).map_err(ml_err)?)
            }
            "org.apache.spark.ml.feature.BucketedRandomProjectionLSH" => {
                let mut est = engine_ml::BucketedRandomProjectionLSH::new().with_input_col(input_col.clone()).with_output_col(output_col.clone());
                if let Some(v) = param_f64(params, "bucketLength") {
                    est = est.with_bucket_length(v).map_err(ml_err)?;
                }
                if let Some(v) = param_usize(params, "numHashTables") {
                    est = est.with_num_hash_tables(v).map_err(ml_err)?;
                }
                if let Some(seed) = seed {
                    est = est.with_seed(seed);
                }
                VectorFeatureKind::Brp(est.fit(&vectors).map_err(ml_err)?)
            }
            other => return Err(ml_err(format!("not a vector feature estimator: {other}"))),
        };
        Ok(Self { kind, input_col, output_col, num_features })
    }

    /// Output column for the vectors, plus the kept row indices when
    /// rows are dropped (VectorIndexer handleInvalid=skip).
    fn transform(&self, vectors: &[MlVector]) -> Result<(Option<Vec<usize>>, ArrayRef), ConnectError> {
        let dense = |rows: Vec<MlVector>| dense_vector_udt_array(&rows.iter().map(MlVector::to_dense).collect::<Vec<_>>());
        let hashes_column = |rows: Vec<Vec<MlVector>>| -> ArrayRef {
            let lengths: Vec<usize> = rows.iter().map(Vec::len).collect();
            let flat: Vec<Vec<f64>> = rows.into_iter().flatten().map(|v| v.to_dense()).collect();
            let values = dense_vector_udt_array(&flat);
            Arc::new(ListArray::new(
                Arc::new(Field::new("element", values.data_type().clone(), true)),
                datafusion::arrow::buffer::OffsetBuffer::from_lengths(lengths),
                values,
                None,
            ))
        };
        Ok(match &self.kind {
            VectorFeatureKind::ChiSq(m) => (None, dense(m.transform_column(vectors).map_err(ml_err)?)),
            VectorFeatureKind::Univariate(m) => (None, dense(m.transform_column(vectors).map_err(ml_err)?)),
            VectorFeatureKind::Variance(m) => (None, dense(m.transform_column(vectors).map_err(ml_err)?)),
            VectorFeatureKind::Robust(m) => (
                None,
                dense(vectors.iter().map(|v| m.transform(v)).collect::<Result<Vec<_>, _>>().map_err(ml_err)?),
            ),
            VectorFeatureKind::Indexer(m) => {
                let rows = m.transform_column(vectors).map_err(ml_err)?;
                let kept: Vec<usize> = rows.iter().enumerate().filter(|(_, r)| r.is_some()).map(|(i, _)| i).collect();
                let all = kept.len() == rows.len();
                let column = dense(rows.into_iter().flatten().collect());
                (if all { None } else { Some(kept) }, column)
            }
            VectorFeatureKind::MinHash(m) => {
                if vectors.iter().any(|v| v.to_dense().iter().all(|x| *x == 0.0)) {
                    // Spark's LSHModel UDF: require(numNonzeros > 0).
                    return Err(ConnectError::UnsupportedPlan(
                        "[_JVM_EXCEPTION:org.apache.spark.SparkException] [FAILED_EXECUTE_UDF] User defined function (`LSHModel$$Lambda`: (struct<type:tinyint,size:int,indices:array<int>,values:array<double>>) => array<struct<type:tinyint,size:int,indices:array<int>,values:array<double>>>) failed due to: java.lang.IllegalArgumentException: requirement failed: Must have at least 1 non zero entry. SQLSTATE: 39000".into(),
                    ));
                }
                (None, hashes_column(vectors.iter().map(|v| m.transform(v)).collect()))
            }
            VectorFeatureKind::Brp(m) => (
                None,
                hashes_column(vectors.iter().map(|v| m.transform(v)).collect::<Result<Vec<_>, _>>().map_err(ml_err)?),
            ),
        })
    }

    fn save(&self, path: &std::path::Path) -> Result<(), ConnectError> {
        match &self.kind {
            VectorFeatureKind::ChiSq(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::Univariate(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::Variance(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::Robust(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::Indexer(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::MinHash(m) => m.save(path).map_err(ml_err),
            VectorFeatureKind::Brp(m) => m.save(path).map_err(ml_err),
        }
    }

    fn load(class: &str, path: &std::path::Path) -> Result<Self, ConnectError> {
        let (kind, input_col, output_col, num_features) = match class {
            "org.apache.spark.ml.feature.ChiSqSelectorModel" => {
                let m = engine_ml::ChiSqSelectorModel::load(path).map_err(ml_err)?;
                let cols = (m.features_col().to_string(), m.output_col().to_string(), m.input_dimension());
                (VectorFeatureKind::ChiSq(m), cols.0, cols.1, cols.2)
            }
            "org.apache.spark.ml.feature.UnivariateFeatureSelectorModel" => {
                let m = engine_ml::UnivariateFeatureSelectorModel::load(path).map_err(ml_err)?;
                let cols = (m.features_col().to_string(), m.output_col().to_string(), m.input_dimension());
                (VectorFeatureKind::Univariate(m), cols.0, cols.1, cols.2)
            }
            "org.apache.spark.ml.feature.VarianceThresholdSelectorModel" => {
                let m = engine_ml::VarianceThresholdSelectorModel::load(path).map_err(ml_err)?;
                let cols = (m.features_col().to_string(), m.output_col().to_string(), m.input_dimension());
                (VectorFeatureKind::Variance(m), cols.0, cols.1, cols.2)
            }
            "org.apache.spark.ml.feature.RobustScalerModel" => {
                let m = engine_ml::RobustScalerModel::load(path).map_err(ml_err)?;
                let cols = (m.input_col().to_string(), m.output_col().to_string(), m.medians().len());
                (VectorFeatureKind::Robust(m), cols.0, cols.1, cols.2)
            }
            "org.apache.spark.ml.feature.VectorIndexerModel" => {
                let m = engine_ml::VectorIndexerModel::load(path).map_err(ml_err)?;
                let cols = (m.input_col().to_string(), m.output_col().to_string(), m.num_features());
                (VectorFeatureKind::Indexer(m), cols.0, cols.1, cols.2)
            }
            "org.apache.spark.ml.feature.MinHashLSHModel" => {
                let m = engine_ml::MinHashLSHModel::load(path).map_err(ml_err)?;
                let cols = (m.input_col().to_string(), m.output_col().to_string());
                (VectorFeatureKind::MinHash(m), cols.0, cols.1, 0)
            }
            "org.apache.spark.ml.feature.BucketedRandomProjectionLSHModel" => {
                let m = engine_ml::BucketedRandomProjectionLSHModel::load(path).map_err(ml_err)?;
                let cols = (m.input_col().to_string(), m.output_col().to_string());
                (VectorFeatureKind::Brp(m), cols.0, cols.1, 0)
            }
            other => return Err(ml_err(format!("not a vector feature model: {other}"))),
        };
        Ok(Self { kind, input_col, output_col, num_features })
    }
}

/// VectorUDT storage column keeping sparse vectors sparse (type 0).
fn ml_vectors_array(rows: &[MlVector]) -> ArrayRef {
    use datafusion::arrow::array::{Int32Builder, ListBuilder, Float64Builder};
    let mut types = Vec::with_capacity(rows.len());
    let mut sizes = Vec::with_capacity(rows.len());
    let mut indices = ListBuilder::new(Int32Builder::new())
        .with_field(Arc::new(Field::new("element", ArrowDataType::Int32, false)));
    let mut values = ListBuilder::new(Float64Builder::new())
        .with_field(Arc::new(Field::new("element", ArrowDataType::Float64, false)));
    for row in rows {
        match row {
            MlVector::Sparse(sparse) => {
                types.push(0_i8);
                sizes.push(Some(sparse.size() as i32));
                indices.values().append_slice(&sparse.indices().iter().map(|i| *i as i32).collect::<Vec<_>>());
                indices.append(true);
                values.values().append_slice(sparse.values());
                values.append(true);
            }
            MlVector::Dense(dense) => {
                types.push(1_i8);
                sizes.push(None);
                indices.append(false);
                values.values().append_slice(dense);
                values.append(true);
            }
        }
    }
    let indices = indices.finish();
    let values = values.finish();
    Arc::new(StructArray::from(vec![
        (Arc::new(Field::new("type", ArrowDataType::Int8, false)), Arc::new(Int8Array::from(types)) as ArrayRef),
        (Arc::new(Field::new("size", ArrowDataType::Int32, true)), Arc::new(Int32Array::from(sizes)) as ArrayRef),
        (Arc::new(Field::new("indices", indices.data_type().clone(), true)), Arc::new(indices) as ArrayRef),
        (Arc::new(Field::new("values", values.data_type().clone(), true)), Arc::new(values) as ArrayRef),
    ]))
}

/// `array<string>` literal (ML params such as `inputCols`).
#[allow(deprecated)]
fn string_list_literal(values: &[&str]) -> proto::expression::Literal {
    use proto::expression::literal::{Array, LiteralType};
    proto::expression::Literal {
        data_type: None,
        literal_type: Some(LiteralType::Array(Array {
            element_type: Some(crate::server::arrow_type_to_connect(&ArrowDataType::Utf8)),
            elements: values
                .iter()
                .map(|v| proto::expression::Literal {
                    data_type: None,
                    literal_type: Some(LiteralType::String(v.to_string())),
                })
                .collect(),
        })),
    }
}

/// Diagonal of the inverse of a symmetric positive definite matrix
/// (Gauss-Jordan with partial pivoting); `None` when singular.
fn inverse_diagonal(mut a: Vec<Vec<f64>>) -> Option<Vec<f64>> {
    let n = a.len();
    let mut inv: Vec<Vec<f64>> = (0..n).map(|i| (0..n).map(|j| f64::from(u8::from(i == j))).collect()).collect();
    for col in 0..n {
        let pivot = (col..n).max_by(|x, y| a[*x][col].abs().total_cmp(&a[*y][col].abs()))?;
        if a[pivot][col].abs() < 1e-300 {
            return None;
        }
        a.swap(col, pivot);
        inv.swap(col, pivot);
        let scale = a[col][col];
        for j in 0..n {
            a[col][j] /= scale;
            inv[col][j] /= scale;
        }
        for row in 0..n {
            if row != col {
                let factor = a[row][col];
                if factor != 0.0 {
                    for j in 0..n {
                        a[row][j] -= factor * a[col][j];
                        inv[row][j] -= factor * inv[col][j];
                    }
                }
            }
        }
    }
    Some((0..n).map(|i| inv[i][i]).collect())
}
