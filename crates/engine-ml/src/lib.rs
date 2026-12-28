//! JVM-independent foundations for Spark ML feature data in Rust.
//!
//! This crate starts with Spark's `org.apache.spark.ml.linalg.Vector` and
//! `VectorUDT` contract and includes local Rust algorithm cores such as Imputer,
//! Binarizer, DCT, IDF, KMeans, PCA, MaxAbsScaler, MinMaxScaler, Normalizer, StandardScaler,
//! ElementwiseProduct, CountVectorizer, HashingTF, OneHotEncoder, Tokenizer, NGram, RegexTokenizer,
//! PolynomialExpansion, StopWordsRemover, VectorAssembler, VectorSizeHint, and
//! VectorIndexer, Interaction, and Multinomial Naive Bayes.
//! It does not yet implement the Spark DataFrame transformer/estimator API or
//! Spark ML persistence formats.

use std::fmt;

mod lbfgs;
mod kmeans_parallel;
mod aft;
mod als;
mod binarizer;
mod binary_classification_evaluator;
mod bisecting_kmeans;
mod bucketizer;
mod chi_sq_selector;
mod clustering_evaluator;
mod count_vectorizer;
mod dataframe_ml;
mod dct;
mod decision_tree;
pub mod distributed;
mod elementwise_product;
mod feature_hasher;
mod fm;
mod fpgrowth;
mod gaussian_mixture;
mod gbt;
mod glr;
mod hashing_tf;
mod idf;
mod image_schema;
mod imputer;
mod index_to_string;
mod interaction;
mod isotonic_regression;
mod lda;
mod linear_regression;
mod linear_svc;
mod locale;
mod logistic_regression;
mod lsh;
mod max_abs_scaler;
mod mlp;
mod multiclass_evaluator;
mod multilabel_evaluator;
mod normalizer;
mod one_hot_encoder;
mod one_vs_rest;
mod pca;
mod pic;
mod pipeline;
mod polynomial_expansion;
mod prefix_span;
mod quantile_discretizer;
mod r_formula;
mod random_forest;
mod ranking_evaluator;
mod rdd_utilities;
mod regex_tokenizer;
mod regression_evaluator;
mod robust_scaler;
mod sql_transformer;
mod statistics;
mod stop_words_remover;
mod string_indexer;
mod target_encoder;
mod text_features;
mod tuning;
mod univariate_feature_selector;
mod variance_threshold_selector;
mod vector_assembler;
mod vector_indexer;
mod vector_size_hint;
mod vector_slicer;
mod word2vec;
pub use aft::{AFTSurvivalRegression, AFTSurvivalRegressionModel, AftError};
pub use als::{ALS, ALSError, ALSModel, Rating, Recommendation};
pub use binarizer::{Binarizer, BinarizerError};
pub use binary_classification_evaluator::{
    BinaryClassificationEvaluatorError, BinaryClassificationMetrics, BinaryCurves,
};
pub use bisecting_kmeans::{
    BisectingDistanceMeasure, BisectingKMeans, BisectingKMeansConfig, BisectingKMeansError,
    BisectingKMeansModel, MAX_LOCAL_BKM_CLUSTERS, MAX_LOCAL_BKM_DIMENSIONS,
    MAX_LOCAL_BKM_ITERATIONS, MAX_LOCAL_BKM_ROWS,
};
pub use bucketizer::{Bucketizer, BucketizerError, BucketizerHandleInvalid};
pub use chi_sq_selector::{
    ChiSqSelector, ChiSqSelectorError, ChiSqSelectorModel, ChiSqSelectorType,
};
pub use clustering_evaluator::{
    ClusteringDistance, ClusteringEvaluator, ClusteringEvaluatorError, ClusteringExample,
    MAX_CLUSTER_FEATURE_CELLS, MAX_LOCAL_CLUSTERING_ROWS, MAX_SILHOUETTE_OPERATIONS,
};
pub use count_vectorizer::{CountVectorizer, CountVectorizerError, CountVectorizerModel};
pub use dataframe_ml::{
    DataFrameMlError, DataFramePipeline, DataFramePipelineModel, DfEstimator, DfTransformer,
    LinearRegressionEstimator, LogisticRegressionEstimator, MinMaxScalerEstimator, MlColumn,
    MlDataFrame, NormalizerStage, PipelineStage, RFormulaEstimator, StandardScalerEstimator,
    StringIndexerEstimator, VectorAssemblerStage,
};
pub use distributed::{
    KMeansInitPartitionSample, KMeansPartitionStats, LinearRegressionPartitionSummary,
    NaiveBayesPartitionStats,
};
pub use dct::{DCT, DCTError};
pub use decision_tree::{
    DecisionTreeClassificationModel, DecisionTreeClassifier, DecisionTreeError,
    DecisionTreeImpurity, DecisionTreeRegressionModel, DecisionTreeRegressor, MAX_LOCAL_TREE_CELLS,
    MAX_LOCAL_TREE_CLASSES, MAX_LOCAL_TREE_NODES, MAX_LOCAL_TREE_ROWS, MAX_LOCAL_TREE_WORK,
};
pub use elementwise_product::{ElementwiseProduct, ElementwiseProductError};
pub use feature_hasher::{FeatureHasher, FeatureHasherError, FeatureHasherValue};
pub use fm::{FMClassificationModel, FMClassifier, FMRegressionModel, FMRegressor, FmError};
pub use fpgrowth::{
    read_fpgrowth_model, write_fpgrowth_model, AssociationRule, FPGrowth, FPGrowthError, FPGrowthModel,
    FpGrowthPersisted, FrequentItemset,
};
pub use gaussian_mixture::{
    GaussianCovariance, GaussianMixture, GaussianMixtureConfig, GaussianMixtureError,
    GaussianMixtureModel, MAX_LOCAL_GMM_CELLS, MAX_LOCAL_GMM_DIMENSIONS, MAX_LOCAL_GMM_ITERATIONS,
    MAX_LOCAL_GMM_ROWS,
};
pub use gbt::{GBTClassificationModel, GBTClassifier, GBTRegressionModel, GBTRegressor, GbtError};
pub use glr::{
    GeneralizedLinearRegression, GeneralizedLinearRegressionModel, GlrError, GlrFamily, GlrLink,
};
pub use hashing_tf::{HashingTF, HashingTFError, HashingTerm, murmur3_hash};
pub use idf::{IDF, IDFError, IDFModel};
pub use image_schema::{
    ImageData, ImageSchemaError, MODE_BGR, MODE_BGRA, MODE_GRAYSCALE, MODE_UNDEFINED,
    jpeg_dimensions, mode_for_channels, ocv_types, read_image, read_png,
};
pub use imputer::{ImputationStrategy, Imputer, ImputerError, ImputerModel};
pub use index_to_string::{IndexToString, IndexToStringError};
pub use interaction::{Interaction, InteractionError, InteractionInput};
pub use isotonic_regression::{
    IsotonicRegression, IsotonicRegressionError, IsotonicRegressionModel,
};
pub use lda::{LDA, LdaError, LocalLDAModel};
pub use linear_regression::{LinearRegression, LinearRegressionError, LinearRegressionModel};
pub use linear_svc::{LinearSVC, LinearSVCModel, LinearSvcError};
pub use logistic_regression::{
    LogisticRegression, LogisticRegressionConfig, LogisticRegressionError, LogisticRegressionModel,
    MulticlassLogisticRegressionModel,
};
pub use lsh::{
    BucketedRandomProjectionLSH, BucketedRandomProjectionLSHModel, LshError, LshNearestNeighbor,
    LshNeighborPair, MinHashLSH, MinHashLSHModel,
};
pub use max_abs_scaler::{MaxAbsScaler, MaxAbsScalerError, MaxAbsScalerModel};
pub use mlp::{MlpError, MultilayerPerceptronClassificationModel, MultilayerPerceptronClassifier};
pub use multiclass_evaluator::{MulticlassClassificationError, MulticlassClassificationMetrics};
pub use multilabel_evaluator::{
    MultilabelClassificationError, MultilabelClassificationMetrics, MultilabelExample,
};
pub use normalizer::{Normalizer, NormalizerError};
pub use one_hot_encoder::{
    OneHotEncoder, OneHotEncoderError, OneHotEncoderHandleInvalid, OneHotEncoderModel,
};
pub use one_vs_rest::{
    OneVsRest, OneVsRestBaseClassifier, OneVsRestError, OneVsRestModel, OneVsRestSubModel,
};
pub use pca::{PCA, PCAError, PCAModel};
pub use pic::{PicError, PicInitMode, PowerIterationClustering};
pub use pipeline::{Pipeline, PipelineError, PipelineModel};
pub use polynomial_expansion::{PolynomialExpansion, PolynomialExpansionError};
pub use prefix_span::{
    FrequentSequence, MAX_LOCAL_FREQUENT_PATTERNS, MAX_LOCAL_INPUT_ITEMS,
    MAX_LOCAL_RECURSIVE_POSITIONS, MAX_LOCAL_SEARCH_STEPS, PrefixSpan, PrefixSpanError,
    PrefixSpanModel,
};
pub use quantile_discretizer::{
    QuantileDiscretizer, QuantileDiscretizerError, QuantileDiscretizerHandleInvalid,
    QuantileDiscretizerModel,
};
pub use r_formula::{FormulaColumn, RFormula, RFormulaError, RFormulaModel};
pub use random_forest::{
    MAX_LOCAL_FOREST_TOTAL_CELLS, MAX_LOCAL_FOREST_TREE_CELLS, MAX_LOCAL_FOREST_TREES,
    RandomForestClassificationModel, RandomForestClassifier, RandomForestError,
    RandomForestRegressionModel, RandomForestRegressor,
};
pub use ranking_evaluator::{RankingEvaluatorError, RankingMetrics, RankingQuery};
pub use rdd_utilities::{
    BinarySample, LabeledPoint, LinearRegressionWithSgd, LogisticRegressionWithLbfgs,
    RddBinaryClassificationMetrics, RddModelError, RddMulticlassMetrics, RddRegressionMetrics,
    StreamingTest, StreamingTestMethod, StreamingTestResult, SvmWithSgd, lbfgs_minimize,
    random_normal_vector, random_poisson_vector, random_uniform_vector, sample_by_key,
    student_t_two_sided_p_value,
};
pub use regex_tokenizer::{RegexTokenizer, RegexTokenizerError};
pub use regression_evaluator::{RegressionEvaluatorError, RegressionMetric, RegressionMetrics};
pub use robust_scaler::{RobustScaler, RobustScalerError, RobustScalerModel};
pub use sql_transformer::{SQLTransformer, SqlTransformerError};
pub use statistics::{
    ChiSquareTestResult, CorrelationMethod, KsDistribution, KsTestResult,
    MultivariateStatisticalSummary, Statistics, StatisticsError, SummarizerMetric,
    SummarizerResult,
};
pub use stop_words_remover::{StopWordsRemover, StopWordsRemoverError};
pub use string_indexer::{
    StringIndexer, StringIndexerError, StringIndexerHandleInvalid, StringIndexerModel,
    StringIndexerOrder,
};
pub use target_encoder::{
    TargetEncoder, TargetEncoderError, TargetEncoderHandleInvalid, TargetEncoderModel, TargetType,
};
pub use text_features::{NGram, TextFeatureError, Tokenizer};
pub use tuning::{
    CrossValidationResult, CrossValidator, ParamGridBuilder, ParamMap, ParamValue,
    TrainValidationSplit, TuningError,
};
pub use univariate_feature_selector::{
    UnivariateFeatureSelector, UnivariateFeatureSelectorError, UnivariateFeatureSelectorModel,
    UnivariateFeatureType, UnivariateLabelType, UnivariateSelectionMode,
};
pub use variance_threshold_selector::{
    VarianceThresholdSelector, VarianceThresholdSelectorError, VarianceThresholdSelectorModel,
};
pub use vector_assembler::{
    VectorAssembler, VectorAssemblerError, VectorAssemblerHandleInvalid, VectorAssemblerValue,
};
pub use vector_indexer::{
    VectorIndexer, VectorIndexerError, VectorIndexerHandleInvalid, VectorIndexerModel,
};
pub use vector_size_hint::{VectorSizeHint, VectorSizeHintError, VectorSizeHintHandleInvalid};
pub use vector_slicer::{VectorSlicer, VectorSlicerError};
pub use word2vec::{Word2Vec, Word2VecError, Word2VecModel};

/// Dense or sparse vector used by Spark ML's `mllib.linalg` API.
#[derive(Clone, Debug, PartialEq)]
pub enum MlVector {
    Dense(Vec<f64>),
    Sparse(SparseVector),
}

/// Validated sparse payload. Its fields are private so an invalid index layout
/// cannot be constructed outside this crate.
#[derive(Clone, Debug, PartialEq)]
pub struct SparseVector {
    size: usize,
    indices: Vec<usize>,
    values: Vec<f64>,
}

impl SparseVector {
    pub fn new(size: usize, indices: Vec<usize>, values: Vec<f64>) -> Result<Self, VectorError> {
        if indices.len() != values.len() {
            return Err(VectorError::SparseArrayLengthMismatch {
                indices: indices.len(),
                values: values.len(),
            });
        }
        let mut previous = None;
        for &index in &indices {
            if index >= size {
                return Err(VectorError::SparseIndexOutOfBounds { index, size });
            }
            if let Some(previous) = previous {
                if index <= previous {
                    return Err(VectorError::SparseIndicesNotStrictlyIncreasing {
                        previous,
                        current: index,
                    });
                }
            }
            previous = Some(index);
        }
        Ok(Self {
            size,
            indices,
            values,
        })
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn indices(&self) -> &[usize] {
        &self.indices
    }

    pub fn values(&self) -> &[f64] {
        &self.values
    }
}

/// The four-field SQL representation used by Spark's `VectorUDT`.
///
/// `kind` is 0 for sparse and 1 for dense, matching Spark 4.3.0. Dense values
/// leave `size` and `indices` null; sparse values provide all three payload
/// fields.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorUdtValue {
    pub kind: u8,
    pub size: Option<i32>,
    pub indices: Option<Vec<i32>>,
    pub values: Option<Vec<f64>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VectorError {
    SparseArrayLengthMismatch { indices: usize, values: usize },
    SparseIndexOutOfBounds { index: usize, size: usize },
    SparseIndicesNotStrictlyIncreasing { previous: usize, current: usize },
    DimensionMismatch { left: usize, right: usize },
    InvalidPNorm,
    InvalidUdtKind(u8),
    MissingUdtField(&'static str),
    NegativeSize(i32),
    NegativeIndex(i32),
    SizeOutOfRange(usize),
    IndexOutOfRange(usize),
}

impl fmt::Display for VectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SparseArrayLengthMismatch { indices, values } => {
                write!(f, "sparse vector has {indices} indices but {values} values")
            }
            Self::SparseIndexOutOfBounds { index, size } => {
                write!(f, "sparse vector index {index} is outside size {size}")
            }
            Self::SparseIndicesNotStrictlyIncreasing { previous, current } => write!(
                f,
                "sparse vector indices must increase strictly: {previous}, {current}"
            ),
            Self::DimensionMismatch { left, right } => {
                write!(f, "vector dimensions differ: {left} and {right}")
            }
            Self::InvalidPNorm => write!(f, "p-norm requires p > 0 or positive infinity"),
            Self::InvalidUdtKind(kind) => write!(f, "unknown Spark VectorUDT kind {kind}"),
            Self::MissingUdtField(field) => write!(f, "Spark VectorUDT field {field} is null"),
            Self::NegativeSize(size) => write!(f, "Spark VectorUDT size is negative: {size}"),
            Self::NegativeIndex(index) => write!(f, "Spark VectorUDT index is negative: {index}"),
            Self::SizeOutOfRange(size) => {
                write!(
                    f,
                    "vector size {size} exceeds Spark's 32-bit VectorUDT range"
                )
            }
            Self::IndexOutOfRange(index) => {
                write!(
                    f,
                    "vector index {index} exceeds Spark's 32-bit VectorUDT range"
                )
            }
        }
    }
}

impl std::error::Error for VectorError {}

/// Errors from the local Rust KMeans algorithm core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KMeansError {
    EmptyInput,
    InvalidClusterCount(usize),
    ClusterCountExceedsSamples {
        clusters: usize,
        samples: usize,
    },
    InvalidMaxIterations(usize),
    InvalidTolerance,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    NonFiniteDistance,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for KMeansError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "KMeans requires at least one input vector"),
            Self::InvalidClusterCount(k) => {
                write!(f, "KMeans cluster count must be positive, received {k}")
            }
            Self::ClusterCountExceedsSamples { clusters, samples } => write!(
                f,
                "KMeans cluster count {clusters} exceeds sample count {samples}"
            ),
            Self::InvalidMaxIterations(iterations) => write!(
                f,
                "KMeans max_iterations must be positive, received {iterations}"
            ),
            Self::InvalidTolerance => {
                write!(f, "KMeans tolerance must be finite and non-negative")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "KMeans sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => write!(
                f,
                "KMeans sample {sample} contains a non-finite value at index {index}"
            ),
            Self::NonFiniteDistance => write!(f, "KMeans squared distance overflowed"),
            Self::Vector(error) => write!(f, "KMeans vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "KMeans persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for KMeansError {}

/// Errors from the local Rust MinMaxScaler algorithm core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MinMaxScalerError {
    EmptyInput,
    InvalidRange,
    InvalidStatistics,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    NonFiniteFeatureRange {
        index: usize,
    },
    NonFiniteOutput {
        index: usize,
    },
    Persistence(String),
}

impl fmt::Display for MinMaxScalerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "MinMaxScaler requires at least one input vector"),
            Self::InvalidRange => {
                write!(f, "MinMaxScaler output range must be finite and increasing")
            }
            Self::InvalidStatistics => write!(f, "MinMaxScaler statistics are invalid"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "MinMaxScaler sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => write!(
                f,
                "MinMaxScaler sample {sample} contains a non-finite value at index {index}"
            ),
            Self::NonFiniteFeatureRange { index } => {
                write!(f, "MinMaxScaler feature range at index {index} overflowed")
            }
            Self::NonFiniteOutput { index } => write!(
                f,
                "MinMaxScaler transformed value at index {index} is not finite"
            ),
            Self::Persistence(detail) => {
                write!(f, "MinMaxScaler persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for MinMaxScalerError {}

/// Errors from the local Rust StandardScaler algorithm core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StandardScalerError {
    EmptyInput,
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    NonFiniteStatistics {
        index: usize,
    },
    InvalidStatistics,
    NonFiniteOutput {
        index: usize,
    },
    Persistence(String),
}

impl fmt::Display for StandardScalerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "StandardScaler requires at least one input vector"),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "StandardScaler sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => write!(
                f,
                "StandardScaler sample {sample} contains a non-finite value at index {index}"
            ),
            Self::NonFiniteStatistics { index } => write!(
                f,
                "StandardScaler statistics for feature {index} are not finite"
            ),
            Self::InvalidStatistics => write!(f, "StandardScaler statistics are invalid"),
            Self::NonFiniteOutput { index } => write!(
                f,
                "StandardScaler transformed value at index {index} is not finite"
            ),
            Self::Persistence(detail) => {
                write!(f, "StandardScaler persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for StandardScalerError {}

/// Local configuration for the Rust MinMaxScaler algorithm core.
///
/// This is not Spark's DataFrame `Estimator`; it only carries the output range
/// for fitting over a slice of [`MlVector`] values.
#[derive(Clone, Debug, PartialEq)]
pub struct MinMaxScaler {
    uid: String,
    input_col: String,
    output_col: String,
    min: f64,
    max: f64,
}

impl MinMaxScaler {
    /// Create a scaler for a finite, strictly increasing output range.
    pub fn new(min: f64, max: f64) -> Result<Self, MinMaxScalerError> {
        let width = max - min;
        if !min.is_finite() || !max.is_finite() || !width.is_finite() || width <= 0.0 {
            return Err(MinMaxScalerError::InvalidRange);
        }
        Ok(Self {
            uid: string_indexer::generate_ml_uid("MinMaxScaler"),
            input_col: "features".to_string(),
            output_col: "scaled".to_string(),
            min,
            max,
        })
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    /// Fit per-feature minima and maxima over local dense or sparse vectors.
    pub fn fit(self, vectors: &[MlVector]) -> Result<FittedMinMaxScaler, MinMaxScalerError> {
        let Some(first) = vectors.first() else {
            return Err(MinMaxScalerError::EmptyInput);
        };
        let dimension = first.size();
        let mut minima = vec![f64::INFINITY; dimension];
        let mut maxima = vec![f64::NEG_INFINITY; dimension];
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(MinMaxScalerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            for (index, value) in vector.to_dense().into_iter().enumerate() {
                if !value.is_finite() {
                    return Err(MinMaxScalerError::NonFiniteInput { sample, index });
                }
                minima[index] = minima[index].min(value);
                maxima[index] = maxima[index].max(value);
            }
        }
        for index in 0..dimension {
            if !(maxima[index] - minima[index]).is_finite() {
                return Err(MinMaxScalerError::NonFiniteFeatureRange { index });
            }
        }
        Ok(FittedMinMaxScaler {
            uid: self.uid.clone(),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            minima,
            maxima,
            output_min: self.min,
            output_max: self.max,
        })
    }

    /// Build a model from per-coordinate extrema reduced by a distributed query.
    pub fn fit_from_min_max(
        self,
        minima: Vec<f64>,
        maxima: Vec<f64>,
    ) -> Result<FittedMinMaxScaler, MinMaxScalerError> {
        if minima.is_empty() || minima.len() != maxima.len() {
            return Err(MinMaxScalerError::InvalidStatistics);
        }
        for (index, (&minimum, &maximum)) in minima.iter().zip(&maxima).enumerate() {
            if !minimum.is_finite()
                || !maximum.is_finite()
                || minimum > maximum
                || !(maximum - minimum).is_finite()
            {
                return Err(MinMaxScalerError::NonFiniteFeatureRange { index });
            }
        }
        Ok(FittedMinMaxScaler {
            uid: self.uid,
            input_col: self.input_col,
            output_col: self.output_col,
            minima,
            maxima,
            output_min: self.min,
            output_max: self.max,
        })
    }
}

/// Fitted local MinMaxScaler state over [`MlVector`] values.
///
/// Fitted MinMaxScaler state. Save/load use Spark's on-disk model layout
/// (metadata JSON plus a `data` parquet with the min/max vectors).
#[derive(Clone, Debug, PartialEq)]
pub struct FittedMinMaxScaler {
    uid: String,
    input_col: String,
    output_col: String,
    minima: Vec<f64>,
    maxima: Vec<f64>,
    output_min: f64,
    output_max: f64,
}

impl FittedMinMaxScaler {
    pub fn minima(&self) -> &[f64] {
        &self.minima
    }

    pub fn maxima(&self) -> &[f64] {
        &self.maxima
    }

    /// Scale one vector. Constant features map to the output-range midpoint,
    /// matching Spark's documented MinMaxScaler formula.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, MinMaxScalerError> {
        if vector.size() != self.minima.len() {
            return Err(MinMaxScalerError::DimensionMismatch {
                sample: 0,
                expected: self.minima.len(),
                actual: vector.size(),
            });
        }
        let width = self.output_max - self.output_min;
        let mut transformed = Vec::with_capacity(vector.size());
        for (index, value) in vector.to_dense().into_iter().enumerate() {
            if !value.is_finite() {
                return Err(MinMaxScalerError::NonFiniteInput { sample: 0, index });
            }
            let feature_width = self.maxima[index] - self.minima[index];
            let scaled = if feature_width == 0.0 {
                self.output_min + width * 0.5
            } else {
                (value - self.minima[index]) / feature_width * width + self.output_min
            };
            if !scaled.is_finite() {
                return Err(MinMaxScalerError::NonFiniteOutput { index });
            }
            transformed.push(scaled);
        }
        Ok(MlVector::Dense(transformed))
    }

    pub fn transform_all(&self, vectors: &[MlVector]) -> Result<Vec<MlVector>, MinMaxScalerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

/// Local configuration for a Rust StandardScaler core over [`MlVector`].
///
/// Defaults match Spark ML: no mean centering and unit-standard-deviation
/// scaling enabled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandardScaler {
    uid: String,
    input_col: String,
    output_col: String,
    with_mean: bool,
    with_std: bool,
}

impl Default for StandardScaler {
    fn default() -> Self {
        Self {
            uid: string_indexer::generate_ml_uid("StandardScaler"),
            input_col: "features".to_string(),
            output_col: "scaled".to_string(),
            with_mean: false,
            with_std: true,
        }
    }
}

impl StandardScaler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_input_col(mut self, input_col: impl Into<String>) -> Self {
        self.input_col = input_col.into();
        self
    }

    pub fn with_output_col(mut self, output_col: impl Into<String>) -> Self {
        self.output_col = output_col.into();
        self
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn with_mean(mut self, with_mean: bool) -> Self {
        self.with_mean = with_mean;
        self
    }

    pub fn with_std(mut self, with_std: bool) -> Self {
        self.with_std = with_std;
        self
    }

    pub fn fit(self, vectors: &[MlVector]) -> Result<FittedStandardScaler, StandardScalerError> {
        let Some(first) = vectors.first() else {
            return Err(StandardScalerError::EmptyInput);
        };
        let dimension = first.size();
        let mut means = vec![0.0; dimension];
        let mut sum_squares = vec![0.0; dimension];
        let mut count = 0u64;
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(StandardScalerError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            count += 1;
            for (index, value) in vector.to_dense().into_iter().enumerate() {
                if !value.is_finite() {
                    return Err(StandardScalerError::NonFiniteInput { sample, index });
                }
                let delta = value - means[index];
                means[index] += delta / count as f64;
                let delta_after = value - means[index];
                sum_squares[index] += delta * delta_after;
                if !means[index].is_finite() || !sum_squares[index].is_finite() {
                    return Err(StandardScalerError::NonFiniteStatistics { index });
                }
            }
        }

        let mut standard_deviations = Vec::with_capacity(dimension);
        for (index, sum_square) in sum_squares.into_iter().enumerate() {
            // Spark's ML summarizer uses corrected (sample) variance.
            let variance = if count > 1 {
                sum_square / (count - 1) as f64
            } else {
                0.0
            };
            let std = variance.max(0.0).sqrt();
            if !std.is_finite() {
                return Err(StandardScalerError::NonFiniteStatistics { index });
            }
            standard_deviations.push(std);
        }
        Ok(FittedStandardScaler {
            uid: self.uid.clone(),
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
            means,
            standard_deviations,
            with_mean: self.with_mean,
            with_std: self.with_std,
        })
    }

    /// Build a model from per-coordinate mean/sample-standard-deviation
    /// statistics reduced by a distributed query.
    pub fn fit_from_mean_std(
        self,
        means: Vec<f64>,
        standard_deviations: Vec<f64>,
    ) -> Result<FittedStandardScaler, StandardScalerError> {
        if means.is_empty() || means.len() != standard_deviations.len() {
            return Err(StandardScalerError::InvalidStatistics);
        }
        for (index, (&mean, &standard_deviation)) in
            means.iter().zip(&standard_deviations).enumerate()
        {
            if !mean.is_finite() || !standard_deviation.is_finite() || standard_deviation < 0.0 {
                return Err(StandardScalerError::NonFiniteStatistics { index });
            }
        }
        Ok(FittedStandardScaler {
            uid: self.uid,
            input_col: self.input_col,
            output_col: self.output_col,
            means,
            standard_deviations,
            with_mean: self.with_mean,
            with_std: self.with_std,
        })
    }
}

/// Fitted local StandardScaler statistics and vector transformation.
///
/// Fitted StandardScaler state. Save/load use Spark's on-disk model layout
/// (metadata JSON plus a `data` parquet with the mean/std vectors).
#[derive(Clone, Debug, PartialEq)]
pub struct FittedStandardScaler {
    uid: String,
    input_col: String,
    output_col: String,
    means: Vec<f64>,
    standard_deviations: Vec<f64>,
    with_mean: bool,
    with_std: bool,
}

impl FittedStandardScaler {
    pub fn means(&self) -> &[f64] {
        &self.means
    }

    pub fn standard_deviations(&self) -> &[f64] {
        &self.standard_deviations
    }

    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, StandardScalerError> {
        if vector.size() != self.means.len() {
            return Err(StandardScalerError::DimensionMismatch {
                sample: 0,
                expected: self.means.len(),
                actual: vector.size(),
            });
        }
        let scale_value = |index: usize, value: f64| {
            let centered = if self.with_mean {
                value - self.means[index]
            } else {
                value
            };
            let scaled = if self.with_std {
                if self.standard_deviations[index] == 0.0 {
                    0.0
                } else {
                    centered / self.standard_deviations[index]
                }
            } else {
                centered
            };
            if scaled.is_finite() {
                Ok(scaled)
            } else {
                Err(StandardScalerError::NonFiniteOutput { index })
            }
        };

        match vector {
            MlVector::Dense(values) => values
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    if !value.is_finite() {
                        return Err(StandardScalerError::NonFiniteInput { sample: 0, index });
                    }
                    scale_value(index, *value)
                })
                .collect::<Result<Vec<_>, _>>()
                .map(MlVector::Dense),
            MlVector::Sparse(sparse) if !self.with_mean => {
                let mut values = Vec::with_capacity(sparse.values.len());
                for (&index, &value) in sparse.indices.iter().zip(&sparse.values) {
                    if !value.is_finite() {
                        return Err(StandardScalerError::NonFiniteInput { sample: 0, index });
                    }
                    values.push(scale_value(index, value)?);
                }
                Ok(MlVector::Sparse(SparseVector {
                    size: sparse.size,
                    indices: sparse.indices.clone(),
                    values,
                }))
            }
            MlVector::Sparse(sparse) => {
                let mut dense = vec![0.0; sparse.size];
                for (index, value) in dense.iter_mut().enumerate() {
                    let input = sparse
                        .indices
                        .binary_search(&index)
                        .ok()
                        .map(|position| sparse.values[position])
                        .unwrap_or(0.0);
                    if !input.is_finite() {
                        return Err(StandardScalerError::NonFiniteInput { sample: 0, index });
                    }
                    *value = scale_value(index, input)?;
                }
                Ok(MlVector::Dense(dense))
            }
        }
    }

    pub fn transform_all(
        &self,
        vectors: &[MlVector],
    ) -> Result<Vec<MlVector>, StandardScalerError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

impl From<VectorError> for KMeansError {
    fn from(error: VectorError) -> Self {
        Self::Vector(error)
    }
}

/// Configuration for the local, seeded KMeans algorithm core.
///
/// Initialization uses deterministic KMeans++ sampling. Spark's estimator
/// also includes a DataFrame API, KMeans|| initialization and additional
/// parameter/persistence behavior; those are not represented by this config.

// ---------------------------------------------------------------------------
// Spark ML persistence helpers (metadata JSON + VectorUDT parquet data)
// ---------------------------------------------------------------------------

fn spark_ml_write_metadata(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    spark_ml_write_metadata_with_extra(root, class, uid, param_map, default_map, None)
}

/// Like `spark_ml_write_metadata`, plus extra top-level metadata fields
/// (tree models persist `numFeatures`/`numClasses`/`numTrees` alongside
/// the standard param maps).
fn spark_ml_write_metadata_with_extra(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
    extra: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<(), String> {
    let metadata_dir = root.join("metadata");
    std::fs::create_dir_all(&metadata_dir).map_err(|e| format!("create metadata dir: {e}"))?;
    let timestamp_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let mut metadata = serde_json::json!({
        "class": class,
        "timestamp": timestamp_millis,
        "sparkVersion": "4.3.0",
        "uid": uid,
        "paramMap": param_map,
        "defaultParamMap": default_map,
    });
    if let Some(extra) = extra {
        if let Some(object) = metadata.as_object_mut() {
            object.extend(extra);
        }
    }
    std::fs::write(
        metadata_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.txt"),
        format!("{}\n", metadata.to_string()),
    )
    .map_err(|e| format!("write metadata: {e}"))?;
    std::fs::write(metadata_dir.join("_SUCCESS"), [])
        .map_err(|e| format!("write _SUCCESS: {e}"))?;
    Ok(())
}

/// Write a stateless-transformer model (metadata only, no `data/` dir),
/// matching Spark's `Transformer.save` layout.
fn spark_ml_write_metadata_only(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    spark_ml_write_metadata(root, class, uid, param_map, default_map)
}

/// Write estimator/operator metadata only (no `data/` dir), for
/// Spark Connect `MLCommand.Write` of unfitted operators.
/// Read estimator/operator metadata written by
/// `spark_write_estimator_metadata` (or Spark's MLWriter), merging
/// `defaultParamMap` under `paramMap`.
pub fn spark_read_estimator_metadata(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<(String, serde_json::Map<String, serde_json::Value>), String> {
    spark_ml_read_metadata(root, expected_class)
}

pub fn spark_write_estimator_metadata(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    spark_ml_write_metadata_only(root, class, uid, param_map, default_map)
}

fn spark_ml_write_model(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
    vectors: &[(&str, &[f64])],
) -> Result<(), String> {
    use arrow::array::{ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StructArray};
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir).map_err(|e| format!("create data dir: {e}"))?;
    spark_ml_write_metadata(root, class, uid, param_map, default_map)?;

    let vector_udt_sql_type = |name: &str| {
        serde_json::json!({
            "name": name,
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
        })
    };
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": vectors.iter().map(|(name, _)| vector_udt_sql_type(name)).collect::<Vec<_>>(),
    });
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let struct_fields = vec![
        Field::new("type", arrow::datatypes::DataType::Int8, false),
        Field::new("size", arrow::datatypes::DataType::Int32, true),
        Field::new(
            "indices",
            arrow::datatypes::DataType::List(Arc::new(Field::new(
                "element",
                arrow::datatypes::DataType::Int32,
                false,
            ))),
            true,
        ),
        Field::new(
            "values",
            arrow::datatypes::DataType::List(Arc::new(Field::new(
                "element",
                arrow::datatypes::DataType::Float64,
                false,
            ))),
            true,
        ),
    ];
    let fields: Vec<Field> = vectors
        .iter()
        .map(|(name, _)| {
            Field::new(
                *name,
                arrow::datatypes::DataType::Struct(struct_fields.clone().into()),
                true,
            )
        })
        .collect();
    let schema = Schema::new_with_metadata(fields, schema_metadata);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(vectors.len());
    for (_, values) in vectors {
        let values_array = Float64Array::from(values.to_vec());
        let list_offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
            vec![0_i32, values.len() as i32].into(),
            0,
            2,
        ));
        let values_list = ListArray::new(
            Arc::new(Field::new(
                "element",
                arrow::datatypes::DataType::Float64,
                false,
            )),
            list_offsets,
            Arc::new(values_array) as ArrayRef,
            None,
        );
        let indices_offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
            vec![0_i32, 0_i32].into(),
            0,
            2,
        ));
        let indices_list = ListArray::new(
            Arc::new(Field::new(
                "element",
                arrow::datatypes::DataType::Int32,
                false,
            )),
            indices_offsets,
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(arrow::buffer::NullBuffer::new(
                arrow::buffer::BooleanBuffer::from(vec![false]),
            )),
        );
        columns.push(Arc::new(StructArray::new(
            struct_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(indices_list) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
            ],
            None,
        )));
    }
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), columns)
        .map_err(|e| format!("build data batch: {e}"))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path).map_err(|e| format!("create data file: {e}"))?;
    let row_metadata_json = row_metadata.to_string();
    let writer_properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.version".to_string(),
                Some("4.3.0".to_string()),
            ),
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.sql.parquet.row.metadata".to_string(),
                Some(row_metadata_json),
            ),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
        .map_err(|e| format!("create parquet writer: {e}"))?;
    writer
        .write(&batch)
        .map_err(|e| format!("write parquet: {e}"))?;
    writer
        .close()
        .map_err(|e| format!("close parquet writer: {e}"))?;
    std::fs::write(data_dir.join("_SUCCESS"), []).map_err(|e| format!("write _SUCCESS: {e}"))?;
    Ok(())
}

/// Read `metadata/part-*.txt`, verify the class, and merge
/// `defaultParamMap` under `paramMap`.
fn spark_ml_read_metadata(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<(String, serde_json::Map<String, serde_json::Value>), String> {
    let (uid, params, _) = spark_ml_read_metadata_value(root, expected_class)?;
    Ok((uid, params))
}

/// Like `spark_ml_read_metadata`, also returning the raw metadata JSON
/// (for extra top-level fields such as `numFeatures`).
fn spark_ml_read_metadata_value(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<
    (
        String,
        serde_json::Map<String, serde_json::Value>,
        serde_json::Value,
    ),
    String,
> {
    let metadata_dir = root.join("metadata");
    let mut metadata_files: Vec<_> = std::fs::read_dir(&metadata_dir)
        .map_err(|e| format!("read metadata dir: {e}"))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "txt")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    metadata_files.sort();
    let metadata_path = metadata_files
        .first()
        .ok_or_else(|| "no metadata part file found".to_string())?;
    let metadata_text =
        std::fs::read_to_string(metadata_path).map_err(|e| format!("read metadata: {e}"))?;
    let first_line = metadata_text
        .lines()
        .find(|line| !line.trim().is_empty())
        .ok_or_else(|| "empty metadata".to_string())?;
    let metadata: serde_json::Value =
        serde_json::from_str(first_line).map_err(|e| format!("parse metadata: {e}"))?;
    if metadata.get("class").and_then(|c| c.as_str()) != Some(expected_class) {
        return Err(format!(
            "unexpected model class in {}",
            metadata_path.display()
        ));
    }
    let uid = metadata
        .get("uid")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .unwrap_or_default();
    let mut params = serde_json::Map::new();
    if let Some(defaults) = metadata.get("defaultParamMap").and_then(|v| v.as_object()) {
        params.extend(defaults.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    if let Some(overrides) = metadata.get("paramMap").and_then(|v| v.as_object()) {
        params.extend(overrides.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    Ok((uid, params, metadata))
}

/// Load a stateless-transformer model (metadata only).
fn spark_ml_load_metadata_only(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<(String, serde_json::Map<String, serde_json::Value>), String> {
    spark_ml_read_metadata(root, expected_class)
}

fn spark_ml_load_model(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<
    (
        String,
        serde_json::Map<String, serde_json::Value>,
        Vec<(String, Vec<f64>)>,
    ),
    String,
> {
    use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

    let (uid, params) = spark_ml_read_metadata(root, expected_class)?;

    let data_dir = root.join("data");
    let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
        .map_err(|e| format!("read data dir: {e}"))?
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
        .ok_or_else(|| "no data part file found".to_string())?;
    let file = std::fs::File::open(data_path).map_err(|e| format!("open data file: {e}"))?;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("open parquet: {e}"))?;
    let vectors_result = (|| -> Result<Vec<(String, Vec<f64>)>, String> {
        let mut out: Vec<(String, Vec<f64>)> = Vec::new();
        for batch in reader
            .build()
            .map_err(|e| format!("build parquet reader: {e}"))?
        {
            let batch = batch.map_err(|e| format!("read parquet: {e}"))?;
            if batch.num_rows() == 0 {
                continue;
            }
            for (index, field) in batch.schema().fields().iter().enumerate() {
                let column = batch.column(index);
                let struct_array = column
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| format!("column {} is not a VectorUDT struct", field.name()))?;
                let kind = struct_array
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| "VectorUDT type field is not Int8".to_string())?
                    .value(0);
                let values_list = struct_array
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| "VectorUDT values field is not a list".to_string())?;
                let values = values_list
                    .value(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| "VectorUDT values are not Float64".to_string())?
                    .values()
                    .to_vec();
                let vector = if kind == 1 {
                    values
                } else {
                    let size = struct_array
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| "VectorUDT size field is not Int32".to_string())?
                        .value(0) as usize;
                    let indices = struct_array
                        .column(2)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| "VectorUDT indices field is not a list".to_string())?
                        .value(0);
                    let indices = indices
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .ok_or_else(|| "VectorUDT indices are not Int32".to_string())?;
                    let mut dense = vec![0.0_f64; size];
                    for (i, &value) in values.iter().enumerate() {
                        dense[indices.value(i) as usize] = value;
                    }
                    dense
                };
                out.push((field.name().clone(), vector));
            }
            break;
        }
        if out.is_empty() {
            return Err("no data rows".to_string());
        }
        Ok(out)
    })();
    Ok((uid, params, vectors_result?))
}

/// Write a selector model: metadata plus a single-row data parquet
/// with a `selectedFeatures` array<int> column (Spark selector layout).
pub(crate) fn spark_ml_write_selected_features(
    root: &std::path::Path,
    class: &str,
    uid: &str,
    param_map: serde_json::Map<String, serde_json::Value>,
    default_map: serde_json::Map<String, serde_json::Value>,
    selected: &[usize],
) -> Result<(), String> {
    use arrow::array::{ArrayRef, Int32Array, ListArray};
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    spark_ml_write_metadata(root, class, uid, param_map, default_map)?;
    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir).map_err(|e| format!("create data dir: {e}"))?;
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "selectedFeatures", "type": {"type": "array", "elementType": "integer", "containsNull": false}, "nullable": true, "metadata": {}}
        ]
    });
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let schema = Schema::new_with_metadata(
        vec![Field::new(
            "selectedFeatures",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            true,
        )],
        schema_metadata,
    );
    let selected_i32: Vec<i32> = selected.iter().map(|v| *v as i32).collect();
    let list = ListArray::new(
        Arc::new(Field::new("element", DataType::Int32, false)),
        OffsetBuffer::new(ScalarBuffer::new(
            vec![0_i32, selected_i32.len() as i32].into(),
            0,
            2,
        )),
        Arc::new(Int32Array::from(selected_i32)) as ArrayRef,
        None,
    );
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(list) as ArrayRef])
        .map_err(|e| format!("build data batch: {e}"))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path).map_err(|e| format!("create data file: {e}"))?;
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
        .map_err(|e| format!("create parquet writer: {e}"))?;
    writer
        .write(&batch)
        .map_err(|e| format!("write parquet: {e}"))?;
    writer
        .close()
        .map_err(|e| format!("close parquet writer: {e}"))?;
    std::fs::write(data_dir.join("_SUCCESS"), []).map_err(|e| format!("write _SUCCESS: {e}"))?;
    Ok(())
}

/// Read a selector model written by `spark_ml_write_selected_features`.
pub(crate) fn spark_ml_read_selected_features(
    root: &std::path::Path,
    expected_class: &str,
) -> Result<
    (
        String,
        serde_json::Map<String, serde_json::Value>,
        Vec<usize>,
    ),
    String,
> {
    use arrow::array::{Array, Int32Array, ListArray};

    let (uid, params) = spark_ml_read_metadata(root, expected_class)?;
    let data_dir = root.join("data");
    let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
        .map_err(|e| format!("read data dir: {e}"))?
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
        .ok_or_else(|| "no data part file found".to_string())?;
    let file = std::fs::File::open(data_path).map_err(|e| format!("open data file: {e}"))?;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("open parquet: {e}"))?;
    let batch = reader
        .build()
        .map_err(|e| format!("build parquet reader: {e}"))?
        .next()
        .ok_or_else(|| "no data rows".to_string())?
        .map_err(|e| format!("read parquet: {e}"))?;
    if batch.num_rows() == 0 {
        return Err("no data rows".to_string());
    }
    let index = batch
        .schema()
        .index_of("selectedFeatures")
        .map_err(|e| format!("missing selectedFeatures column: {e}"))?;
    let list = batch
        .column(index)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| "selectedFeatures is not a list".to_string())?;
    let values = list.value(0);
    let selected: Vec<usize> = values
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| "selectedFeatures entries are not Int32".to_string())?
        .values()
        .iter()
        .map(|v| *v as usize)
        .collect();
    Ok((uid, params, selected))
}

/// Encode Bucketizer splits as Spark's JSON param array: infinities
/// become the strings "-Inf"/"Inf", finite values stay numbers.
pub(crate) fn spark_splits_to_json(splits: &[f64]) -> Vec<serde_json::Value> {
    splits
        .iter()
        .map(|value| {
            if value.is_infinite() {
                if value.is_sign_positive() {
                    serde_json::json!("Inf")
                } else {
                    serde_json::json!("-Inf")
                }
            } else {
                serde_json::json!(value)
            }
        })
        .collect()
}

/// Inverse of `spark_splits_to_json`.
pub(crate) fn spark_splits_from_json(values: &[serde_json::Value]) -> Result<Vec<f64>, String> {
    let mut splits = Vec::with_capacity(values.len());
    for value in values {
        let parsed = match value {
            serde_json::Value::String(text) => match text.as_str() {
                "-Inf" => f64::NEG_INFINITY,
                "Inf" | "+Inf" => f64::INFINITY,
                other => other
                    .parse::<f64>()
                    .map_err(|_| format!("invalid split value {other:?}"))?,
            },
            serde_json::Value::Number(number) => number
                .as_f64()
                .ok_or_else(|| format!("invalid split value {number}"))?,
            other => return Err(format!("invalid split value {other}")),
        };
        splits.push(parsed);
    }
    Ok(splits)
}

impl FittedMinMaxScaler {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn output_min(&self) -> f64 {
        self.output_min
    }

    pub fn output_max(&self) -> f64 {
        self.output_max
    }

    /// Write in Spark 4.3.0's `MinMaxScalerModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), MinMaxScalerError> {
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        param_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(self.output_col.clone()),
        );
        if self.output_min != 0.0 {
            param_map.insert("min".to_string(), serde_json::json!(self.output_min));
        }
        if self.output_max != 1.0 {
            param_map.insert("max".to_string(), serde_json::json!(self.output_max));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("max".to_string(), serde_json::json!(1.0_f64));
        default_map.insert("min".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        spark_ml_write_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.MinMaxScalerModel",
            &self.uid,
            param_map,
            default_map,
            &[
                ("originalMin", self.minima.as_slice()),
                ("originalMax", self.maxima.as_slice()),
            ],
        )
        .map_err(MinMaxScalerError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, MinMaxScalerError> {
        let (uid, params, vectors) = spark_ml_load_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.MinMaxScalerModel",
        )
        .map_err(MinMaxScalerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let number = |key: &str| params.get(key).and_then(|v| v.as_f64());
        let find = |name: &str| {
            vectors
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, values)| values.clone())
                .ok_or_else(|| {
                    MinMaxScalerError::Persistence(format!("missing {name} column in model data"))
                })
        };
        Ok(Self {
            uid: if uid.is_empty() {
                string_indexer::generate_ml_uid("MinMaxScaler")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "scaled".to_string()),
            minima: find("originalMin")?,
            maxima: find("originalMax")?,
            output_min: number("min").unwrap_or(0.0),
            output_max: number("max").unwrap_or(1.0),
        })
    }
}

impl FittedStandardScaler {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn with_mean(&self) -> bool {
        self.with_mean
    }

    pub fn with_std(&self) -> bool {
        self.with_std
    }

    /// Write in Spark 4.3.0's `StandardScalerModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), StandardScalerError> {
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "inputCol".to_string(),
            serde_json::Value::String(self.input_col.clone()),
        );
        param_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(self.output_col.clone()),
        );
        param_map.insert(
            "withMean".to_string(),
            serde_json::Value::Bool(self.with_mean),
        );
        param_map.insert(
            "withStd".to_string(),
            serde_json::Value::Bool(self.with_std),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert("withMean".to_string(), serde_json::Value::Bool(false));
        default_map.insert("withStd".to_string(), serde_json::Value::Bool(true));
        spark_ml_write_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.StandardScalerModel",
            &self.uid,
            param_map,
            default_map,
            &[
                ("std", self.standard_deviations.as_slice()),
                ("mean", self.means.as_slice()),
            ],
        )
        .map_err(StandardScalerError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, StandardScalerError> {
        let (uid, params, vectors) = spark_ml_load_model(
            path.as_ref(),
            "org.apache.spark.ml.feature.StandardScalerModel",
        )
        .map_err(StandardScalerError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let flag = |key: &str, default: bool| {
            params
                .get(key)
                .and_then(|value| value.as_bool())
                .unwrap_or(default)
        };
        let find = |name: &str| {
            vectors
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, values)| values.clone())
                .ok_or_else(|| {
                    StandardScalerError::Persistence(format!("missing {name} column in model data"))
                })
        };
        Ok(Self {
            uid: if uid.is_empty() {
                string_indexer::generate_ml_uid("StandardScaler")
            } else {
                uid
            },
            input_col: text("inputCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "scaled".to_string()),
            means: find("mean")?,
            standard_deviations: find("std")?,
            with_mean: flag("withMean", false),
            with_std: flag("withStd", true),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KMeansDistanceMeasure {
    #[default]
    Euclidean,
    Cosine,
}

impl KMeansDistanceMeasure {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Euclidean => "euclidean",
            Self::Cosine => "cosine",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "euclidean" => Some(Self::Euclidean),
            "cosine" => Some(Self::Cosine),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct KMeansConfig {
    k: usize,
    max_iterations: usize,
    tolerance: f64,
    seed: u64,
    /// Spark's `initMode` is `k-means||` (else `random`) and `initSteps`.
    init_random: bool,
    init_steps: usize,
    /// Partitions the data is split in for Spark's per-partition sampling
    /// (`sc.parallelize` of the rows; Spark's default parallelism).
    partitions: usize,
    distance_measure: KMeansDistanceMeasure,
}

impl KMeansConfig {
    pub fn new(k: usize) -> Result<Self, KMeansError> {
        if k == 0 {
            return Err(KMeansError::InvalidClusterCount(k));
        }
        Ok(Self {
            k,
            max_iterations: 20,
            tolerance: 1e-4,
            seed: 0,
            init_random: false,
            init_steps: 2,
            partitions: 1,
            distance_measure: KMeansDistanceMeasure::Euclidean,
        })
    }

    pub fn with_distance_measure(mut self, measure: KMeansDistanceMeasure) -> Self {
        self.distance_measure = measure;
        self
    }

    pub fn distance_measure(&self) -> KMeansDistanceMeasure {
        self.distance_measure
    }

    /// Spark's `initMode` (`random` or `k-means||`) and `initSteps`.
    pub fn with_init(mut self, random: bool, steps: usize) -> Self {
        self.init_random = random;
        self.init_steps = steps.max(1);
        self
    }

    pub fn with_partitions(mut self, partitions: usize) -> Self {
        self.partitions = partitions.max(1);
        self
    }

    /// Spark allows 0: the model keeps the initial centers.
    pub fn with_max_iterations(mut self, iterations: usize) -> Result<Self, KMeansError> {
        self.max_iterations = iterations;
        Ok(self)
    }

    pub fn with_tolerance(mut self, tolerance: f64) -> Result<Self, KMeansError> {
        if !tolerance.is_finite() || tolerance < 0.0 {
            return Err(KMeansError::InvalidTolerance);
        }
        self.tolerance = tolerance;
        Ok(self)
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    pub fn k(&self) -> usize {
        self.k
    }

    pub fn max_iterations(&self) -> usize {
        self.max_iterations
    }

    pub fn tolerance(&self) -> f64 {
        self.tolerance
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn partitions_or_one(&self) -> usize {
        self.partitions.max(1)
    }

    pub fn is_init_random(&self) -> bool {
        self.init_random
    }

    pub fn init_steps_count(&self) -> usize {
        self.init_steps.max(1)
    }
}

/// Deterministic local KMeans implementation over native Rust vectors.
pub struct KMeans;

impl KMeans {
    /// Fit a local KMeans model using seeded KMeans++ initialization.
    ///
    /// Empty clusters retain their previous centroid. Convergence occurs when
    /// the largest centroid movement is at most `tolerance`; the returned
    /// training cost is the sum of squared distances to the final centers.
    pub fn fit(points: &[MlVector], config: KMeansConfig) -> Result<KMeansModel, KMeansError> {
        if points.is_empty() {
            return Err(KMeansError::EmptyInput);
        }
        if config.k == 0 {
            return Err(KMeansError::InvalidClusterCount(config.k));
        }
        if config.k > points.len() {
            return Err(KMeansError::ClusterCountExceedsSamples {
                clusters: config.k,
                samples: points.len(),
            });
        }
        if !config.tolerance.is_finite() || config.tolerance < 0.0 {
            return Err(KMeansError::InvalidTolerance);
        }

        let dimension = points[0].size();
        let mut dense_points = Vec::with_capacity(points.len());
        for (sample, point) in points.iter().enumerate() {
            if point.size() != dimension {
                return Err(KMeansError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: point.size(),
                });
            }
            let dense = point.to_dense();
            if let Some(index) = dense.iter().position(|value| !value.is_finite()) {
                return Err(KMeansError::NonFiniteInput { sample, index });
            }
            dense_points.push(dense);
        }

        let partitions = config.partitions.min(dense_points.len()).max(1);
        let seed = config.seed as i64;
        let mut centroids = if config.init_random {
            kmeans_parallel::init_random(&dense_points, config.k, seed, partitions)
        } else {
            kmeans_parallel::init_parallel(&dense_points, config.k, seed, config.init_steps, partitions)
        };
        let mut iterations = 0;

        // k-means|| may find fewer distinct centers than k (as Spark).
        let k = centroids.len();
        let measure = config.distance_measure;
        for iteration in 0..config.max_iterations {
            let mut sums = vec![vec![0.0; dimension]; k];
            let mut counts = vec![0usize; k];
            for point in &dense_points {
                let cluster = closest_centroid_with(point, &centroids, measure)?.0;
                counts[cluster] += 1;
                if measure == KMeansDistanceMeasure::Cosine {
                    let norm = l2_norm(point);
                    if norm > 0.0 {
                        for (sum, value) in sums[cluster].iter_mut().zip(point) {
                            *sum += *value / norm;
                        }
                    }
                } else {
                    for (sum, value) in sums[cluster].iter_mut().zip(point) {
                        *sum += value;
                    }
                }
            }

            let mut updated = Vec::with_capacity(k);
            let mut largest_movement = 0.0_f64;
            for cluster in 0..k {
                if counts[cluster] == 0 {
                    updated.push(centroids[cluster].clone());
                    continue;
                }
                let scale = 1.0 / counts[cluster] as f64;
                let mut center = sums[cluster].iter().map(|sum| sum * scale).collect::<Vec<_>>();
                if measure == KMeansDistanceMeasure::Cosine {
                    let norm = l2_norm(&center);
                    if norm > 0.0 {
                        for value in &mut center {
                            *value /= norm;
                        }
                    }
                }
                let movement = match measure {
                    KMeansDistanceMeasure::Euclidean => {
                        squared_distance_dense(&centroids[cluster], &center)?.sqrt()
                    }
                    KMeansDistanceMeasure::Cosine => {
                        cosine_distance_dense(&centroids[cluster], &center)?
                    }
                };
                largest_movement = largest_movement.max(movement);
                updated.push(center);
            }
            centroids = updated;
            iterations = iteration + 1;
            if largest_movement <= config.tolerance {
                break;
            }
        }

        let mut training_cost = 0.0;
        for point in &dense_points {
            training_cost += closest_centroid_with(point, &centroids, measure)?.1;
        }
        if !training_cost.is_finite() {
            return Err(KMeansError::NonFiniteDistance);
        }

        Ok(KMeansModel {
            uid: string_indexer::generate_ml_uid("KMeans"),
            features_col: "features".to_string(),
            prediction_col: "prediction".to_string(),
            seed: config.seed,
            distance_measure: measure,
            centroids: centroids.into_iter().map(MlVector::Dense).collect(),
            iterations,
            training_cost,
        })
    }
}

/// Fitted local KMeans centers and prediction methods.
#[derive(Clone, Debug, PartialEq)]
pub struct KMeansModel {
    uid: String,
    features_col: String,
    prediction_col: String,
    seed: u64,
    distance_measure: KMeansDistanceMeasure,
    centroids: Vec<MlVector>,
    iterations: usize,
    training_cost: f64,
}

impl KMeansModel {
    pub(crate) fn from_distributed(
        seed: u64,
        distance_measure: KMeansDistanceMeasure,
        centroids: Vec<MlVector>,
        iterations: usize,
        training_cost: f64,
    ) -> Self {
        Self {
            uid: string_indexer::generate_ml_uid("KMeans"),
            features_col: "features".to_string(),
            prediction_col: "prediction".to_string(),
            seed,
            distance_measure,
            centroids,
            iterations,
            training_cost,
        }
    }

    pub fn centroids(&self) -> &[MlVector] {
        &self.centroids
    }

    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn training_cost(&self) -> f64 {
        self.training_cost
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

    /// Write in Spark 4.3.0's `KMeansModel` layout: one data row per
    /// center with `clusterIdx` int and `clusterCenter` VectorUDT columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), KMeansError> {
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
            "k".to_string(),
            serde_json::json!(self.centroids.len() as i64),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        param_map.insert("seed".to_string(), serde_json::json!(self.seed as i64));
        if self.distance_measure != KMeansDistanceMeasure::Euclidean {
            param_map.insert(
                "distanceMeasure".to_string(),
                serde_json::Value::String(self.distance_measure.as_str().to_string()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "distanceMeasure".to_string(),
            serde_json::Value::String("euclidean".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "initMode".to_string(),
            serde_json::Value::String("k-means||".to_string()),
        );
        default_map.insert("initSteps".to_string(), serde_json::json!(2_i64));
        default_map.insert(
            "intermediateStorageLevel".to_string(),
            serde_json::Value::String("MEMORY_AND_DISK".to_string()),
        );
        default_map.insert("k".to_string(), serde_json::json!(2_i64));
        default_map.insert("maxBlockSizeInMB".to_string(), serde_json::json!(0.0_f64));
        default_map.insert("maxIter".to_string(), serde_json::json!(20_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("seed".to_string(), serde_json::json!(self.seed as i64));
        default_map.insert(
            "solver".to_string(),
            serde_json::Value::String("auto".to_string()),
        );
        default_map.insert("tol".to_string(), serde_json::json!(0.0001_f64));
        spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.clustering.KMeansModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(KMeansError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| KMeansError::Persistence(format!("create data dir: {e}")))?;

        let k = self.centroids.len();
        let dim = self.centroids.first().map(|c| c.size()).unwrap_or(0);
        let mut flat_values: Vec<f64> = Vec::with_capacity(k * dim);
        let mut offsets: Vec<i32> = Vec::with_capacity(k + 1);
        offsets.push(0);
        for centroid in &self.centroids {
            flat_values.extend_from_slice(&centroid.to_dense());
            offsets.push(flat_values.len() as i32);
        }
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, k + 1)),
            Arc::new(Float64Array::from(flat_values)) as ArrayRef,
            None,
        );
        let null_i32_field = || {
            ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, false)),
                OffsetBuffer::new(ScalarBuffer::new(vec![0_i32; k + 1].into(), 0, k + 1)),
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Some(NullBuffer::new(BooleanBuffer::from(vec![false; k]))),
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
        let fields = vec![
            Field::new("clusterIdx", DataType::Int32, false),
            Field::new(
                "clusterCenter",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "clusterIdx", "type": "integer", "nullable": false, "metadata": {}},
                {
                    "name": "clusterCenter",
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
                }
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
                Arc::new(Int8Array::from(vec![1_i8; k])) as ArrayRef,
                Arc::new(Int32Array::new_null(k)) as ArrayRef,
                Arc::new(null_i32_field()) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from((0..k as i32).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(center_array) as ArrayRef,
            ],
        )
        .map_err(|e| KMeansError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| KMeansError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| KMeansError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| KMeansError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| KMeansError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| KMeansError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Spark does
    /// not persist iterations/training cost, so loaded models report zero.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, KMeansError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) =
            spark_ml_read_metadata(root, "org.apache.spark.ml.clustering.KMeansModel")
                .map_err(KMeansError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);

        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| KMeansError::Persistence(format!("read data dir: {e}")))?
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
            return Err(KMeansError::Persistence(
                "no data part file found".to_string(),
            ));
        }
        let mut centers: Vec<(i32, Vec<f64>)> = Vec::new();
        for data_path in &data_files {
            let file = std::fs::File::open(data_path)
                .map_err(|e| KMeansError::Persistence(format!("open data file: {e}")))?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| KMeansError::Persistence(format!("open parquet: {e}")))?;
            for batch in reader
                .build()
                .map_err(|e| KMeansError::Persistence(format!("build parquet reader: {e}")))?
            {
                let batch =
                    batch.map_err(|e| KMeansError::Persistence(format!("read parquet: {e}")))?;
                let idx_index = batch
                    .schema()
                    .index_of("clusterIdx")
                    .map_err(|e| KMeansError::Persistence(format!("missing clusterIdx: {e}")))?;
                let center_index = batch
                    .schema()
                    .index_of("clusterCenter")
                    .map_err(|e| KMeansError::Persistence(format!("missing clusterCenter: {e}")))?;
                let indices = batch
                    .column(idx_index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        KMeansError::Persistence("clusterIdx is not Int32".to_string())
                    })?;
                let centers_struct = batch
                    .column(center_index)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        KMeansError::Persistence(
                            "clusterCenter is not a VectorUDT struct".to_string(),
                        )
                    })?;
                let kinds = centers_struct
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| {
                        KMeansError::Persistence("clusterCenter type is not Int8".to_string())
                    })?;
                let values_list = centers_struct
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        KMeansError::Persistence("clusterCenter values is not a list".to_string())
                    })?;
                for row in 0..batch.num_rows() {
                    let values = values_list
                        .value(row)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| {
                            KMeansError::Persistence(
                                "clusterCenter values are not Float64".to_string(),
                            )
                        })?
                        .values()
                        .to_vec();
                    let dense = if kinds.value(row) == 1 {
                        values
                    } else {
                        let size = centers_struct
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| {
                                KMeansError::Persistence(
                                    "clusterCenter size is not Int32".to_string(),
                                )
                            })?
                            .value(row) as usize;
                        let indices_list = centers_struct
                            .column(2)
                            .as_any()
                            .downcast_ref::<ListArray>()
                            .ok_or_else(|| {
                                KMeansError::Persistence(
                                    "clusterCenter indices is not a list".to_string(),
                                )
                            })?;
                        let indices_array = indices_list.value(row);
                        let indices = indices_array
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| {
                                KMeansError::Persistence(
                                    "clusterCenter indices are not Int32".to_string(),
                                )
                            })?;
                        let mut dense = vec![0.0_f64; size];
                        for (position, &value) in values.iter().enumerate() {
                            dense[indices.value(position) as usize] = value;
                        }
                        dense
                    };
                    centers.push((indices.value(row), dense));
                }
            }
        }
        centers.sort_by_key(|(index, _)| *index);
        let centroids: Vec<MlVector> = centers
            .into_iter()
            .map(|(_, values)| MlVector::Dense(values))
            .collect();
        Ok(Self {
            uid: if uid.is_empty() {
                string_indexer::generate_ml_uid("KMeans")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            seed: params.get("seed").and_then(|v| v.as_i64()).unwrap_or(0) as u64,
            distance_measure: text("distanceMeasure")
                .as_deref()
                .and_then(KMeansDistanceMeasure::from_name)
                .unwrap_or(KMeansDistanceMeasure::Euclidean),
            centroids,
            iterations: 0,
            training_cost: 0.0,
        })
    }

    pub fn distance_measure(&self) -> KMeansDistanceMeasure {
        self.distance_measure
    }

    /// Return the closest center index; ties select the lowest index.
    pub fn predict(&self, point: &MlVector) -> Result<usize, KMeansError> {
        let expected = self.centroids[0].size();
        if point.size() != expected {
            return Err(KMeansError::DimensionMismatch {
                sample: 0,
                expected,
                actual: point.size(),
            });
        }
        let dense = point.to_dense();
        if let Some(index) = dense.iter().position(|value| !value.is_finite()) {
            return Err(KMeansError::NonFiniteInput { sample: 0, index });
        }
        Ok(closest_centroid_with(
            &dense,
            &self
                .centroids
                .iter()
                .map(MlVector::to_dense)
                .collect::<Vec<_>>(),
            self.distance_measure,
        )?
        .0)
    }

    pub fn predict_all(&self, points: &[MlVector]) -> Result<Vec<usize>, KMeansError> {
        points.iter().map(|point| self.predict(point)).collect()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NaiveBayesModelType {
    #[default]
    Multinomial,
    Bernoulli,
    Complement,
    Gaussian,
}

impl NaiveBayesModelType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Multinomial => "multinomial",
            Self::Bernoulli => "bernoulli",
            Self::Complement => "complement",
            Self::Gaussian => "gaussian",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "multinomial" => Some(Self::Multinomial),
            "bernoulli" => Some(Self::Bernoulli),
            "complement" => Some(Self::Complement),
            "gaussian" => Some(Self::Gaussian),
            _ => None,
        }
    }
}

/// Configuration for the local Spark-style Naive Bayes core
/// (`multinomial`, `bernoulli`, `complement`, `gaussian`).
#[derive(Clone, Debug, PartialEq)]
pub struct NaiveBayesConfig {
    smoothing: f64,
    model_type: NaiveBayesModelType,
}

impl Default for NaiveBayesConfig {
    fn default() -> Self {
        Self {
            smoothing: 1.0,
            model_type: NaiveBayesModelType::Multinomial,
        }
    }
}

impl NaiveBayesConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_smoothing(mut self, smoothing: f64) -> Result<Self, NaiveBayesError> {
        if !smoothing.is_finite() || smoothing < 0.0 {
            return Err(NaiveBayesError::InvalidSmoothing);
        }
        self.smoothing = smoothing;
        Ok(self)
    }

    pub fn with_model_type(mut self, model_type: NaiveBayesModelType) -> Self {
        self.model_type = model_type;
        self
    }

    pub fn smoothing(&self) -> f64 {
        self.smoothing
    }

    pub fn model_type(&self) -> NaiveBayesModelType {
        self.model_type
    }
}

/// Errors from the local multinomial Naive Bayes implementation.
#[derive(Clone, Debug, PartialEq)]
pub enum NaiveBayesError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    InvalidSmoothing,
    NonFiniteLabel {
        sample: usize,
    },
    NonFiniteFeature {
        sample: usize,
        index: usize,
    },
    NegativeFeature {
        sample: usize,
        index: usize,
        value: f64,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteCounts,
    NonFiniteScore,
    AllClassesImpossible,
    Persistence(String),
}

impl fmt::Display for NaiveBayesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "NaiveBayes requires at least one sample"),
            Self::LabelCountMismatch { samples, labels } => write!(
                f,
                "NaiveBayes received {samples} samples but {labels} labels"
            ),
            Self::InvalidSmoothing => {
                write!(f, "NaiveBayes smoothing must be finite and non-negative")
            }
            Self::NonFiniteLabel { sample } => {
                write!(f, "NaiveBayes label for sample {sample} is not finite")
            }
            Self::NonFiniteFeature { sample, index } => write!(
                f,
                "NaiveBayes feature {index} in sample {sample} is not finite"
            ),
            Self::NegativeFeature {
                sample,
                index,
                value,
            } => write!(
                f,
                "Multinomial NaiveBayes feature {index} in sample {sample} is negative ({value})"
            ),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "NaiveBayes sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteCounts => write!(f, "NaiveBayes feature counts overflowed"),
            Self::NonFiniteScore => write!(f, "NaiveBayes prediction score is not finite"),
            Self::AllClassesImpossible => write!(
                f,
                "NaiveBayes cannot normalize probabilities because all class scores are negative infinity"
            ),
            Self::Persistence(detail) => {
                write!(f, "NaiveBayes persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for NaiveBayesError {}

/// Local multinomial Naive Bayes trainer over dense or sparse `MlVector`s.
pub struct NaiveBayes;

impl NaiveBayes {
    /// Fit a multinomial model from feature vectors and finite numeric labels.
    ///
    /// Labels may be any finite `f64` values and are sorted in ascending
    /// numeric order in the returned model. Features must be finite and
    /// non-negative. The implementation uses no JVM and materializes only the
    /// class-by-feature count matrix needed by the model.
    pub fn fit(
        samples: &[MlVector],
        labels: &[f64],
        config: NaiveBayesConfig,
    ) -> Result<NaiveBayesModel, NaiveBayesError> {
        if samples.is_empty() {
            return Err(NaiveBayesError::EmptyInput);
        }
        if samples.len() != labels.len() {
            return Err(NaiveBayesError::LabelCountMismatch {
                samples: samples.len(),
                labels: labels.len(),
            });
        }
        if !config.smoothing.is_finite() || config.smoothing < 0.0 {
            return Err(NaiveBayesError::InvalidSmoothing);
        }

        let dimension = samples[0].size();
        for (sample, vector) in samples.iter().enumerate() {
            if vector.size() != dimension {
                return Err(NaiveBayesError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            match config.model_type {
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
            if !labels[sample].is_finite() {
                return Err(NaiveBayesError::NonFiniteLabel { sample });
            }
        }

        let normalized_labels = labels
            .iter()
            .map(|&label| if label == 0.0 { 0.0 } else { label })
            .collect::<Vec<_>>();
        let mut class_labels = normalized_labels.clone();
        class_labels.sort_by(f64::total_cmp);
        class_labels.dedup_by(|left, right| left == right);
        let num_classes = class_labels.len();
        let mut class_sample_counts = vec![0.0_f64; num_classes];
        let mut class_feature_counts = vec![vec![0.0; dimension]; num_classes];
        let mut class_feature_sq = vec![vec![0.0; dimension]; num_classes];
        for (vector, &label) in samples.iter().zip(&normalized_labels) {
            let class_index = class_labels
                .binary_search_by(|candidate| candidate.total_cmp(&label))
                .expect("every validated label is in the sorted label list");
            class_sample_counts[class_index] += 1.0;
            accumulate_vector_counts(vector, &mut class_feature_counts[class_index])?;
            if config.model_type == NaiveBayesModelType::Gaussian {
                for_each_nonzero(vector, |index, value| {
                    class_feature_sq[class_index][index] += value * value;
                });
            }
            if !class_sample_counts[class_index].is_finite()
                || class_feature_counts[class_index]
                    .iter()
                    .any(|count| !count.is_finite())
            {
                return Err(NaiveBayesError::NonFiniteCounts);
            }
        }

        let total_samples = samples.len() as f64;
        let log_priors = class_sample_counts
            .iter()
            .map(|count| (count / total_samples).ln())
            .collect::<Vec<_>>();

        let (log_feature_probabilities, sigma) = match config.model_type {
            NaiveBayesModelType::Multinomial => {
                let theta = class_feature_counts
                    .iter()
                    .map(|counts| {
                        let total = counts.iter().sum::<f64>();
                        let denominator = total + config.smoothing * dimension as f64;
                        if !total.is_finite() || !denominator.is_finite() {
                            return Err(NaiveBayesError::NonFiniteCounts);
                        }
                        Ok(counts
                            .iter()
                            .map(|count| {
                                let numerator = count + config.smoothing;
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
                        let denominator = n_c + 2.0 * config.smoothing;
                        Ok(counts
                            .iter()
                            .map(|count| {
                                let numerator = count + config.smoothing;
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
                    let denom = comp_sum + config.smoothing * dimension as f64;
                    let raw_w: Vec<f64> = comp
                        .iter()
                        .map(|c| {
                            let num = c + config.smoothing;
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

        Ok(NaiveBayesModel {
            uid: string_indexer::generate_ml_uid("NaiveBayes"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            model_type: config.model_type,
            class_labels,
            log_priors,
            log_feature_probabilities,
            sigma,
            feature_count: dimension,
            smoothing: config.smoothing,
        })
    }
}

/// Fitted Naive Bayes parameters and local prediction methods.
#[derive(Clone, Debug, PartialEq)]
pub struct NaiveBayesModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    model_type: NaiveBayesModelType,
    class_labels: Vec<f64>,
    log_priors: Vec<f64>,
    log_feature_probabilities: Vec<Vec<f64>>,
    sigma: Vec<Vec<f64>>,
    feature_count: usize,
    smoothing: f64,
}

impl NaiveBayesModel {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_distributed(
        model_type: NaiveBayesModelType,
        class_labels: Vec<f64>,
        log_priors: Vec<f64>,
        log_feature_probabilities: Vec<Vec<f64>>,
        sigma: Vec<Vec<f64>>,
        feature_count: usize,
        smoothing: f64,
    ) -> Self {
        Self {
            uid: string_indexer::generate_ml_uid("NaiveBayes"),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            model_type,
            class_labels,
            log_priors,
            log_feature_probabilities,
            sigma,
            feature_count,
            smoothing,
        }
    }

    pub fn class_labels(&self) -> &[f64] {
        &self.class_labels
    }

    pub fn log_priors(&self) -> &[f64] {
        &self.log_priors
    }

    pub fn log_feature_probabilities(&self) -> &[Vec<f64>] {
        &self.log_feature_probabilities
    }

    pub fn feature_count(&self) -> usize {
        self.feature_count
    }

    pub fn smoothing(&self) -> f64 {
        self.smoothing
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

    /// Write in Spark 4.3.0's `NaiveBayesModel` layout: `pi` VectorUDT,
    /// `theta` MatrixUDT (row-major values, transposed storage) and an
    /// empty `sigma` MatrixUDT (multinomial). Spark does not persist the
    /// class labels; on load they are reconstructed as `0..numClasses`.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), NaiveBayesError> {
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
        if self.smoothing != 1.0 {
            param_map.insert("smoothing".to_string(), serde_json::json!(self.smoothing));
        }
        if self.model_type != NaiveBayesModelType::Multinomial {
            param_map.insert(
                "modelType".to_string(),
                serde_json::Value::String(self.model_type.as_str().to_string()),
            );
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert(
            "modelType".to_string(),
            serde_json::Value::String("multinomial".to_string()),
        );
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
        default_map.insert("smoothing".to_string(), serde_json::json!(1.0_f64));
        spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.classification.NaiveBayesModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(NaiveBayesError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| NaiveBayesError::Persistence(format!("create data dir: {e}")))?;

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
                udt("org.apache.spark.ml.linalg.VectorUDT", "pyspark.ml.linalg.VectorUDT", vector_sql, "pi"),
                udt("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT", matrix_sql.clone(), "theta"),
                udt("org.apache.spark.ml.linalg.MatrixUDT", "pyspark.ml.linalg.MatrixUDT", matrix_sql, "sigma"),
            ]
        });
        let mut schema_metadata = std::collections::HashMap::new();
        schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
        schema_metadata.insert(
            "org.apache.spark.sql.parquet.row.metadata".to_string(),
            row_metadata.to_string(),
        );
        let fields = vec![
            Field::new("pi", DataType::Struct(vector_fields.clone().into()), true),
            Field::new(
                "theta",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            ),
            Field::new(
                "sigma",
                DataType::Struct(matrix_fields.clone().into()),
                true,
            ),
        ];
        let schema = Schema::new_with_metadata(fields, schema_metadata);
        let pi_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&self.log_priors)) as ArrayRef,
            ],
            None,
        );
        let theta_values: Vec<f64> = self
            .log_feature_probabilities
            .iter()
            .flat_map(|row| row.iter().copied())
            .collect();
        let theta_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.class_labels.len() as i32])) as ArrayRef,
                Arc::new(Int32Array::from(vec![self.feature_count as i32])) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&theta_values)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ],
            None,
        );
        let (sigma_rows, sigma_cols, sigma_values, sigma_transposed) = if self.sigma.is_empty() {
            (0_i32, 0_i32, Vec::<f64>::new(), false)
        } else {
            let vals: Vec<f64> = self
                .sigma
                .iter()
                .flat_map(|row| row.iter().copied())
                .collect();
            (
                self.class_labels.len() as i32,
                self.feature_count as i32,
                vals,
                true,
            )
        };
        let sigma_array = StructArray::new(
            matrix_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::from(vec![sigma_rows])) as ArrayRef,
                Arc::new(Int32Array::from(vec![sigma_cols])) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(null_i32_list()) as ArrayRef,
                Arc::new(f64_list(&sigma_values)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![sigma_transposed])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(pi_array) as ArrayRef,
                Arc::new(theta_array) as ArrayRef,
                Arc::new(sigma_array) as ArrayRef,
            ],
        )
        .map_err(|e| NaiveBayesError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| NaiveBayesError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| NaiveBayesError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| NaiveBayesError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| NaiveBayesError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| NaiveBayesError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, NaiveBayesError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) =
            spark_ml_read_metadata(root, "org.apache.spark.ml.classification.NaiveBayesModel")
                .map_err(NaiveBayesError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| NaiveBayesError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| NaiveBayesError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| NaiveBayesError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| NaiveBayesError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| NaiveBayesError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| NaiveBayesError::Persistence("no data rows".to_string()))?
            .map_err(|e| NaiveBayesError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(NaiveBayesError::Persistence("no data rows".to_string()));
        }
        let column = |name: &str| -> Result<arrow::array::ArrayRef, NaiveBayesError> {
            let index = batch
                .schema()
                .index_of(name)
                .map_err(|e| NaiveBayesError::Persistence(format!("missing {name}: {e}")))?;
            Ok(batch.column(index).clone())
        };
        let decode_vector = |array: &arrow::array::ArrayRef| -> Result<Vec<f64>, NaiveBayesError> {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("column is not a VectorUDT struct".to_string())
                })?;
            let kind = struct_array
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| NaiveBayesError::Persistence("vector type is not Int8".to_string()))?
                .value(0);
            let values_list = struct_array
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("vector values is not a list".to_string())
                })?;
            let values_array = values_list.value(0);
            let values = values_array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("vector values are not Float64".to_string())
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
                    NaiveBayesError::Persistence("vector size is not Int32".to_string())
                })?
                .value(0) as usize;
            let indices_list = struct_array
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("vector indices is not a list".to_string())
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("vector indices are not Int32".to_string())
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            Ok(dense)
        };
        let log_priors = decode_vector(&column("pi")?)?;
        let theta_array = column("theta")?;
        let theta_struct = theta_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                NaiveBayesError::Persistence("theta is not a MatrixUDT struct".to_string())
            })?;
        let theta_type = theta_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| NaiveBayesError::Persistence("theta type is not Int8".to_string()))?
            .value(0);
        let num_rows = theta_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| NaiveBayesError::Persistence("theta numRows is not Int32".to_string()))?
            .value(0) as usize;
        let num_cols = theta_struct
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| NaiveBayesError::Persistence("theta numCols is not Int32".to_string()))?
            .value(0) as usize;
        let theta_values_list = theta_struct
            .column(5)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                NaiveBayesError::Persistence("theta values is not a list".to_string())
            })?;
        let theta_values_array = theta_values_list.value(0);
        let theta_values = theta_values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                NaiveBayesError::Persistence("theta values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let log_feature_probabilities: Vec<Vec<f64>> = if theta_type == 1 {
            if theta_values.len() != num_rows * num_cols {
                return Err(NaiveBayesError::Persistence(format!(
                    "theta has {} values for {num_rows}x{num_cols}",
                    theta_values.len()
                )));
            }
            (0..num_rows)
                .map(|row| theta_values[row * num_cols..(row + 1) * num_cols].to_vec())
                .collect()
        } else {
            let col_ptrs_list = theta_struct
                .column(3)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("theta colPtrs is not a list".to_string())
                })?;
            let row_indices_list = theta_struct
                .column(4)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("theta rowIndices is not a list".to_string())
                })?;
            let col_ptrs_array = col_ptrs_list.value(0);
            let col_ptrs = col_ptrs_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("theta colPtrs are not Int32".to_string())
                })?
                .values()
                .to_vec();
            let row_indices_array = row_indices_list.value(0);
            let row_indices = row_indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    NaiveBayesError::Persistence("theta rowIndices are not Int32".to_string())
                })?
                .values()
                .to_vec();
            let mut rows = vec![vec![0.0_f64; num_cols]; num_rows];
            for col in 0..num_cols {
                let start = col_ptrs[col] as usize;
                let end = col_ptrs[col + 1] as usize;
                for position in start..end {
                    rows[row_indices[position] as usize][col] = theta_values[position];
                }
            }
            rows
        };
        let model_type = text("modelType")
            .as_deref()
            .and_then(NaiveBayesModelType::from_name)
            .unwrap_or(NaiveBayesModelType::Multinomial);
        let sigma = if let Ok(sigma_col) = column("sigma") {
            if let Some(sigma_struct) = sigma_col.as_any().downcast_ref::<StructArray>() {
                let s_rows = sigma_struct
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .map(|a| a.value(0) as usize)
                    .unwrap_or(0);
                let s_cols = sigma_struct
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .map(|a| a.value(0) as usize)
                    .unwrap_or(0);
                if s_rows > 0 && s_cols > 0 {
                    let s_list = sigma_struct
                        .column(5)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .map(|l| l.value(0));
                    let s_vals = s_list
                        .as_ref()
                        .and_then(|a| a.as_any().downcast_ref::<Float64Array>())
                        .map(|a| a.values().to_vec())
                        .unwrap_or_default();
                    if s_vals.len() == s_rows * s_cols {
                        (0..s_rows)
                            .map(|r| s_vals[r * s_cols..(r + 1) * s_cols].to_vec())
                            .collect()
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        let num_classes = log_priors.len();
        Ok(Self {
            uid: if uid.is_empty() {
                string_indexer::generate_ml_uid("NaiveBayes")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            model_type,
            class_labels: (0..num_classes).map(|value| value as f64).collect(),
            log_priors,
            log_feature_probabilities,
            sigma,
            feature_count: num_cols,
            smoothing: params
                .get("smoothing")
                .and_then(|v| v.as_f64())
                .unwrap_or(1.0),
        })
    }

    pub fn model_type(&self) -> NaiveBayesModelType {
        self.model_type
    }

    /// Return unnormalized log scores in `class_labels` order.
    pub fn predict_log_scores(&self, vector: &MlVector) -> Result<Vec<f64>, NaiveBayesError> {
        if vector.size() != self.feature_count {
            return Err(NaiveBayesError::DimensionMismatch {
                sample: 0,
                expected: self.feature_count,
                actual: vector.size(),
            });
        }
        let scores = match self.model_type {
            NaiveBayesModelType::Multinomial => {
                validate_multinomial_vector(vector, 0)?;
                let mut scores = self.log_priors.clone();
                for_each_nonzero(vector, |index, value| {
                    for (class, score) in scores.iter_mut().enumerate() {
                        *score += value * self.log_feature_probabilities[class][index];
                    }
                });
                scores
            }
            NaiveBayesModelType::Bernoulli => {
                validate_bernoulli_vector(vector, 0)?;
                let dense = vector.to_dense();
                let mut scores = self.log_priors.clone();
                for (class, score) in scores.iter_mut().enumerate() {
                    for (index, &x) in dense.iter().enumerate() {
                        let log_p = self.log_feature_probabilities[class][index];
                        if x != 0.0 {
                            *score += log_p;
                        } else {
                            let one_minus_p = (1.0 - log_p.exp()).max(0.0);
                            *score += if one_minus_p == 0.0 {
                                f64::NEG_INFINITY
                            } else {
                                one_minus_p.ln()
                            };
                        }
                    }
                }
                scores
            }
            NaiveBayesModelType::Complement => {
                validate_multinomial_vector(vector, 0)?;
                let mut scores = vec![0.0_f64; self.class_labels.len()];
                for_each_nonzero(vector, |index, value| {
                    for (class, score) in scores.iter_mut().enumerate() {
                        *score += value * self.log_feature_probabilities[class][index];
                    }
                });
                if !scores.is_empty() {
                    let max_val = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                    let sum_exp: f64 = scores.iter().map(|&s| (s - max_val).exp()).sum();
                    let log_sum_exp = sum_exp.ln() + max_val;
                    for s in &mut scores {
                        *s -= log_sum_exp;
                    }
                }
                scores
            }
            NaiveBayesModelType::Gaussian => {
                validate_finite_vector(vector, 0)?;
                let dense = vector.to_dense();
                let mut scores = self.log_priors.clone();
                let two_pi = 2.0 * std::f64::consts::PI;
                for (class, score) in scores.iter_mut().enumerate() {
                    for (index, &x) in dense.iter().enumerate() {
                        let mean = self.log_feature_probabilities[class][index];
                        let var = self
                            .sigma
                            .get(class)
                            .and_then(|row| row.get(index))
                            .copied()
                            .unwrap_or(1.0)
                            .max(1e-9);
                        let diff = x - mean;
                        *score += -0.5 * (two_pi * var).ln() - (diff * diff) / (2.0 * var);
                    }
                }
                scores
            }
        };
        if scores
            .iter()
            .any(|score| score.is_nan() || *score == f64::INFINITY)
        {
            return Err(NaiveBayesError::NonFiniteScore);
        }
        Ok(scores)
    }

    /// Predict the label with the highest log score; ties choose the lowest
    /// numeric class label, matching the model's sorted label order.
    pub fn predict(&self, vector: &MlVector) -> Result<f64, NaiveBayesError> {
        let scores = self.predict_log_scores(vector)?;
        let best = scores
            .iter()
            .enumerate()
            .max_by(|(left_index, left), (right_index, right)| {
                left.total_cmp(right)
                    .then_with(|| right_index.cmp(left_index))
            })
            .map(|(index, _)| index)
            .ok_or(NaiveBayesError::EmptyInput)?;
        Ok(self.class_labels[best])
    }

    /// Normalize log scores to class probabilities using log-sum-exp.
    pub fn predict_proba(&self, vector: &MlVector) -> Result<Vec<f64>, NaiveBayesError> {
        let scores = self.predict_log_scores(vector)?;
        let maximum = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        if maximum == f64::NEG_INFINITY {
            return Err(NaiveBayesError::AllClassesImpossible);
        }
        let mut probabilities = scores
            .iter()
            .map(|score| (score - maximum).exp())
            .collect::<Vec<_>>();
        let normalization = probabilities.iter().sum::<f64>();
        for probability in &mut probabilities {
            *probability /= normalization;
        }
        Ok(probabilities)
    }

    pub fn predict_all(&self, samples: &[MlVector]) -> Result<Vec<f64>, NaiveBayesError> {
        samples.iter().map(|sample| self.predict(sample)).collect()
    }
}

fn validate_finite_vector(vector: &MlVector, sample: usize) -> Result<(), NaiveBayesError> {
    let mut error = None;
    for_each_nonzero(vector, |index, value| {
        if error.is_some() {
            return;
        }
        if !value.is_finite() {
            error = Some(NaiveBayesError::NonFiniteFeature { sample, index });
        }
    });
    error.map_or(Ok(()), Err)
}

fn validate_bernoulli_vector(vector: &MlVector, sample: usize) -> Result<(), NaiveBayesError> {
    let mut error = None;
    for_each_nonzero(vector, |index, value| {
        if error.is_some() {
            return;
        }
        if !value.is_finite() {
            error = Some(NaiveBayesError::NonFiniteFeature { sample, index });
        } else if value != 0.0 && value != 1.0 {
            error = Some(NaiveBayesError::NegativeFeature {
                sample,
                index,
                value,
            });
        }
    });
    error.map_or(Ok(()), Err)
}

fn validate_multinomial_vector(vector: &MlVector, sample: usize) -> Result<(), NaiveBayesError> {
    let mut error = None;
    for_each_nonzero(vector, |index, value| {
        if error.is_some() {
            return;
        }
        if !value.is_finite() {
            error = Some(NaiveBayesError::NonFiniteFeature { sample, index });
        } else if value < 0.0 {
            error = Some(NaiveBayesError::NegativeFeature {
                sample,
                index,
                value,
            });
        }
    });
    error.map_or(Ok(()), Err)
}

fn accumulate_vector_counts(vector: &MlVector, counts: &mut [f64]) -> Result<(), NaiveBayesError> {
    let mut overflow = false;
    for_each_nonzero(vector, |index, value| {
        counts[index] += value;
        overflow |= !counts[index].is_finite();
    });
    if overflow {
        Err(NaiveBayesError::NonFiniteCounts)
    } else {
        Ok(())
    }
}

fn for_each_nonzero(vector: &MlVector, mut visit: impl FnMut(usize, f64)) {
    match vector {
        MlVector::Dense(values) => {
            for (index, &value) in values.iter().enumerate() {
                if value != 0.0 {
                    visit(index, value);
                }
            }
        }
        MlVector::Sparse(vector) => {
            for (&index, &value) in vector.indices.iter().zip(&vector.values) {
                if value != 0.0 {
                    visit(index, value);
                }
            }
        }
    }
}

fn closest_centroid_with(
    point: &[f64],
    centroids: &[Vec<f64>],
    measure: KMeansDistanceMeasure,
) -> Result<(usize, f64), KMeansError> {
    let mut best = None;
    for (index, centroid) in centroids.iter().enumerate() {
        let distance = match measure {
            KMeansDistanceMeasure::Euclidean => squared_distance_dense(point, centroid)?,
            KMeansDistanceMeasure::Cosine => cosine_distance_dense(point, centroid)?,
        };
        if best.is_none_or(|(_, best_distance)| distance < best_distance) {
            best = Some((index, distance));
        }
    }
    best.ok_or(KMeansError::EmptyInput)
}

fn l2_norm(values: &[f64]) -> f64 {
    values.iter().map(|v| v * v).sum::<f64>().sqrt()
}

fn cosine_distance_dense(left: &[f64], right: &[f64]) -> Result<f64, KMeansError> {
    let norm_l = l2_norm(left);
    let norm_r = l2_norm(right);
    if norm_l == 0.0 || norm_r == 0.0 {
        return Ok(1.0);
    }
    let dot: f64 = left.iter().zip(right).map(|(a, b)| a * b).sum();
    let sim = (dot / (norm_l * norm_r)).clamp(-1.0, 1.0);
    let dist = 1.0 - sim;
    if dist.is_finite() {
        Ok(dist)
    } else {
        Err(KMeansError::NonFiniteDistance)
    }
}

fn squared_distance_dense(left: &[f64], right: &[f64]) -> Result<f64, KMeansError> {
    let distance = left
        .iter()
        .zip(right)
        .map(|(left, right)| {
            let difference = left - right;
            difference * difference
        })
        .sum::<f64>();
    if distance.is_finite() {
        Ok(distance)
    } else {
        Err(KMeansError::NonFiniteDistance)
    }
}

impl MlVector {
    /// Build a sparse vector and check Spark's sorted, unique index invariant.
    pub fn sparse(size: usize, indices: Vec<usize>, values: Vec<f64>) -> Result<Self, VectorError> {
        Ok(Self::Sparse(SparseVector::new(size, indices, values)?))
    }

    pub fn size(&self) -> usize {
        match self {
            Self::Dense(values) => values.len(),
            Self::Sparse(sparse) => sparse.size,
        }
    }

    pub fn zeros(size: usize) -> Self {
        Self::Dense(vec![0.0; size])
    }

    /// Number of positions physically represented by the vector.
    pub fn num_actives(&self) -> usize {
        match self {
            Self::Dense(values) => values.len(),
            Self::Sparse(sparse) => sparse.indices.len(),
        }
    }

    /// Number of values that are not numerically zero (stored sparse zeros do
    /// not count, matching the Vector API's `numNonzeros`).
    pub fn num_nonzeros(&self) -> usize {
        match self {
            Self::Dense(values) => values.iter().filter(|&&value| value != 0.0).count(),
            Self::Sparse(sparse) => sparse.values.iter().filter(|&&value| value != 0.0).count(),
        }
    }

    pub fn get(&self, index: usize) -> Option<f64> {
        if index >= self.size() {
            return None;
        }
        match self {
            Self::Dense(values) => values.get(index).copied(),
            Self::Sparse(sparse) => sparse
                .indices
                .binary_search(&index)
                .ok()
                .map(|position| sparse.values[position])
                .or(Some(0.0)),
        }
    }

    pub fn to_dense(&self) -> Vec<f64> {
        match self {
            Self::Dense(values) => values.clone(),
            Self::Sparse(sparse) => {
                let mut dense = vec![0.0; sparse.size];
                for (&index, &value) in sparse.indices.iter().zip(&sparse.values) {
                    dense[index] = value;
                }
                dense
            }
        }
    }

    /// Convert to canonical sparse form by omitting all numeric zeros.
    pub fn to_sparse(&self) -> Self {
        match self {
            Self::Sparse(_) => self.clone(),
            Self::Dense(values) => {
                let (indices, active_values): (Vec<_>, Vec<_>) = values
                    .iter()
                    .copied()
                    .enumerate()
                    .filter(|(_, value)| *value != 0.0)
                    .unzip();
                Self::Sparse(
                    SparseVector::new(values.len(), indices, active_values)
                        .expect("dense-derived sparse vector is valid"),
                )
            }
        }
    }

    /// Calculate a p-norm. Positive infinity returns the maximum absolute
    /// component, as used by Spark's `Vector.norm` API.
    pub fn norm(&self, p: f64) -> Result<f64, VectorError> {
        if p == f64::INFINITY {
            return Ok(self.values_iter().map(f64::abs).fold(0.0_f64, f64::max));
        }
        if !p.is_finite() || p <= 0.0 {
            return Err(VectorError::InvalidPNorm);
        }
        Ok(self
            .values_iter()
            .map(|value| value.abs().powf(p))
            .sum::<f64>()
            .powf(1.0 / p))
    }

    pub fn dot(&self, other: &Self) -> Result<f64, VectorError> {
        if self.size() != other.size() {
            return Err(VectorError::DimensionMismatch {
                left: self.size(),
                right: other.size(),
            });
        }
        match (self, other) {
            (Self::Dense(left), Self::Dense(right)) => Ok(left
                .iter()
                .zip(right)
                .map(|(left, right)| left * right)
                .sum()),
            (Self::Sparse(left_sparse), Self::Sparse(right_sparse)) => {
                let (mut left, mut right, mut sum) = (0, 0, 0.0);
                while left < left_sparse.indices.len() && right < right_sparse.indices.len() {
                    match left_sparse.indices[left].cmp(&right_sparse.indices[right]) {
                        std::cmp::Ordering::Less => left += 1,
                        std::cmp::Ordering::Greater => right += 1,
                        std::cmp::Ordering::Equal => {
                            sum += left_sparse.values[left] * right_sparse.values[right];
                            left += 1;
                            right += 1;
                        }
                    }
                }
                Ok(sum)
            }
            (Self::Sparse(sparse), Self::Dense(dense)) => Ok(sparse
                .indices
                .iter()
                .zip(&sparse.values)
                .map(|(&index, &value)| value * dense[index])
                .sum()),
            (Self::Dense(dense), Self::Sparse(sparse)) => Ok(sparse
                .indices
                .iter()
                .zip(&sparse.values)
                .map(|(&index, &value)| dense[index] * value)
                .sum()),
        }
    }

    pub fn squared_distance(&self, other: &Self) -> Result<f64, VectorError> {
        if self.size() != other.size() {
            return Err(VectorError::DimensionMismatch {
                left: self.size(),
                right: other.size(),
            });
        }
        match (self, other) {
            (Self::Sparse(left_sparse), Self::Sparse(right_sparse)) => {
                let (mut left, mut right, mut sum) = (0, 0, 0.0);
                while left < left_sparse.indices.len() || right < right_sparse.indices.len() {
                    let (left_value, right_value) = match (
                        left_sparse.indices.get(left),
                        right_sparse.indices.get(right),
                    ) {
                        (Some(&left_index), Some(&right_index)) if left_index == right_index => {
                            let pair = (left_sparse.values[left], right_sparse.values[right]);
                            left += 1;
                            right += 1;
                            pair
                        }
                        (Some(&left_index), Some(&right_index)) if left_index < right_index => {
                            let value = left_sparse.values[left];
                            left += 1;
                            (value, 0.0)
                        }
                        (Some(_), Some(_)) => {
                            let value = right_sparse.values[right];
                            right += 1;
                            (0.0, value)
                        }
                        (Some(_), None) => {
                            let value = left_sparse.values[left];
                            left += 1;
                            (value, 0.0)
                        }
                        (None, Some(_)) => {
                            let value = right_sparse.values[right];
                            right += 1;
                            (0.0, value)
                        }
                        (None, None) => break,
                    };
                    let difference = left_value - right_value;
                    sum += difference * difference;
                }
                Ok(sum)
            }
            _ => Ok(self
                .to_dense()
                .iter()
                .zip(other.to_dense())
                .map(|(left, right)| {
                    let difference = left - right;
                    difference * difference
                })
                .sum()),
        }
    }

    /// Encode using Spark VectorUDT's dense/sparse tags and field nullability.
    pub fn to_udt(&self) -> Result<VectorUdtValue, VectorError> {
        match self {
            Self::Dense(values) => Ok(VectorUdtValue {
                kind: 1,
                size: None,
                indices: None,
                values: Some(values.clone()),
            }),
            Self::Sparse(sparse) => {
                let size = i32::try_from(sparse.size)
                    .map_err(|_| VectorError::SizeOutOfRange(sparse.size))?;
                let indices = sparse
                    .indices
                    .iter()
                    .map(|&index| {
                        i32::try_from(index).map_err(|_| VectorError::IndexOutOfRange(index))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(VectorUdtValue {
                    kind: 0,
                    size: Some(size),
                    indices: Some(indices),
                    values: Some(sparse.values.clone()),
                })
            }
        }
    }

    /// Decode Spark VectorUDT's four-field logical value with validation.
    pub fn from_udt(value: VectorUdtValue) -> Result<Self, VectorError> {
        let values = value.values.ok_or(VectorError::MissingUdtField("values"))?;
        match value.kind {
            1 => Ok(Self::Dense(values)),
            0 => {
                let size = value.size.ok_or(VectorError::MissingUdtField("size"))?;
                let size = usize::try_from(size).map_err(|_| VectorError::NegativeSize(size))?;
                let indices = value
                    .indices
                    .ok_or(VectorError::MissingUdtField("indices"))?
                    .into_iter()
                    .map(|index| {
                        usize::try_from(index).map_err(|_| VectorError::NegativeIndex(index))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Self::sparse(size, indices, values)
            }
            kind => Err(VectorError::InvalidUdtKind(kind)),
        }
    }

    fn values_iter(&self) -> Box<dyn Iterator<Item = f64> + '_> {
        match self {
            Self::Dense(values) => Box::new(values.iter().copied()),
            Self::Sparse(sparse) => Box::new(sparse.values.iter().copied()),
        }
    }
}

#[cfg(test)]
mod mllib_parity_tests {
    use super::*;

    #[test]
    fn linear_svc_fit_intercept_false_fixes_intercept_zero() {
        let samples = vec![
            MlVector::Dense(vec![2.0, 0.0]),
            MlVector::Dense(vec![3.0, 0.0]),
            MlVector::Dense(vec![-2.0, 0.0]),
            MlVector::Dense(vec![-3.0, 0.0]),
        ];
        let labels = vec![1.0, 1.0, 0.0, 0.0];
        let model = LinearSVC::new()
            .with_fit_intercept(false)
            .with_max_iter(50)
            .unwrap()
            .fit(&samples, &labels)
            .unwrap();
        assert_eq!(model.intercept(), 0.0);
        assert_eq!(model.predict(&MlVector::Dense(vec![1.5, 0.0])).unwrap(), 1.0);
        assert_eq!(model.predict(&MlVector::Dense(vec![-1.5, 0.0])).unwrap(), 0.0);
    }

    #[test]
    fn kmeans_cosine_clusters_by_direction_and_roundtrips_parquet() {
        let points = vec![
            MlVector::Dense(vec![1.0, 0.0]),
            MlVector::Dense(vec![10.0, 0.1]),
            MlVector::Dense(vec![0.0, 1.0]),
            MlVector::Dense(vec![0.1, 10.0]),
        ];
        let cfg = KMeansConfig::new(2)
            .unwrap()
            .with_distance_measure(KMeansDistanceMeasure::Cosine)
            .with_seed(42);
        let model = KMeans::fit(&points, cfg).unwrap();
        assert_eq!(model.distance_measure(), KMeansDistanceMeasure::Cosine);
        assert_eq!(
            model.predict(&MlVector::Dense(vec![1.0, 0.0])).unwrap(),
            model.predict(&MlVector::Dense(vec![100.0, 0.5])).unwrap()
        );
        assert_ne!(
            model.predict(&MlVector::Dense(vec![1.0, 0.0])).unwrap(),
            model.predict(&MlVector::Dense(vec![0.0, 1.0])).unwrap()
        );
        let dir = std::env::temp_dir().join(format!("spark_ml_km_cos_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        model.save(&dir).unwrap();
        let loaded = KMeansModel::load(&dir).unwrap();
        assert_eq!(loaded.distance_measure(), KMeansDistanceMeasure::Cosine);
        assert_eq!(
            loaded.predict(&MlVector::Dense(vec![50.0, 0.1])).unwrap(),
            model.predict(&MlVector::Dense(vec![50.0, 0.1])).unwrap()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn naive_bayes_bernoulli_complement_gaussian_and_parquet_roundtrip() {
        // Bernoulli (0/1 features)
        let b_samples = vec![
            MlVector::Dense(vec![1.0, 0.0]),
            MlVector::Dense(vec![1.0, 0.0]),
            MlVector::Dense(vec![0.0, 1.0]),
            MlVector::Dense(vec![0.0, 1.0]),
        ];
        let labels = vec![0.0, 0.0, 1.0, 1.0];
        let b_model = NaiveBayes::fit(
            &b_samples,
            &labels,
            NaiveBayesConfig::new().with_model_type(NaiveBayesModelType::Bernoulli),
        )
        .unwrap();
        assert_eq!(b_model.predict(&MlVector::Dense(vec![1.0, 0.0])).unwrap(), 0.0);
        assert_eq!(b_model.predict(&MlVector::Dense(vec![0.0, 1.0])).unwrap(), 1.0);

        // Complement
        let c_samples = vec![
            MlVector::Dense(vec![5.0, 0.0]),
            MlVector::Dense(vec![4.0, 1.0]),
            MlVector::Dense(vec![0.0, 5.0]),
            MlVector::Dense(vec![1.0, 4.0]),
        ];
        let c_model = NaiveBayes::fit(
            &c_samples,
            &labels,
            NaiveBayesConfig::new().with_model_type(NaiveBayesModelType::Complement),
        )
        .unwrap();
        assert_eq!(c_model.predict(&MlVector::Dense(vec![6.0, 0.0])).unwrap(), 0.0);
        assert_eq!(c_model.predict(&MlVector::Dense(vec![0.0, 6.0])).unwrap(), 1.0);

        // Gaussian (negative features allowed + sigma persisted in Spark Parquet layout)
        let g_samples = vec![
            MlVector::Dense(vec![-5.0, -4.0]),
            MlVector::Dense(vec![-4.5, -5.0]),
            MlVector::Dense(vec![5.0, 4.0]),
            MlVector::Dense(vec![4.5, 5.0]),
        ];
        let g_model = NaiveBayes::fit(
            &g_samples,
            &labels,
            NaiveBayesConfig::new().with_model_type(NaiveBayesModelType::Gaussian),
        )
        .unwrap();
        assert_eq!(g_model.predict(&MlVector::Dense(vec![-4.8, -4.5])).unwrap(), 0.0);
        assert_eq!(g_model.predict(&MlVector::Dense(vec![4.8, 4.5])).unwrap(), 1.0);
        let dir = std::env::temp_dir().join(format!("spark_ml_nb_gauss_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        g_model.save(&dir).unwrap();
        let loaded = NaiveBayesModel::load(&dir).unwrap();
        assert_eq!(loaded.model_type(), NaiveBayesModelType::Gaussian);
        assert_eq!(loaded.predict(&MlVector::Dense(vec![-4.8, -4.5])).unwrap(), 0.0);
        assert_eq!(loaded.predict(&MlVector::Dense(vec![4.8, 4.5])).unwrap(), 1.0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mlp_gd_glr_binomial_probit_and_one_vs_rest_linear_svc() {
        let samples = vec![
            MlVector::Dense(vec![-2.0, -2.0]),
            MlVector::Dense(vec![-1.5, -2.5]),
            MlVector::Dense(vec![2.0, 2.0]),
            MlVector::Dense(vec![2.5, 1.5]),
        ];
        let labels = vec![0.0, 0.0, 1.0, 1.0];

        // MLP with gd solver
        let mlp = MultilayerPerceptronClassifier::new()
            .with_layers(vec![2, 3, 2])
            .unwrap()
            .with_solver("gd")
            .with_step_size(0.5)
            .with_max_iter(200)
            .with_seed(7)
            .fit(&samples, &labels)
            .unwrap();
        assert_eq!(mlp.predict(&MlVector::Dense(vec![-2.0, -2.0])).unwrap(), 0.0);
        assert_eq!(mlp.predict(&MlVector::Dense(vec![2.0, 2.0])).unwrap(), 1.0);

        // GLR Binomial + Probit
        let glr = GeneralizedLinearRegression::new()
            .with_family(GlrFamily::Binomial)
            .with_link(GlrLink::Probit)
            .with_reg_param(0.01)
            .fit(&samples, &labels)
            .unwrap();
        assert!(glr.predict(&MlVector::Dense(vec![-2.0, -2.0])).unwrap() < 0.2);
        assert!(glr.predict(&MlVector::Dense(vec![2.0, 2.0])).unwrap() > 0.8);

        // OneVsRest with LinearSVC base classifier (3 classes) + save/load
        let ovr_samples = vec![
            MlVector::Dense(vec![3.0, 0.0, 0.0]),
            MlVector::Dense(vec![2.5, 0.1, 0.0]),
            MlVector::Dense(vec![0.0, 3.0, 0.0]),
            MlVector::Dense(vec![0.1, 2.5, 0.0]),
            MlVector::Dense(vec![0.0, 0.0, 3.0]),
            MlVector::Dense(vec![0.0, 0.1, 2.5]),
        ];
        let ovr_labels = vec![0.0, 0.0, 1.0, 1.0, 2.0, 2.0];
        let ovr = OneVsRest::new()
            .with_base_classifier(OneVsRestBaseClassifier::LinearSVC(LinearSVC::new()))
            .fit(&ovr_samples, &ovr_labels)
            .unwrap();
        assert_eq!(ovr.predict(&MlVector::Dense(vec![3.0, 0.0, 0.0])).unwrap(), 0.0);
        assert_eq!(ovr.predict(&MlVector::Dense(vec![0.0, 3.0, 0.0])).unwrap(), 1.0);
        assert_eq!(ovr.predict(&MlVector::Dense(vec![0.0, 0.0, 3.0])).unwrap(), 2.0);
        let dir = std::env::temp_dir().join(format!("spark_ml_ovr_svc_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        ovr.save(&dir).unwrap();
        let loaded_ovr = OneVsRestModel::load(&dir).unwrap();
        assert_eq!(loaded_ovr.num_classes(), 3);
        assert_eq!(loaded_ovr.predict(&MlVector::Dense(vec![0.0, 0.0, 3.0])).unwrap(), 2.0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cross_engine_spark_4_3_model_persistence_roundtrip() {
        let spark_dir = std::path::Path::new("/tmp/spark43_ml_cross");
        if !spark_dir.exists() {
            return;
        }
        // Load all 5 models saved by Apache Spark 4.3.0
        let lr = LinearRegressionModel::load(spark_dir.join("lr")).expect("load Spark LR");
        assert!((lr.predict(&MlVector::Dense(vec![1.0, 1.0])).unwrap() - 3.0).abs() < 1e-3);

        let km = KMeansModel::load(spark_dir.join("km_cos")).expect("load Spark KMeans cosine");
        assert_eq!(km.distance_measure(), KMeansDistanceMeasure::Cosine);
        assert_ne!(
            km.predict(&MlVector::Dense(vec![1.0, 0.0])).unwrap(),
            km.predict(&MlVector::Dense(vec![0.0, 1.0])).unwrap()
        );

        let nb = NaiveBayesModel::load(spark_dir.join("nb_gauss")).expect("load Spark NB gaussian");
        assert_eq!(nb.model_type(), NaiveBayesModelType::Gaussian);
        assert_eq!(nb.predict(&MlVector::Dense(vec![1.5, 0.0])).unwrap(), 0.0);
        assert_eq!(nb.predict(&MlVector::Dense(vec![0.0, 1.5])).unwrap(), 1.0);

        let svc = LinearSVCModel::load(spark_dir.join("svc_no_int")).expect("load Spark LinearSVC");
        assert_eq!(svc.intercept(), 0.0);

        let glr = GeneralizedLinearRegressionModel::load(spark_dir.join("glr_binom"))
            .expect("load Spark GLR binomial+probit");
        assert_eq!(glr.family(), GlrFamily::Binomial);
        assert_eq!(glr.link(), GlrLink::Probit);

        // Save models from spark-rust for Spark 4.3.0 to load back
        let out_root = std::path::Path::new("/tmp/spark_rust_ml_cross");
        let _ = std::fs::remove_dir_all(out_root);
        lr.save(out_root.join("lr")).expect("save LR");
        km.save(out_root.join("km_cos")).expect("save KMeans cosine");
        nb.save(out_root.join("nb_gauss")).expect("save NB gaussian");
        svc.save(out_root.join("svc_no_int")).expect("save LinearSVC");
        glr.save(out_root.join("glr_binom")).expect("save GLR binomial");
    }
}
