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

mod als;
mod binarizer;
mod binary_classification_evaluator;
mod bisecting_kmeans;
mod bucketizer;
mod chi_sq_selector;
mod clustering_evaluator;
mod count_vectorizer;
mod dct;
mod decision_tree;
mod elementwise_product;
mod feature_hasher;
mod fpgrowth;
mod gaussian_mixture;
mod hashing_tf;
mod idf;
mod imputer;
mod index_to_string;
mod interaction;
mod linear_regression;
mod locale;
mod logistic_regression;
mod max_abs_scaler;
mod multiclass_evaluator;
mod multilabel_evaluator;
mod normalizer;
mod one_hot_encoder;
mod pca;
mod polynomial_expansion;
mod prefix_span;
mod quantile_discretizer;
mod random_forest;
mod ranking_evaluator;
mod regex_tokenizer;
mod regression_evaluator;
mod robust_scaler;
mod statistics;
mod stop_words_remover;
mod string_indexer;
mod text_features;
mod univariate_feature_selector;
mod variance_threshold_selector;
mod vector_assembler;
mod vector_indexer;
mod vector_size_hint;
mod vector_slicer;
mod word2vec;
pub use als::{ALS, ALSError, ALSModel, Rating, Recommendation};
pub use binarizer::{Binarizer, BinarizerError};
pub use binary_classification_evaluator::{
    BinaryClassificationEvaluatorError, BinaryClassificationMetrics,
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
pub use dct::{DCT, DCTError};
pub use decision_tree::{
    DecisionTreeClassificationModel, DecisionTreeClassifier, DecisionTreeError,
    DecisionTreeImpurity, DecisionTreeRegressionModel, DecisionTreeRegressor, MAX_LOCAL_TREE_CELLS,
    MAX_LOCAL_TREE_CLASSES, MAX_LOCAL_TREE_NODES, MAX_LOCAL_TREE_ROWS, MAX_LOCAL_TREE_WORK,
};
pub use elementwise_product::{ElementwiseProduct, ElementwiseProductError};
pub use feature_hasher::{FeatureHasher, FeatureHasherError, FeatureHasherValue};
pub use fpgrowth::{AssociationRule, FPGrowth, FPGrowthError, FPGrowthModel, FrequentItemset};
pub use gaussian_mixture::{
    GaussianCovariance, GaussianMixture, GaussianMixtureConfig, GaussianMixtureError,
    GaussianMixtureModel, MAX_LOCAL_GMM_CELLS, MAX_LOCAL_GMM_DIMENSIONS, MAX_LOCAL_GMM_ITERATIONS,
    MAX_LOCAL_GMM_ROWS,
};
pub use hashing_tf::{HashingTF, HashingTFError, HashingTerm, murmur3_hash};
pub use idf::{IDF, IDFError, IDFModel};
pub use imputer::{ImputationStrategy, Imputer, ImputerError, ImputerModel};
pub use index_to_string::{IndexToString, IndexToStringError};
pub use interaction::{Interaction, InteractionError, InteractionInput};
pub use linear_regression::{LinearRegression, LinearRegressionError, LinearRegressionModel};
pub use logistic_regression::{
    LogisticRegression, LogisticRegressionConfig, LogisticRegressionError, LogisticRegressionModel,
};
pub use max_abs_scaler::{MaxAbsScaler, MaxAbsScalerError, MaxAbsScalerModel};
pub use multiclass_evaluator::{MulticlassClassificationError, MulticlassClassificationMetrics};
pub use multilabel_evaluator::{
    MultilabelClassificationError, MultilabelClassificationMetrics, MultilabelExample,
};
pub use normalizer::{Normalizer, NormalizerError};
pub use one_hot_encoder::{
    OneHotEncoder, OneHotEncoderError, OneHotEncoderHandleInvalid, OneHotEncoderModel,
};
pub use pca::{PCA, PCAError, PCAModel};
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
pub use random_forest::{
    MAX_LOCAL_FOREST_TOTAL_CELLS, MAX_LOCAL_FOREST_TREE_CELLS, MAX_LOCAL_FOREST_TREES,
    RandomForestClassificationModel, RandomForestClassifier, RandomForestError,
};
pub use ranking_evaluator::{RankingEvaluatorError, RankingMetrics, RankingQuery};
pub use regex_tokenizer::{RegexTokenizer, RegexTokenizerError};
pub use regression_evaluator::{RegressionEvaluatorError, RegressionMetric, RegressionMetrics};
pub use robust_scaler::{RobustScaler, RobustScalerError, RobustScalerModel};
pub use statistics::{
    CorrelationMethod, MultivariateStatisticalSummary, Statistics, StatisticsError,
};
pub use stop_words_remover::{StopWordsRemover, StopWordsRemoverError};
pub use string_indexer::{
    StringIndexer, StringIndexerError, StringIndexerHandleInvalid, StringIndexerModel,
    StringIndexerOrder,
};
pub use text_features::{NGram, TextFeatureError, Tokenizer};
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
/// `kind` is 0 for dense and 1 for sparse. Dense values leave `size` and
/// `indices` null; sparse values provide all three payload fields.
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
        }
    }
}

impl std::error::Error for KMeansError {}

/// Errors from the local Rust MinMaxScaler algorithm core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MinMaxScalerError {
    EmptyInput,
    InvalidRange,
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
}

impl fmt::Display for MinMaxScalerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "MinMaxScaler requires at least one input vector"),
            Self::InvalidRange => {
                write!(f, "MinMaxScaler output range must be finite and increasing")
            }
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
    NonFiniteOutput {
        index: usize,
    },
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
            Self::NonFiniteOutput { index } => write!(
                f,
                "StandardScaler transformed value at index {index} is not finite"
            ),
        }
    }
}

impl std::error::Error for StandardScalerError {}

/// Local configuration for the Rust MinMaxScaler algorithm core.
///
/// This is not Spark's DataFrame `Estimator`; it only carries the output range
/// for fitting over a slice of [`MlVector`] values.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MinMaxScaler {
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
        Ok(Self { min, max })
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
            minima,
            maxima,
            output_min: self.min,
            output_max: self.max,
        })
    }
}

/// Fitted local MinMaxScaler state over [`MlVector`] values.
///
/// This is not Spark's `MinMaxScalerModel` and does not expose DataFrame,
/// Param, persistence, or pipeline behavior.
#[derive(Clone, Debug, PartialEq)]
pub struct FittedMinMaxScaler {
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StandardScaler {
    with_mean: bool,
    with_std: bool,
}

impl Default for StandardScaler {
    fn default() -> Self {
        Self {
            with_mean: false,
            with_std: true,
        }
    }
}

impl StandardScaler {
    pub fn new() -> Self {
        Self::default()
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
            means,
            standard_deviations,
            with_mean: self.with_mean,
            with_std: self.with_std,
        })
    }
}

/// Fitted local StandardScaler statistics and vector transformation.
///
/// This is not Spark's DataFrame `StandardScalerModel`; Params, Arrow/DataFrame
/// integration, persistence, and pipeline behavior remain outside this core.
#[derive(Clone, Debug, PartialEq)]
pub struct FittedStandardScaler {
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
#[derive(Clone, Debug, PartialEq)]
pub struct KMeansConfig {
    k: usize,
    max_iterations: usize,
    tolerance: f64,
    seed: u64,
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
        })
    }

    pub fn with_max_iterations(mut self, iterations: usize) -> Result<Self, KMeansError> {
        if iterations == 0 {
            return Err(KMeansError::InvalidMaxIterations(iterations));
        }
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
        if config.max_iterations == 0 {
            return Err(KMeansError::InvalidMaxIterations(config.max_iterations));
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

        let mut random = SplitMix64::new(config.seed);
        let mut centroids = initialize_kmeans_plus_plus(&dense_points, config.k, &mut random)?;
        let mut iterations = 0;

        for iteration in 0..config.max_iterations {
            let mut sums = vec![vec![0.0; dimension]; config.k];
            let mut counts = vec![0usize; config.k];
            for point in &dense_points {
                let cluster = closest_centroid(point, &centroids)?.0;
                counts[cluster] += 1;
                for (sum, value) in sums[cluster].iter_mut().zip(point) {
                    *sum += value;
                }
            }

            let mut updated = Vec::with_capacity(config.k);
            let mut largest_movement = 0.0_f64;
            for cluster in 0..config.k {
                if counts[cluster] == 0 {
                    updated.push(centroids[cluster].clone());
                    continue;
                }
                let divisor = counts[cluster] as f64;
                let center = sums[cluster]
                    .iter()
                    .map(|sum| sum / divisor)
                    .collect::<Vec<_>>();
                let movement = squared_distance_dense(&centroids[cluster], &center)?;
                largest_movement = largest_movement.max(movement);
                updated.push(center);
            }
            centroids = updated;
            iterations = iteration + 1;
            if largest_movement.sqrt() <= config.tolerance {
                break;
            }
        }

        let mut training_cost = 0.0;
        for point in &dense_points {
            training_cost += closest_centroid(point, &centroids)?.1;
        }
        if !training_cost.is_finite() {
            return Err(KMeansError::NonFiniteDistance);
        }

        Ok(KMeansModel {
            centroids: centroids.into_iter().map(MlVector::Dense).collect(),
            iterations,
            training_cost,
        })
    }
}

/// Fitted local KMeans centers and prediction methods.
#[derive(Clone, Debug, PartialEq)]
pub struct KMeansModel {
    centroids: Vec<MlVector>,
    iterations: usize,
    training_cost: f64,
}

impl KMeansModel {
    pub fn centroids(&self) -> &[MlVector] {
        &self.centroids
    }

    pub fn iterations(&self) -> usize {
        self.iterations
    }

    pub fn training_cost(&self) -> f64 {
        self.training_cost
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
        Ok(closest_centroid(
            &dense,
            &self
                .centroids
                .iter()
                .map(MlVector::to_dense)
                .collect::<Vec<_>>(),
        )?
        .0)
    }

    pub fn predict_all(&self, points: &[MlVector]) -> Result<Vec<usize>, KMeansError> {
        points.iter().map(|point| self.predict(point)).collect()
    }
}

/// Configuration for the local Spark-style Multinomial Naive Bayes core.
///
/// This implements the multinomial event model with additive smoothing. It
/// does not represent Spark's DataFrame estimator parameters, weighted rows,
/// Bernoulli/Complement models, or model persistence format.
#[derive(Clone, Debug, PartialEq)]
pub struct NaiveBayesConfig {
    smoothing: f64,
}

impl Default for NaiveBayesConfig {
    fn default() -> Self {
        Self { smoothing: 1.0 }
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

    pub fn smoothing(&self) -> f64 {
        self.smoothing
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
            validate_multinomial_vector(vector, sample)?;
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
        let mut class_sample_counts = vec![0.0_f64; class_labels.len()];
        let mut class_feature_counts = vec![vec![0.0; dimension]; class_labels.len()];
        for (vector, &label) in samples.iter().zip(&normalized_labels) {
            let class_index = class_labels
                .binary_search_by(|candidate| candidate.total_cmp(&label))
                .expect("every validated label is in the sorted label list");
            class_sample_counts[class_index] += 1.0;
            accumulate_vector_counts(vector, &mut class_feature_counts[class_index])?;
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
        let log_feature_probabilities = class_feature_counts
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

        Ok(NaiveBayesModel {
            class_labels,
            log_priors,
            log_feature_probabilities,
            feature_count: dimension,
            smoothing: config.smoothing,
        })
    }
}

/// Fitted multinomial Naive Bayes parameters and local prediction methods.
#[derive(Clone, Debug, PartialEq)]
pub struct NaiveBayesModel {
    class_labels: Vec<f64>,
    log_priors: Vec<f64>,
    log_feature_probabilities: Vec<Vec<f64>>,
    feature_count: usize,
    smoothing: f64,
}

impl NaiveBayesModel {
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

    /// Return unnormalized multinomial log scores in `class_labels` order.
    pub fn predict_log_scores(&self, vector: &MlVector) -> Result<Vec<f64>, NaiveBayesError> {
        if vector.size() != self.feature_count {
            return Err(NaiveBayesError::DimensionMismatch {
                sample: 0,
                expected: self.feature_count,
                actual: vector.size(),
            });
        }
        validate_multinomial_vector(vector, 0)?;
        let mut scores = self.log_priors.clone();
        for_each_nonzero(vector, |index, value| {
            for (class, score) in scores.iter_mut().enumerate() {
                *score += value * self.log_feature_probabilities[class][index];
            }
        });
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

fn initialize_kmeans_plus_plus(
    points: &[Vec<f64>],
    k: usize,
    random: &mut SplitMix64,
) -> Result<Vec<Vec<f64>>, KMeansError> {
    let first = random.next_usize(points.len());
    let mut chosen = vec![false; points.len()];
    chosen[first] = true;
    let mut centroids = vec![points[first].clone()];
    let mut distances = vec![f64::INFINITY; points.len()];

    while centroids.len() < k {
        let mut total = 0.0;
        for (index, point) in points.iter().enumerate() {
            if chosen[index] {
                distances[index] = 0.0;
                continue;
            }
            let distance = squared_distance_dense(point, centroids.last().unwrap())?;
            distances[index] = distances[index].min(distance);
            total += distances[index];
        }
        if !total.is_finite() {
            return Err(KMeansError::NonFiniteDistance);
        }

        let next = if total == 0.0 {
            chosen.iter().position(|selected| !selected).unwrap()
        } else {
            let threshold = random.next_f64() * total;
            let mut prefix = 0.0;
            let mut picked = None;
            for (index, &distance) in distances.iter().enumerate() {
                if chosen[index] {
                    continue;
                }
                prefix += distance;
                if threshold < prefix {
                    picked = Some(index);
                    break;
                }
            }
            picked
                .or_else(|| chosen.iter().rposition(|selected| !selected))
                .unwrap()
        };
        chosen[next] = true;
        centroids.push(points[next].clone());
    }
    Ok(centroids)
}

fn closest_centroid(point: &[f64], centroids: &[Vec<f64>]) -> Result<(usize, f64), KMeansError> {
    let mut best = None;
    for (index, centroid) in centroids.iter().enumerate() {
        let distance = squared_distance_dense(point, centroid)?;
        if best.is_none_or(|(_, best_distance)| distance < best_distance) {
            best = Some((index, distance));
        }
    }
    best.ok_or(KMeansError::EmptyInput)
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

#[derive(Clone, Debug)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }

    fn next_usize(&mut self, upper_bound: usize) -> usize {
        let upper_bound = upper_bound as u64;
        let rejection_threshold = u64::MAX - (u64::MAX % upper_bound);
        loop {
            let value = self.next_u64();
            if value < rejection_threshold {
                return (value % upper_bound) as usize;
            }
        }
    }

    fn next_f64(&mut self) -> f64 {
        const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
        ((self.next_u64() >> 11) as f64) * SCALE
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
                kind: 0,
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
                    kind: 1,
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
            0 => Ok(Self::Dense(values)),
            1 => {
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
