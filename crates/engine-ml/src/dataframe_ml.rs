//! Minimal local DataFrame ML orchestration (Spark `Estimator` /
//! `Transformer` / `Pipeline` semantics over typed columns).
//!
//! Spark's DataFrame ML API (`Pipeline.fit(df)`, stage `transform(df)`)
//! is reproduced at the local-core level: a columnar `MlDataFrame`, the
//! `DfEstimator`/`DfTransformer` stage traits, and a `Pipeline` that
//! fits estimator stages in order and applies transformers. Stages wrap
//! the existing vector cores (VectorAssembler, StringIndexer, scalers,
//! Normalizer, LinearRegression, LogisticRegression). This does not
//! register SQL functions or expose the stages through Spark Connect;
//! it closes the local Estimator/Transformer/Pipeline orchestration gap.

use crate::string_indexer::{StringIndexer, StringIndexerModel};
use crate::{
    FittedMinMaxScaler, FittedStandardScaler, LinearRegression, LogisticRegression,
    LogisticRegressionConfig, MinMaxScaler, MlVector, Normalizer, StandardScaler, VectorAssembler,
    VectorAssemblerValue,
};
use std::fmt;

/// A typed data column in an [`MlDataFrame`].
#[derive(Clone, Debug, PartialEq)]
pub enum MlColumn {
    Float64(Vec<Option<f64>>),
    Utf8(Vec<Option<String>>),
    Vector(Vec<Option<MlVector>>),
}

impl MlColumn {
    pub fn len(&self) -> usize {
        match self {
            MlColumn::Float64(values) => values.len(),
            MlColumn::Utf8(values) => values.len(),
            MlColumn::Vector(values) => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum DataFrameMlError {
    MissingColumn(String),
    WrongColumnType(&'static str),
    RowCountMismatch,
    NullValue { column: String, row: usize },
    Core(String),
}

impl fmt::Display for DataFrameMlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingColumn(name) => write!(f, "column not found: {name}"),
            Self::WrongColumnType(detail) => write!(f, "wrong column type: {detail}"),
            Self::RowCountMismatch => write!(f, "columns have differing row counts"),
            Self::NullValue { column, row } => {
                write!(f, "null value in column {column} at row {row}")
            }
            Self::Core(detail) => write!(f, "stage failed: {detail}"),
        }
    }
}

impl std::error::Error for DataFrameMlError {}

fn core<E: fmt::Display>(error: E) -> DataFrameMlError {
    DataFrameMlError::Core(error.to_string())
}

/// Minimal columnar frame for local DataFrame ML stages.
#[derive(Clone, Debug, PartialEq)]
pub struct MlDataFrame {
    columns: Vec<(String, MlColumn)>,
}

impl MlDataFrame {
    pub fn new(columns: Vec<(String, MlColumn)>) -> Result<Self, DataFrameMlError> {
        let mut rows: Option<usize> = None;
        for (_, column) in &columns {
            match rows {
                None => rows = Some(column.len()),
                Some(expected) if expected != column.len() => {
                    return Err(DataFrameMlError::RowCountMismatch);
                }
                _ => {}
            }
        }
        Ok(Self { columns })
    }

    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|(name, _)| name.as_str()).collect()
    }

    pub fn num_rows(&self) -> usize {
        self.columns.first().map(|(_, c)| c.len()).unwrap_or(0)
    }

    pub fn column(&self, name: &str) -> Result<&MlColumn, DataFrameMlError> {
        self.columns
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, c)| c)
            .ok_or_else(|| DataFrameMlError::MissingColumn(name.to_string()))
    }

    pub fn float_column(&self, name: &str) -> Result<&Vec<Option<f64>>, DataFrameMlError> {
        match self.column(name)? {
            MlColumn::Float64(values) => Ok(values),
            _ => Err(DataFrameMlError::WrongColumnType("expected Float64 column")),
        }
    }

    pub fn float_labels(&self, name: &str) -> Result<Vec<f64>, DataFrameMlError> {
        self.float_column(name)?
            .iter()
            .enumerate()
            .map(|(row, v)| {
                v.ok_or_else(|| DataFrameMlError::NullValue {
                    column: name.to_string(),
                    row,
                })
            })
            .collect()
    }

    pub fn string_column(&self, name: &str) -> Result<&Vec<Option<String>>, DataFrameMlError> {
        match self.column(name)? {
            MlColumn::Utf8(values) => Ok(values),
            _ => Err(DataFrameMlError::WrongColumnType("expected Utf8 column")),
        }
    }

    pub fn vector_column(&self, name: &str) -> Result<Vec<MlVector>, DataFrameMlError> {
        match self.column(name)? {
            MlColumn::Vector(values) => values
                .iter()
                .enumerate()
                .map(|(row, v)| {
                    v.clone().ok_or_else(|| DataFrameMlError::NullValue {
                        column: name.to_string(),
                        row,
                    })
                })
                .collect(),
            _ => Err(DataFrameMlError::WrongColumnType("expected Vector column")),
        }
    }

    /// Add or replace a column, validating row counts.
    pub fn with_column(
        &self,
        name: impl Into<String>,
        column: MlColumn,
    ) -> Result<MlDataFrame, DataFrameMlError> {
        if !self.columns.is_empty() && column.len() != self.num_rows() {
            return Err(DataFrameMlError::RowCountMismatch);
        }
        let name = name.into();
        let mut columns = self.columns.clone();
        if let Some(slot) = columns.iter_mut().find(|(n, _)| *n == name) {
            slot.1 = column;
        } else {
            columns.push((name, column));
        }
        MlDataFrame::new(columns)
    }
}

/// A fitted stage that transforms a frame (Spark `Transformer`).
pub trait DfTransformer: Send + Sync {
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError>;
    fn clone_box(&self) -> Box<dyn DfTransformer>;
}

macro_rules! impl_clone_box {
    ($type:ty) => {
        fn clone_box(&self) -> Box<dyn DfTransformer> {
            Box::new(self.clone())
        }
    };
}

/// An unfitted stage that learns from a frame (Spark `Estimator`).
pub trait DfEstimator: Send + Sync {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError>;
}

/// One stage of a [`Pipeline`] (Spark `PipelineStage`).
pub enum PipelineStage {
    Transformer(Box<dyn DfTransformer>),
    Estimator(Box<dyn DfEstimator>),
}

/// Spark `Pipeline`: fit estimator stages in order, applying each
/// stage's transform to the working frame as it goes.
pub struct DataFramePipeline {
    stages: Vec<PipelineStage>,
}

impl DataFramePipeline {
    pub fn new(stages: Vec<PipelineStage>) -> Self {
        Self { stages }
    }

    pub fn fit(&self, df: &MlDataFrame) -> Result<DataFramePipelineModel, DataFrameMlError> {
        let mut current = df.clone();
        let mut fitted: Vec<Box<dyn DfTransformer>> = Vec::new();
        for stage in &self.stages {
            match stage {
                PipelineStage::Transformer(transformer) => {
                    current = transformer.transform(&current)?;
                    fitted.push(transformer.clone_box());
                }
                PipelineStage::Estimator(estimator) => {
                    let model = estimator.fit_model(&current)?;
                    current = model.transform(&current)?;
                    fitted.push(model);
                }
            }
        }
        Ok(DataFramePipelineModel { stages: fitted })
    }
}

/// Spark `PipelineModel`: applies fitted stages in order.
pub struct DataFramePipelineModel {
    stages: Vec<Box<dyn DfTransformer>>,
}

impl DataFramePipelineModel {
    pub fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let mut current = df.clone();
        for stage in &self.stages {
            current = stage.transform(&current)?;
        }
        Ok(current)
    }

    pub fn num_stages(&self) -> usize {
        self.stages.len()
    }
}

// MARKER traits to keep Pipeline fit semantics explicit in docs/tests.

/// `VectorAssembler` stage (Transformer).
#[derive(Clone, Debug, PartialEq)]
pub struct VectorAssemblerStage {
    assembler: VectorAssembler,
}

impl VectorAssemblerStage {
    pub fn new(
        input_cols: Vec<String>,
        output_col: impl Into<String>,
    ) -> Result<Self, DataFrameMlError> {
        Ok(Self {
            assembler: VectorAssembler::new(input_cols, output_col).map_err(core)?,
        })
    }
}

impl DfTransformer for VectorAssemblerStage {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let names = df.column_names();
        self.assembler.validate_columns(&names).map_err(core)?;
        let mut assembled = Vec::with_capacity(df.num_rows());
        for row in 0..df.num_rows() {
            let mut row_values = Vec::with_capacity(self.assembler.input_cols().len());
            for name in self.assembler.input_cols() {
                match df.column(name)? {
                    MlColumn::Float64(column_values) => match column_values[row] {
                        Some(v) => row_values.push(VectorAssemblerValue::Numeric(v)),
                        None => row_values.push(VectorAssemblerValue::NullScalar),
                    },
                    MlColumn::Vector(vectors) => match &vectors[row] {
                        Some(v) => row_values.push(VectorAssemblerValue::Vector(v)),
                        None => row_values.push(VectorAssemblerValue::NullVector { size: 0 }),
                    },
                    MlColumn::Utf8(_) => {
                        return Err(DataFrameMlError::WrongColumnType(
                            "VectorAssembler inputs must be numeric or vector columns",
                        ));
                    }
                }
            }
            match self.assembler.transform(&row_values).map_err(core)? {
                Some(vector) => assembled.push(Some(vector)),
                None => assembled.push(None),
            }
        }
        df.with_column(
            self.assembler.output_col().to_string(),
            MlColumn::Vector(assembled),
        )
    }
}

/// `StringIndexer` estimator stage.
pub struct StringIndexerEstimator {
    input_col: String,
    output_col: String,
}

impl StringIndexerEstimator {
    pub fn new(input_col: impl Into<String>, output_col: impl Into<String>) -> Self {
        Self {
            input_col: input_col.into(),
            output_col: output_col.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct IndexedStringModel {
    model: StringIndexerModel,
    output_col: String,
}

impl DfTransformer for IndexedStringModel {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let values = df.string_column(&self.model.input_col())?;
        let indexed = self
            .model
            .transform(values)
            .map_err(|e| DataFrameMlError::Core(e.to_string()))?;
        let column = MlColumn::Float64(indexed.into_iter().map(Some).collect());
        df.with_column(self.output_col.clone(), column)
    }
}

impl DfEstimator for StringIndexerEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let values = df.string_column(&self.input_col)?;
        let indexer = StringIndexer::new(self.input_col.clone(), self.output_col.clone())
            .map_err(|e| DataFrameMlError::Core(e.to_string()))?;
        Ok(Box::new(IndexedStringModel {
            model: indexer.fit(values),
            output_col: self.output_col.clone(),
        }))
    }
}

/// `StandardScaler` estimator stage.
pub struct StandardScalerEstimator {
    input_col: String,
    output_col: String,
    with_mean: bool,
    with_std: bool,
}

impl StandardScalerEstimator {
    pub fn new(input_col: impl Into<String>, output_col: impl Into<String>) -> Self {
        Self {
            input_col: input_col.into(),
            output_col: output_col.into(),
            with_mean: false,
            with_std: true,
        }
    }

    pub fn with_mean(mut self, value: bool) -> Self {
        self.with_mean = value;
        self
    }

    pub fn with_std(mut self, value: bool) -> Self {
        self.with_std = value;
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
struct ScaledModel {
    fitted: FittedStandardScaler,
    input_col: String,
    output_col: String,
}

impl DfTransformer for ScaledModel {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let vectors = df.vector_column(&self.input_col)?;
        let mut out = Vec::with_capacity(vectors.len());
        for vector in &vectors {
            out.push(Some(self.fitted.transform(vector).map_err(core)?));
        }
        df.with_column(self.output_col.clone(), MlColumn::Vector(out))
    }
}

impl DfEstimator for StandardScalerEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let vectors = df.vector_column(&self.input_col)?;
        let fitted = StandardScaler::new()
            .with_input_col(self.input_col.clone())
            .with_output_col(self.output_col.clone())
            .with_mean(self.with_mean)
            .with_std(self.with_std)
            .fit(&vectors)
            .map_err(core)?;
        Ok(Box::new(ScaledModel {
            fitted,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        }))
    }
}

/// `MinMaxScaler` estimator stage.
pub struct MinMaxScalerEstimator {
    input_col: String,
    output_col: String,
    min: f64,
    max: f64,
}

impl MinMaxScalerEstimator {
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
        min: f64,
        max: f64,
    ) -> Result<Self, DataFrameMlError> {
        Ok(Self {
            input_col: input_col.into(),
            output_col: output_col.into(),
            min,
            max,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
struct MinMaxScaledModel {
    fitted: FittedMinMaxScaler,
    input_col: String,
    output_col: String,
}

impl DfTransformer for MinMaxScaledModel {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let vectors = df.vector_column(&self.input_col)?;
        let mut out = Vec::with_capacity(vectors.len());
        for vector in &vectors {
            out.push(Some(self.fitted.transform(vector).map_err(core)?));
        }
        df.with_column(self.output_col.clone(), MlColumn::Vector(out))
    }
}

impl DfEstimator for MinMaxScalerEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let vectors = df.vector_column(&self.input_col)?;
        let fitted = MinMaxScaler::new(self.min, self.max)
            .map_err(core)?
            .fit(&vectors)
            .map_err(core)?;
        Ok(Box::new(MinMaxScaledModel {
            fitted,
            input_col: self.input_col.clone(),
            output_col: self.output_col.clone(),
        }))
    }
}

/// `Normalizer` transformer stage.
#[derive(Clone, Debug, PartialEq)]
pub struct NormalizerStage {
    normalizer: Normalizer,
    input_col: String,
    output_col: String,
}

impl NormalizerStage {
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
        p: f64,
    ) -> Result<Self, DataFrameMlError> {
        Ok(Self {
            normalizer: Normalizer::new().with_p(p).map_err(core)?,
            input_col: input_col.into(),
            output_col: output_col.into(),
        })
    }
}

impl DfTransformer for NormalizerStage {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let vectors = df.vector_column(&self.input_col)?;
        let mut out = Vec::with_capacity(vectors.len());
        for vector in &vectors {
            out.push(Some(self.normalizer.transform(vector).map_err(core)?));
        }
        df.with_column(self.output_col.clone(), MlColumn::Vector(out))
    }
}

/// `LinearRegression` estimator stage (prediction column).
pub struct LinearRegressionEstimator {
    features_col: String,
    label_col: String,
    prediction_col: String,
}

impl LinearRegressionEstimator {
    pub fn new(
        features_col: impl Into<String>,
        label_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        Self {
            features_col: features_col.into(),
            label_col: label_col.into(),
            prediction_col: prediction_col.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct LinearRegressionStageModel {
    model: crate::LinearRegressionModel,
    features_col: String,
    prediction_col: String,
}

impl DfTransformer for LinearRegressionStageModel {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let features = df.vector_column(&self.features_col)?;
        let mut out = Vec::with_capacity(features.len());
        for vector in &features {
            out.push(Some(self.model.predict(vector).map_err(core)?));
        }
        df.with_column(self.prediction_col.clone(), MlColumn::Float64(out))
    }
}

impl DfEstimator for LinearRegressionEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let features = df.vector_column(&self.features_col)?;
        let labels = df.float_labels(&self.label_col)?;
        let model = LinearRegression::new()
            .fit(&features, &labels, None)
            .map_err(core)?;
        Ok(Box::new(LinearRegressionStageModel {
            model,
            features_col: self.features_col.clone(),
            prediction_col: self.prediction_col.clone(),
        }))
    }
}

/// `LogisticRegression` estimator stage (binary prediction column).
pub struct LogisticRegressionEstimator {
    features_col: String,
    label_col: String,
    prediction_col: String,
    config: LogisticRegressionConfig,
}

impl LogisticRegressionEstimator {
    pub fn new(
        features_col: impl Into<String>,
        label_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        Self {
            features_col: features_col.into(),
            label_col: label_col.into(),
            prediction_col: prediction_col.into(),
            config: LogisticRegressionConfig::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct LogisticStageModel {
    model: crate::LogisticRegressionModel,
    features_col: String,
    prediction_col: String,
}

impl DfTransformer for LogisticStageModel {
    impl_clone_box!(Self);
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let features = df.vector_column(&self.features_col)?;
        let mut out = Vec::with_capacity(features.len());
        for vector in &features {
            out.push(Some(self.model.predict(vector).map_err(core)?));
        }
        df.with_column(self.prediction_col.clone(), MlColumn::Float64(out))
    }
}

impl DfEstimator for LogisticRegressionEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let features = df.vector_column(&self.features_col)?;
        let labels = df.float_labels(&self.label_col)?;
        let model =
            LogisticRegression::fit(&features, &labels, None, self.config.clone()).map_err(core)?;
        Ok(Box::new(LogisticStageModel {
            model,
            features_col: self.features_col.clone(),
            prediction_col: self.prediction_col.clone(),
        }))
    }
}

/// `RFormula` estimator stage (DataFrame surface over the typed-column core).
pub struct RFormulaEstimator {
    formula: String,
    features_col: String,
    label_col: String,
}

impl RFormulaEstimator {
    pub fn new(formula: impl Into<String>) -> Self {
        Self {
            formula: formula.into(),
            features_col: "features".to_string(),
            label_col: "label".to_string(),
        }
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }
}

struct RFormulaStageModel {
    model: crate::RFormulaModel,
    features_col: String,
    label_col: String,
}

impl Clone for RFormulaStageModel {
    fn clone(&self) -> Self {
        Self {
            model: self.model.clone(),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
        }
    }
}

impl std::fmt::Debug for RFormulaStageModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RFormulaStageModel")
            .field("features_col", &self.features_col)
            .field("label_col", &self.label_col)
            .finish()
    }
}

impl PartialEq for RFormulaStageModel {
    fn eq(&self, other: &Self) -> bool {
        self.model == other.model
            && self.features_col == other.features_col
            && self.label_col == other.label_col
    }
}

fn formula_columns(
    df: &MlDataFrame,
) -> Result<Vec<(String, crate::FormulaColumn)>, DataFrameMlError> {
    let mut out = Vec::with_capacity(df.column_names().len());
    for name in df.column_names() {
        let column = match df.column(name)? {
            MlColumn::Float64(values) => crate::FormulaColumn::Numeric(values.clone()),
            MlColumn::Utf8(values) => crate::FormulaColumn::Categorical(values.clone()),
            MlColumn::Vector(_) => {
                return Err(DataFrameMlError::WrongColumnType(
                    "RFormula inputs must be numeric or string columns",
                ));
            }
        };
        out.push((name.to_string(), column));
    }
    Ok(out)
}

impl DfTransformer for RFormulaStageModel {
    fn transform(&self, df: &MlDataFrame) -> Result<MlDataFrame, DataFrameMlError> {
        let owned = formula_columns(df)?;
        let refs: Vec<(&str, crate::FormulaColumn)> =
            owned.iter().map(|(n, c)| (n.as_str(), c.clone())).collect();
        let (features, labels) = self
            .model
            .transform(&refs)
            .map_err(|e| DataFrameMlError::Core(e.to_string()))?;
        let with_features = df.with_column(
            self.features_col.clone(),
            MlColumn::Vector(features.into_iter().map(Some).collect()),
        )?;
        with_features.with_column(
            self.label_col.clone(),
            MlColumn::Float64(labels.into_iter().map(Some).collect()),
        )
    }

    impl_clone_box!(Self);
}

impl DfEstimator for RFormulaEstimator {
    fn fit_model(&self, df: &MlDataFrame) -> Result<Box<dyn DfTransformer>, DataFrameMlError> {
        let owned = formula_columns(df)?;
        let refs: Vec<(&str, crate::FormulaColumn)> =
            owned.iter().map(|(n, c)| (n.as_str(), c.clone())).collect();
        let model = crate::RFormula::new(self.formula.clone())
            .fit(&refs)
            .map_err(|e| DataFrameMlError::Core(e.to_string()))?;
        Ok(Box::new(RFormulaStageModel {
            model,
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
        }))
    }
}
