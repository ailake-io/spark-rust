//! Local Pipeline orchestration for vector-level ML stages.
//!
//! Spark's Pipeline composes DataFrame estimators/transformers; this
//! local core composes our vector-level estimators and fitted
//! transformers sequentially (fit stage outputs feed the next stage).

use std::fmt;

use crate::{
    Binarizer, DCT, FittedMinMaxScaler, FittedStandardScaler, MaxAbsScaler, MinMaxScaler, MlVector,
    Normalizer, PCA, PCAModel, RobustScaler, StandardScaler,
};

/// Errors from pipeline fitting/transformation.
#[derive(Clone, Debug, PartialEq)]
pub enum PipelineError {
    EmptyInput,
    StageFailed(String),
    Persistence(String),
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Pipeline requires at least one sample"),
            Self::StageFailed(detail) => write!(f, "pipeline stage failed: {detail}"),
            Self::Persistence(detail) => write!(f, "pipeline persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for PipelineError {}

/// A fitted vector transformer usable as a pipeline stage.
pub trait PipelineStageVec: Send + Sync {
    fn transform_vector(
        &self,
        vector: &MlVector,
    ) -> Result<MlVector, Box<dyn std::error::Error + Send + Sync>>;

    fn transform_batch(
        &self,
        batch: &[MlVector],
    ) -> Result<Vec<MlVector>, Box<dyn std::error::Error + Send + Sync>> {
        batch
            .iter()
            .map(|vector| self.transform_vector(vector))
            .collect()
    }
}

/// An estimator that can be fitted as a pipeline stage.
pub trait VectorEstimator: Send + Sync {
    type Model: PipelineStageVec;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>>;
}

trait VectorEstimatorDyn: Send + Sync {
    fn fit_stage(
        &self,
        samples: &[MlVector],
    ) -> Result<Box<dyn PipelineStageVec>, Box<dyn std::error::Error + Send + Sync>>;
}

impl<E> VectorEstimatorDyn for E
where
    E: VectorEstimator,
    <E as VectorEstimator>::Model: 'static,
{
    fn fit_stage(
        &self,
        samples: &[MlVector],
    ) -> Result<Box<dyn PipelineStageVec>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(self.fit_vectors(samples)?))
    }
}

/// A sequential pipeline of vector estimators. Fit stages one by one,
/// feeding each stage's output into the next (Spark Pipeline order).
pub struct Pipeline {
    stages: Vec<Box<dyn VectorEstimatorDyn>>,
}

impl Pipeline {
    pub fn new() -> Self {
        Self { stages: Vec::new() }
    }

    pub fn add_stage<E>(mut self, stage: E) -> Self
    where
        E: VectorEstimator + 'static,
        <E as VectorEstimator>::Model: 'static,
    {
        self.stages.push(Box::new(stage));
        self
    }

    pub fn len(&self) -> usize {
        self.stages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }

    pub fn fit(&self, samples: &[MlVector]) -> Result<PipelineModel, PipelineError> {
        if samples.is_empty() {
            return Err(PipelineError::EmptyInput);
        }
        let mut current: Vec<MlVector> = samples.to_vec();
        let mut fitted_stages: Vec<Box<dyn PipelineStageVec>> = Vec::new();
        for stage in &self.stages {
            let fitted = stage
                .fit_stage(&current)
                .map_err(|e| PipelineError::StageFailed(e.to_string()))?;
            current = fitted
                .transform_batch(&current)
                .map_err(|e| PipelineError::StageFailed(e.to_string()))?;
            fitted_stages.push(fitted);
        }
        Ok(PipelineModel {
            stages: fitted_stages,
        })
    }
}

impl Default for Pipeline {
    fn default() -> Self {
        Self::new()
    }
}

/// A fitted pipeline: transform applies stages in order.
pub struct PipelineModel {
    stages: Vec<Box<dyn PipelineStageVec>>,
}

impl PipelineModel {
    pub fn len(&self) -> usize {
        self.stages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }

    pub fn transform(&self, samples: &[MlVector]) -> Result<Vec<MlVector>, PipelineError> {
        let mut current: Vec<MlVector> = samples.to_vec();
        for stage in &self.stages {
            current = stage
                .transform_batch(&current)
                .map_err(|e| PipelineError::StageFailed(e.to_string()))?;
        }
        Ok(current)
    }

    pub fn transform_vector(&self, vector: &MlVector) -> Result<MlVector, PipelineError> {
        let mut current = vector.clone();
        for stage in &self.stages {
            current = stage
                .transform_vector(&current)
                .map_err(|e| PipelineError::StageFailed(e.to_string()))?;
        }
        Ok(current)
    }
}

macro_rules! stage_adapter {
    ($model:ty, $err:ty) => {
        impl PipelineStageVec for $model {
            fn transform_vector(
                &self,
                vector: &MlVector,
            ) -> Result<MlVector, Box<dyn std::error::Error + Send + Sync>> {
                self.transform(vector)
                    .map_err(|e: $err| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            }
        }
    };
}

stage_adapter!(Normalizer, crate::NormalizerError);
stage_adapter!(Binarizer, crate::BinarizerError);
stage_adapter!(FittedStandardScaler, crate::StandardScalerError);
stage_adapter!(FittedMinMaxScaler, crate::MinMaxScalerError);
stage_adapter!(crate::MaxAbsScalerModel, crate::MaxAbsScalerError);
stage_adapter!(crate::RobustScalerModel, crate::RobustScalerError);
stage_adapter!(PCAModel, crate::pca::PCAError);
stage_adapter!(DCT, crate::DCTError);

impl VectorEstimator for StandardScaler {
    type Model = FittedStandardScaler;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        self.clone()
            .fit(samples)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

impl VectorEstimator for MinMaxScaler {
    type Model = FittedMinMaxScaler;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        self.clone()
            .fit(samples)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

impl VectorEstimator for MaxAbsScaler {
    type Model = crate::MaxAbsScalerModel;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        self.fit(samples)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

impl VectorEstimator for RobustScaler {
    type Model = crate::RobustScalerModel;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        self.fit(samples)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

impl VectorEstimator for PCA {
    type Model = PCAModel;

    fn fit_vectors(
        &self,
        samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        self.fit(samples)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }
}

/// Stateless transformers can also act as pipeline stages directly.
impl VectorEstimator for Normalizer {
    type Model = Normalizer;

    fn fit_vectors(
        &self,
        _samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.clone())
    }
}

impl VectorEstimator for Binarizer {
    type Model = Binarizer;

    fn fit_vectors(
        &self,
        _samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.clone())
    }
}

impl VectorEstimator for DCT {
    type Model = DCT;

    fn fit_vectors(
        &self,
        _samples: &[MlVector],
    ) -> Result<Self::Model, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.clone())
    }
}
