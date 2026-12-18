//! Local Rust core for Spark ML's `VectorSlicer`.
//!
//! Selection indices and feature names are emitted in Spark's order: explicit
//! indices first, then indices resolved from names. DataFrame schema metadata,
//! parameter persistence, and Transformer integration remain outside this core.

use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

/// Local VectorSlicer configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorSlicer {
    indices: Vec<i32>,
    names: Vec<String>,
}

impl VectorSlicer {
    pub fn new(indices: Vec<i32>, names: Vec<String>) -> Result<Self, VectorSlicerError> {
        validate_parameters(&indices, &names)?;
        Ok(Self { indices, names })
    }

    pub fn by_indices(indices: impl IntoIterator<Item = i32>) -> Result<Self, VectorSlicerError> {
        Self::new(indices.into_iter().collect(), Vec::new())
    }

    pub fn indices(&self) -> &[i32] {
        &self.indices
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// Slices a vector when only index parameters are configured.
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, VectorSlicerError> {
        if !self.names.is_empty() {
            return Err(VectorSlicerError::FeatureNamesRequired);
        }
        self.transform_with_feature_names(vector, None)
    }

    /// Slices a vector using the provided per-coordinate feature names when
    /// name parameters are configured. Name selections follow index selections.
    pub fn transform_with_feature_names(
        &self,
        vector: &MlVector,
        feature_names: Option<&[Option<String>]>,
    ) -> Result<MlVector, VectorSlicerError> {
        validate_parameters(&self.indices, &self.names)?;
        let size = vector.size();
        let mut selected = Vec::with_capacity(self.indices.len() + self.names.len());
        for &index in &self.indices {
            if index < 0 {
                return Err(VectorSlicerError::NegativeIndex(index));
            }
            let index = index as usize;
            if index >= size {
                return Err(VectorSlicerError::IndexOutOfBounds { index, size });
            }
            selected.push(index);
        }

        if !self.names.is_empty() {
            let feature_names = feature_names.ok_or(VectorSlicerError::FeatureNamesRequired)?;
            if feature_names.len() != size {
                return Err(VectorSlicerError::FeatureNameCountMismatch {
                    expected: size,
                    actual: feature_names.len(),
                });
            }
            for name in &self.names {
                let mut matches =
                    feature_names
                        .iter()
                        .enumerate()
                        .filter_map(|(index, candidate)| {
                            (candidate.as_deref() == Some(name.as_str())).then_some(index)
                        });
                let index = matches
                    .next()
                    .ok_or_else(|| VectorSlicerError::UnknownFeatureName(name.clone()))?;
                if matches.next().is_some() {
                    return Err(VectorSlicerError::AmbiguousFeatureName(name.clone()));
                }
                selected.push(index);
            }
        }

        let mut seen = std::collections::HashSet::with_capacity(selected.len());
        for &index in &selected {
            if !seen.insert(index) {
                return Err(VectorSlicerError::OverlappingSelection(index));
            }
        }

        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                selected.iter().map(|&index| values[index]).collect(),
            )),
            MlVector::Sparse(vector) => {
                let mut output_indices = Vec::new();
                let mut output_values = Vec::new();
                for (output_index, &input_index) in selected.iter().enumerate() {
                    if let Ok(stored_index) = vector.indices().binary_search(&input_index) {
                        let value = vector.values()[stored_index];
                        if value != 0.0 {
                            output_indices.push(output_index);
                            output_values.push(value);
                        }
                    }
                }
                Ok(MlVector::Sparse(SparseVector::new(
                    selected.len(),
                    output_indices,
                    output_values,
                )?))
            }
        }
    }
}

fn validate_parameters(indices: &[i32], names: &[String]) -> Result<(), VectorSlicerError> {
    if indices.is_empty() && names.is_empty() {
        return Err(VectorSlicerError::NoFeaturesSelected);
    }
    let mut seen_indices = std::collections::HashSet::with_capacity(indices.len());
    for &index in indices {
        if index < 0 {
            return Err(VectorSlicerError::NegativeIndex(index));
        }
        if !seen_indices.insert(index) {
            return Err(VectorSlicerError::DuplicateIndex(index));
        }
    }
    let mut seen_names = std::collections::HashSet::with_capacity(names.len());
    for name in names {
        if name.is_empty() {
            return Err(VectorSlicerError::EmptyFeatureName);
        }
        if !seen_names.insert(name) {
            return Err(VectorSlicerError::DuplicateFeatureName(name.clone()));
        }
    }
    Ok(())
}

/// Errors from local VectorSlicer configuration or transformation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VectorSlicerError {
    NoFeaturesSelected,
    NegativeIndex(i32),
    DuplicateIndex(i32),
    IndexOutOfBounds { index: usize, size: usize },
    EmptyFeatureName,
    DuplicateFeatureName(String),
    FeatureNamesRequired,
    FeatureNameCountMismatch { expected: usize, actual: usize },
    UnknownFeatureName(String),
    AmbiguousFeatureName(String),
    OverlappingSelection(usize),
    Vector(VectorError),
}

impl fmt::Display for VectorSlicerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoFeaturesSelected => write!(f, "VectorSlicer requires at least one feature"),
            Self::NegativeIndex(index) => {
                write!(f, "VectorSlicer index must be non-negative: {index}")
            }
            Self::DuplicateIndex(index) => write!(f, "VectorSlicer index is duplicated: {index}"),
            Self::IndexOutOfBounds { index, size } => write!(
                f,
                "selected feature index {index} is invalid for an input vector of size {size}"
            ),
            Self::EmptyFeatureName => write!(f, "VectorSlicer feature names must not be empty"),
            Self::DuplicateFeatureName(name) => {
                write!(f, "VectorSlicer feature name is duplicated: {name}")
            }
            Self::FeatureNamesRequired => write!(
                f,
                "VectorSlicer name selection requires input feature names from metadata"
            ),
            Self::FeatureNameCountMismatch { expected, actual } => write!(
                f,
                "VectorSlicer received {actual} feature names for a vector of size {expected}"
            ),
            Self::UnknownFeatureName(name) => {
                write!(f, "VectorSlicer feature name was not found: {name}")
            }
            Self::AmbiguousFeatureName(name) => {
                write!(f, "VectorSlicer feature name is ambiguous: {name}")
            }
            Self::OverlappingSelection(index) => write!(
                f,
                "VectorSlicer indices and names select feature {index} more than once"
            ),
            Self::Vector(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for VectorSlicerError {}

impl From<VectorError> for VectorSlicerError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_order_sparse_zero_elision_and_name_overlap_match_spark() {
        let vector=MlVector::Sparse(SparseVector::new(4,vec![0,2],vec![0.0,3.0]).unwrap());
        let output=VectorSlicer::by_indices([2,0]).unwrap().transform(&vector).unwrap();
        assert_eq!(output,MlVector::Sparse(SparseVector::new(2,vec![0],vec![3.0]).unwrap()));
        let names=vec![Some("a".into()),Some("b".into()),Some("c".into())];
        let input=MlVector::Dense(vec![1.0,2.0,3.0]);
        assert_eq!(VectorSlicer::new(vec![2],vec!["a".into()]).unwrap().transform_with_feature_names(&input,Some(&names)).unwrap(),MlVector::Dense(vec![3.0,1.0]));
        assert_eq!(VectorSlicer::new(vec![0],vec!["a".into()]).unwrap().transform_with_feature_names(&input,Some(&names)),Err(VectorSlicerError::OverlappingSelection(0)));
        assert!(VectorSlicer::by_indices([-1]).is_err());
    }
}
