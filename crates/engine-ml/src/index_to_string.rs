//! Local Rust core for Spark ML `IndexToString`.
//!
//! This transformer works on nullable `f64` values and explicit labels. Spark
//! can also read labels from nominal column metadata when `labels` is empty;
//! that metadata path is unavailable in this DataFrame-independent core.
//!
//! Spark 4.3.0 casts the input to `IntegerType` before checking bounds. This
//! implementation mirrors JVM floating-point-to-int conversion (truncate
//! toward zero, NaN to zero, and saturate at the `i32` limits), then requires
//! the resulting index to be in `[0, labels.len())`.

use std::fmt;

/// Local `IndexToString` transformer with labels supplied in index order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexToString {
    input_col: String,
    output_col: String,
    labels: Vec<String>,
}

/// Errors from the local `IndexToString` core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexToStringError {
    EmptyColumnName(&'static str),
    SameInputOutputColumn,
    LabelsRequired,
    UnseenIndex { row: usize, index: Option<i32> },
}

impl fmt::Display for IndexToStringError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumnName(which) => {
                write!(f, "IndexToString {which} column name is empty")
            }
            Self::SameInputOutputColumn => {
                write!(f, "IndexToString input and output columns must differ")
            }
            Self::LabelsRequired => write!(
                f,
                "IndexToString requires explicit labels when input metadata is unavailable"
            ),
            Self::UnseenIndex {
                index: Some(index), ..
            } => write!(f, "Unseen index: {index} ??"),
            Self::UnseenIndex { index: None, .. } => write!(f, "Unseen index: null ??"),
        }
    }
}

impl std::error::Error for IndexToStringError {}

impl IndexToString {
    /// Create a transformer with labels ordered by their zero-based index.
    ///
    /// Empty labels are rejected: Spark would try to retrieve nominal values
    /// from the input column metadata in that case, which this local API does
    /// not have access to.
    pub fn new(
        input_col: impl Into<String>,
        output_col: impl Into<String>,
        labels: Vec<String>,
    ) -> Result<Self, IndexToStringError> {
        let input_col = input_col.into();
        let output_col = output_col.into();
        if input_col.is_empty() {
            return Err(IndexToStringError::EmptyColumnName("input"));
        }
        if output_col.is_empty() {
            return Err(IndexToStringError::EmptyColumnName("output"));
        }
        if input_col == output_col {
            return Err(IndexToStringError::SameInputOutputColumn);
        }
        if labels.is_empty() {
            return Err(IndexToStringError::LabelsRequired);
        }
        Ok(Self {
            input_col,
            output_col,
            labels,
        })
    }

    pub fn input_col(&self) -> &str {
        &self.input_col
    }

    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn labels(&self) -> &[String] {
        &self.labels
    }

    /// Convert nullable numeric indices into labels.
    ///
    /// Spark casts values to signed 32-bit integers before lookup. Thus a
    /// fractional value is truncated toward zero, NaN casts to zero, and a
    /// null or out-of-range result raises the Spark-style `Unseen index` error.
    /// Since Spark's transformer fails on invalid indices, this method returns
    /// an error at the first invalid row and does not return a partial result.
    pub fn transform(&self, values: &[Option<f64>]) -> Result<Vec<String>, IndexToStringError> {
        let mut output = Vec::with_capacity(values.len());
        for (row, value) in values.iter().enumerate() {
            let index = value.map(spark_double_to_int);
            let label = index
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| self.labels.get(index));
            match label {
                Some(label) => output.push(label.clone()),
                None => return Err(IndexToStringError::UnseenIndex { row, index }),
            }
        }
        Ok(output)
    }
}

/// Match Java's `Double.toInt` conversion used by Spark's numeric cast.
fn spark_double_to_int(value: f64) -> i32 {
    if value.is_nan() {
        0
    } else if value >= i32::MAX as f64 {
        i32::MAX
    } else if value <= i32::MIN as f64 {
        i32::MIN
    } else {
        value.trunc() as i32
    }
}
