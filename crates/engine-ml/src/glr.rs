//! Local Rust core for Spark ML `GeneralizedLinearRegression`.
//!
//! IRLS (iteratively reweighted least squares) for the Spark families
//! (gaussian, poisson, gamma, inverseGaussian, tweedie) and links
//! (identity, log, inverse, logit, cloglog, sqrt). Spark uses IRLS
//! with the same equations; coefficients therefore match Spark's to
//! convergence tolerance on well-posed problems.

use std::fmt;

use crate::{MlVector, VectorError};

/// GLM family.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum GlrFamily {
    Gaussian,
    Binomial,
    Poisson,
    Gamma,
    InverseGaussian,
    Tweedie(f64),
}

impl GlrFamily {
    pub fn name(&self) -> &'static str {
        match self {
            GlrFamily::Gaussian => "gaussian",
            GlrFamily::Binomial => "binomial",
            GlrFamily::Poisson => "poisson",
            GlrFamily::Gamma => "gamma",
            GlrFamily::InverseGaussian => "inverseGaussian",
            GlrFamily::Tweedie(_) => "tweedie",
        }
    }

    pub fn variance_power(&self) -> f64 {
        match self {
            GlrFamily::Gaussian => 0.0,
            GlrFamily::Binomial => 0.0,
            GlrFamily::Poisson => 1.0,
            GlrFamily::Gamma => 2.0,
            GlrFamily::InverseGaussian => 3.0,
            GlrFamily::Tweedie(power) => *power,
        }
    }

    pub fn variance(&self, mu: f64) -> f64 {
        match self {
            GlrFamily::Binomial => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                p * (1.0 - p)
            }
            _ => mu.powf(self.variance_power()),
        }
    }

    pub fn default_link(&self) -> GlrLink {
        match self {
            GlrFamily::Gaussian => GlrLink::Identity,
            GlrFamily::Binomial => GlrLink::Logit,
            GlrFamily::Poisson => GlrLink::Log,
            GlrFamily::Gamma => GlrLink::Inverse,
            GlrFamily::InverseGaussian => GlrLink::InverseSquare,
            GlrFamily::Tweedie(_) => GlrLink::Log,
        }
    }
}

/// GLM link function g(mu) = eta and its inverse/derivative.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlrLink {
    Identity,
    Log,
    Inverse,
    InverseSquare,
    Logit,
    Probit,
    Cloglog,
    Sqrt,
}

impl GlrLink {
    pub fn name(&self) -> &'static str {
        match self {
            GlrLink::Identity => "identity",
            GlrLink::Log => "log",
            GlrLink::Inverse => "inverse",
            GlrLink::InverseSquare => "inverseSquare",
            GlrLink::Logit => "logit",
            GlrLink::Probit => "probit",
            GlrLink::Cloglog => "cloglog",
            GlrLink::Sqrt => "sqrt",
        }
    }

    /// eta = g(mu); clamps mu into the valid domain.
    pub fn link(&self, mu: f64) -> f64 {
        match self {
            GlrLink::Identity => mu,
            GlrLink::Log => mu.max(1e-12).ln(),
            GlrLink::Inverse => 1.0 / mu.max(1e-12),
            GlrLink::InverseSquare => 1.0 / mu.max(1e-12).powi(2),
            GlrLink::Logit => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                (p / (1.0 - p)).ln()
            }
            GlrLink::Probit => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                normal_inv_cdf(p)
            }
            GlrLink::Cloglog => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                (-(1.0 - p).ln()).ln()
            }
            GlrLink::Sqrt => mu.max(0.0).sqrt(),
        }
    }

    /// Inverse link mu = g^{-1}(eta).
    pub fn inverse(&self, eta: f64) -> f64 {
        match self {
            GlrLink::Identity => eta,
            GlrLink::Log => eta.exp(),
            GlrLink::Inverse => 1.0 / eta,
            GlrLink::InverseSquare => 1.0 / eta.sqrt().max(1e-12),
            GlrLink::Logit => 1.0 / (1.0 + (-eta).exp()),
            GlrLink::Probit => normal_cdf(eta),
            GlrLink::Cloglog => 1.0 - (-eta.exp()).exp(),
            GlrLink::Sqrt => eta * eta,
        }
    }

    /// d g(mu) / d mu evaluated at mu (clamped to the valid domain).
    pub fn derivative(&self, mu: f64) -> f64 {
        match self {
            GlrLink::Identity => 1.0,
            GlrLink::Log => 1.0 / mu.max(1e-12),
            GlrLink::Inverse => -1.0 / mu.max(1e-12).powi(2),
            GlrLink::InverseSquare => -2.0 / mu.max(1e-12).powi(3),
            GlrLink::Logit => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                1.0 / (p * (1.0 - p))
            }
            GlrLink::Probit => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                let z = normal_inv_cdf(p);
                let pdf = (-0.5 * z * z).exp() / (2.0 * std::f64::consts::PI).sqrt();
                1.0 / pdf.max(1e-12)
            }
            GlrLink::Cloglog => {
                let p = mu.clamp(1e-12, 1.0 - 1e-12);
                1.0 / ((1.0 - p).max(1e-300) * (-(1.0 - p).ln()).max(1e-300))
            }
            GlrLink::Sqrt => 1.0 / (2.0 * mu.max(1e-12).sqrt()),
        }
    }
}

fn normal_cdf(x: f64) -> f64 {
    // Abramowitz & Stegun 7.1.26 erf approximation (max error < 1.5e-7)
    let z = x / std::f64::consts::SQRT_2;
    let sign = if z < 0.0 { -1.0 } else { 1.0 };
    let t = 1.0 / (1.0 + 0.3275911 * z.abs());
    let poly = t
        * (0.254829592
            + t * (-0.284496736
                + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429))));
    let erf = sign * (1.0 - poly * (-z * z).exp());
    0.5 * (1.0 + erf)
}

fn normal_inv_cdf(p: f64) -> f64 {
    // Peter Acklam's rational approximation for standard normal quantile
    const A: [f64; 6] = [
        -3.969683028665376e+01,
        2.209460984245205e+02,
        -2.759285104469687e+02,
        1.383577518672690e+02,
        -3.066479806614716e+01,
        2.506628277459239e+00,
    ];
    const B: [f64; 5] = [
        -5.447609879822406e+01,
        1.615858368580409e+02,
        -1.556989798598866e+02,
        6.680131188771972e+01,
        -1.328068155288572e+01,
    ];
    const C: [f64; 6] = [
        -7.784894002430293e-03,
        -3.223964580411365e-01,
        -2.400758277161838e+00,
        -2.549732539343734e+00,
        4.374664141464968e+00,
        2.938163982698783e+00,
    ];
    const D: [f64; 4] = [
        7.784695709041462e-03,
        3.224671290700398e-01,
        2.445134137142996e+00,
        3.754408661907416e+00,
    ];
    let p_low = 0.02425;
    let p_high = 1.0 - p_low;
    if p < p_low {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p <= p_high {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    }
}

/// Errors from GLR configuration, fitting, or persistence.
#[derive(Clone, Debug, PartialEq)]
pub enum GlrError {
    EmptyInput,
    LabelCountMismatch {
        samples: usize,
        labels: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteInput {
        sample: usize,
        index: usize,
    },
    InvalidLink(String),
    InvalidFamily(String),
    SingularSystem,
    NonFiniteResult,
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for GlrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(
                f,
                "GeneralizedLinearRegression requires at least one sample"
            ),
            Self::LabelCountMismatch { samples, labels } => {
                write!(f, "GLR received {samples} samples but {labels} labels")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "GLR sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteInput { sample, index } => {
                write!(f, "GLR sample {sample} feature {index} is not finite")
            }
            Self::InvalidLink(link) => write!(f, "GLR link {link:?} is not supported"),
            Self::InvalidFamily(family) => write!(f, "GLR family {family:?} is not supported"),
            Self::SingularSystem => write!(f, "GLR weighted least squares system is singular"),
            Self::NonFiniteResult => write!(f, "GLR iteration produced a non-finite result"),
            Self::Vector(error) => write!(f, "GLR vector operation failed: {error}"),
            Self::Persistence(detail) => write!(f, "GLR persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for GlrError {}

impl From<VectorError> for GlrError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

/// Local GeneralizedLinearRegression estimator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct GeneralizedLinearRegression {
    features_col: String,
    label_col: String,
    prediction_col: String,
    family: GlrFamily,
    link: Option<GlrLink>,
    fit_intercept: bool,
    max_iter: usize,
    tol: f64,
    reg_param: f64,
}

impl Default for GeneralizedLinearRegression {
    fn default() -> Self {
        Self {
            features_col: "features".to_string(),
            label_col: "label".to_string(),
            prediction_col: "prediction".to_string(),
            family: GlrFamily::Gaussian,
            link: None,
            fit_intercept: true,
            max_iter: 25,
            tol: 1e-6,
            reg_param: 0.0,
        }
    }
}

impl GeneralizedLinearRegression {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_family(mut self, family: GlrFamily) -> Self {
        self.family = family;
        self
    }

    pub fn with_link(mut self, link: GlrLink) -> Self {
        self.link = Some(link);
        self
    }

    pub fn with_features_col(mut self, col: impl Into<String>) -> Self {
        self.features_col = col.into();
        self
    }

    pub fn with_label_col(mut self, col: impl Into<String>) -> Self {
        self.label_col = col.into();
        self
    }

    pub fn with_prediction_col(mut self, col: impl Into<String>) -> Self {
        self.prediction_col = col.into();
        self
    }

    pub fn with_fit_intercept(mut self, value: bool) -> Self {
        self.fit_intercept = value;
        self
    }

    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }

    pub fn with_tol(mut self, value: f64) -> Self {
        self.tol = value;
        self
    }

    pub fn with_reg_param(mut self, value: f64) -> Self {
        self.reg_param = value;
        self
    }

    pub fn family(&self) -> GlrFamily {
        self.family
    }

    pub fn link(&self) -> GlrLink {
        self.link.unwrap_or_else(|| self.family.default_link())
    }

    pub fn fit(
        &self,
        samples: &[MlVector],
        labels: &[f64],
    ) -> Result<GeneralizedLinearRegressionModel, GlrError> {
        if samples.is_empty() {
            return Err(GlrError::EmptyInput);
        }
        if samples.len() != labels.len() {
            return Err(GlrError::LabelCountMismatch {
                samples: samples.len(),
                labels: labels.len(),
            });
        }
        let dimension = samples[0].size();
        let mut dense: Vec<Vec<f64>> = Vec::with_capacity(samples.len());
        for (index, sample) in samples.iter().enumerate() {
            if sample.size() != dimension {
                return Err(GlrError::DimensionMismatch {
                    sample: index,
                    expected: dimension,
                    actual: sample.size(),
                });
            }
            let values = sample.to_dense();
            if let Some(feature) = values.iter().position(|v| !v.is_finite()) {
                return Err(GlrError::NonFiniteInput {
                    sample: index,
                    index: feature,
                });
            }
            dense.push(values);
        }
        for (index, label) in labels.iter().enumerate() {
            if !label.is_finite() {
                return Err(GlrError::NonFiniteInput {
                    sample: index,
                    index: usize::MAX,
                });
            }
        }
        let link = self.link();
        let family = self.family;
        let width = if self.fit_intercept {
            dimension + 1
        } else {
            dimension
        };
        let design_row = |values: &[f64]| -> Vec<f64> {
            if self.fit_intercept {
                let mut row = vec![1.0];
                row.extend_from_slice(values);
                row
            } else {
                values.to_vec()
            }
        };
        // IRLS initialization from the mean response.
        let y_mean = labels.iter().sum::<f64>() / labels.len() as f64;
        let mut beta = vec![0.0_f64; width];
        if self.fit_intercept {
            let init_mu = match family {
                GlrFamily::Binomial => y_mean.clamp(0.05, 0.95),
                _ => y_mean.max(1e-9),
            };
            beta[0] = link.link(init_mu);
        }
        for _ in 0..self.max_iter.max(1) {
            // Build (X^T W X + reg I) and X^T W z.
            let mut xtwx = vec![vec![0.0_f64; width]; width];
            let mut xtwz = vec![0.0_f64; width];
            for (values, y) in dense.iter().zip(labels) {
                let row = design_row(values);
                let eta: f64 = row.iter().zip(&beta).map(|(x, b)| x * b).sum();
                let mu = link.inverse(eta);
                if !mu.is_finite() {
                    return Err(GlrError::NonFiniteResult);
                }
                let deriv = link.derivative(mu);
                let variance = family.variance(mu.max(1e-12));
                let weight = 1.0 / (variance * deriv * deriv).max(1e-12);
                let z = eta + (y - mu) * deriv;
                if !z.is_finite() || !weight.is_finite() {
                    return Err(GlrError::NonFiniteResult);
                }
                for i in 0..width {
                    xtwz[i] += weight * row[i] * z;
                    for j in 0..width {
                        xtwx[i][j] += weight * row[i] * row[j];
                    }
                }
            }
            for i in 0..width {
                xtwx[i][i] += self.reg_param;
            }
            let new_beta = solve_linear(&xtwx, &xtwz)?;
            let delta = beta
                .iter()
                .zip(&new_beta)
                .map(|(a, b)| (a - b).abs())
                .fold(0.0_f64, f64::max);
            beta = new_beta;
            if delta < self.tol {
                break;
            }
        }
        let (intercept, coefficients) = if self.fit_intercept {
            (beta[0], beta[1..].to_vec())
        } else {
            (0.0, beta)
        };
        Ok(GeneralizedLinearRegressionModel {
            uid: crate::string_indexer::generate_ml_uid("GeneralizedLinearRegression"),
            features_col: self.features_col.clone(),
            label_col: self.label_col.clone(),
            prediction_col: self.prediction_col.clone(),
            family,
            link,
            fit_intercept: self.fit_intercept,
            intercept,
            coefficients,
        })
    }
}

fn solve_linear(matrix: &[Vec<f64>], rhs: &[f64]) -> Result<Vec<f64>, GlrError> {
    let n = rhs.len();
    let mut augmented: Vec<Vec<f64>> = matrix
        .iter()
        .zip(rhs)
        .map(|(row, value)| {
            let mut extended = row.clone();
            extended.push(*value);
            extended
        })
        .collect();
    for col in 0..n {
        let pivot_row = (col..n)
            .max_by(|&a, &b| augmented[a][col].abs().total_cmp(&augmented[b][col].abs()))
            .unwrap_or(col);
        if augmented[pivot_row][col].abs() < 1e-300 {
            return Err(GlrError::SingularSystem);
        }
        augmented.swap(col, pivot_row);
        let pivot = augmented[col][col];
        for row in 0..n {
            if row == col {
                continue;
            }
            let factor = augmented[row][col] / pivot;
            if factor == 0.0 {
                continue;
            }
            for k in col..=n {
                augmented[row][k] -= factor * augmented[col][k];
            }
        }
    }
    let mut solution = vec![0.0_f64; n];
    for i in 0..n {
        solution[i] = augmented[i][n] / augmented[i][i];
        if !solution[i].is_finite() {
            return Err(GlrError::NonFiniteResult);
        }
    }
    Ok(solution)
}

/// Fitted GLR model.
#[derive(Clone, Debug, PartialEq)]
pub struct GeneralizedLinearRegressionModel {
    uid: String,
    features_col: String,
    label_col: String,
    prediction_col: String,
    family: GlrFamily,
    link: GlrLink,
    fit_intercept: bool,
    intercept: f64,
    coefficients: Vec<f64>,
}

impl GeneralizedLinearRegressionModel {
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
    pub fn family(&self) -> GlrFamily {
        self.family
    }
    pub fn link(&self) -> GlrLink {
        self.link
    }
    pub fn intercept(&self) -> f64 {
        self.intercept
    }
    pub fn coefficients(&self) -> &[f64] {
        &self.coefficients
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

    pub fn predict(&self, vector: &MlVector) -> Result<f64, GlrError> {
        if vector.size() != self.coefficients.len() {
            return Err(GlrError::DimensionMismatch {
                sample: 0,
                expected: self.coefficients.len(),
                actual: vector.size(),
            });
        }
        let eta: f64 = vector
            .to_dense()
            .iter()
            .zip(&self.coefficients)
            .map(|(x, w)| x * w)
            .sum::<f64>()
            + self.intercept;
        Ok(self.link.inverse(eta))
    }

    /// Write in Spark 4.3.0's `GeneralizedLinearRegressionModel`
    /// layout: `intercept` double and `coefficients` VectorUDT columns.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), GlrError> {
        use arrow::array::{ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StructArray};
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        if self.family != GlrFamily::Gaussian {
            param_map.insert(
                "family".to_string(),
                serde_json::Value::String(self.family.name().to_string()),
            );
        }
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        if self.link != self.family.default_link() {
            param_map.insert(
                "link".to_string(),
                serde_json::Value::String(self.link.name().to_string()),
            );
        }
        param_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String(self.label_col.clone()),
        );
        param_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        if let GlrFamily::Tweedie(power) = self.family {
            param_map.insert("variancePower".to_string(), serde_json::json!(power));
        }
        let mut default_map = serde_json::Map::new();
        default_map.insert("aggregationDepth".to_string(), serde_json::json!(2_i64));
        default_map.insert(
            "family".to_string(),
            serde_json::Value::String("gaussian".to_string()),
        );
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fitIntercept".to_string(), serde_json::Value::Bool(true));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("maxIter".to_string(), serde_json::json!(25_i64));
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String("prediction".to_string()),
        );
        default_map.insert("regParam".to_string(), serde_json::json!(0.0_f64));
        default_map.insert(
            "solver".to_string(),
            serde_json::Value::String("irls".to_string()),
        );
        default_map.insert("tol".to_string(), serde_json::json!(0.000001_f64));
        default_map.insert("variancePower".to_string(), serde_json::json!(0.0_f64));
        crate::spark_ml_write_metadata(
            root,
            "org.apache.spark.ml.regression.GeneralizedLinearRegressionModel",
            &self.uid,
            param_map,
            default_map,
        )
        .map_err(GlrError::Persistence)?;

        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| GlrError::Persistence(format!("create data dir: {e}")))?;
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
            Field::new("intercept", DataType::Float64, false),
            Field::new(
                "coefficients",
                DataType::Struct(vector_fields.clone().into()),
                true,
            ),
        ];
        let row_metadata = serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "intercept", "type": "double", "nullable": false, "metadata": {}},
                {
                    "name": "coefficients",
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
        let values_list = ListArray::new(
            Arc::new(Field::new("element", DataType::Float64, false)),
            OffsetBuffer::new(ScalarBuffer::new(
                vec![0_i32, self.coefficients.len() as i32].into(),
                0,
                2,
            )),
            Arc::new(Float64Array::from(self.coefficients.clone())) as ArrayRef,
            None,
        );
        let null_indices = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, false)),
            OffsetBuffer::new(ScalarBuffer::new(vec![0_i32, 0_i32].into(), 0, 2)),
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Some(NullBuffer::new(BooleanBuffer::from(vec![false]))),
        );
        let coefficients_array = StructArray::new(
            vector_fields.clone().into(),
            vec![
                Arc::new(Int8Array::from(vec![1_i8])) as ArrayRef,
                Arc::new(Int32Array::new_null(1)) as ArrayRef,
                Arc::new(null_indices) as ArrayRef,
                Arc::new(values_list) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Float64Array::from(vec![self.intercept])) as ArrayRef,
                Arc::new(coefficients_array) as ArrayRef,
            ],
        )
        .map_err(|e| GlrError::Persistence(format!("build data batch: {e}")))?;
        let data_path =
            data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
        let file = std::fs::File::create(&data_path)
            .map_err(|e| GlrError::Persistence(format!("create data file: {e}")))?;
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
            .map_err(|e| GlrError::Persistence(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| GlrError::Persistence(format!("write parquet: {e}")))?;
        writer
            .close()
            .map_err(|e| GlrError::Persistence(format!("close parquet writer: {e}")))?;
        std::fs::write(data_dir.join("_SUCCESS"), [])
            .map_err(|e| GlrError::Persistence(format!("write _SUCCESS: {e}")))?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, GlrError> {
        use arrow::array::{Array, Float64Array, Int8Array, Int32Array, ListArray, StructArray};

        let root = path.as_ref();
        let (uid, params) = crate::spark_ml_read_metadata(
            root,
            "org.apache.spark.ml.regression.GeneralizedLinearRegressionModel",
        )
        .map_err(GlrError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let data_dir = root.join("data");
        let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
            .map_err(|e| GlrError::Persistence(format!("read data dir: {e}")))?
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
            .ok_or_else(|| GlrError::Persistence("no data part file found".to_string()))?;
        let file = std::fs::File::open(data_path)
            .map_err(|e| GlrError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| GlrError::Persistence(format!("open parquet: {e}")))?;
        let batch = reader
            .build()
            .map_err(|e| GlrError::Persistence(format!("build parquet reader: {e}")))?
            .next()
            .ok_or_else(|| GlrError::Persistence("no data rows".to_string()))?
            .map_err(|e| GlrError::Persistence(format!("read parquet: {e}")))?;
        if batch.num_rows() == 0 {
            return Err(GlrError::Persistence("no data rows".to_string()));
        }
        let intercept_index = batch
            .schema()
            .index_of("intercept")
            .map_err(|e| GlrError::Persistence(format!("missing intercept column: {e}")))?;
        let intercept = batch
            .column(intercept_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| GlrError::Persistence("intercept is not Float64".to_string()))?
            .value(0);
        let coeff_index = batch
            .schema()
            .index_of("coefficients")
            .map_err(|e| GlrError::Persistence(format!("missing coefficients column: {e}")))?;
        let coeff_struct = batch
            .column(coeff_index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                GlrError::Persistence("coefficients is not a VectorUDT struct".to_string())
            })?;
        let kind = coeff_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| GlrError::Persistence("coefficients type is not Int8".to_string()))?
            .value(0);
        let values_list = coeff_struct
            .column(3)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                GlrError::Persistence("coefficients values is not a list".to_string())
            })?;
        let values_array = values_list.value(0);
        let values = values_array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                GlrError::Persistence("coefficients values are not Float64".to_string())
            })?
            .values()
            .to_vec();
        let coefficients = if kind == 1 {
            values
        } else {
            let size = coeff_struct
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| GlrError::Persistence("coefficients size is not Int32".to_string()))?
                .value(0) as usize;
            let indices_list = coeff_struct
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    GlrError::Persistence("coefficients indices is not a list".to_string())
                })?;
            let indices_array = indices_list.value(0);
            let indices = indices_array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    GlrError::Persistence("coefficients indices are not Int32".to_string())
                })?;
            let mut dense = vec![0.0_f64; size];
            for (position, &value) in values.iter().enumerate() {
                dense[indices.value(position) as usize] = value;
            }
            dense
        };
        let family = match text("family").as_deref() {
            Some("binomial") => GlrFamily::Binomial,
            Some("poisson") => GlrFamily::Poisson,
            Some("gamma") => GlrFamily::Gamma,
            Some("inverseGaussian") => GlrFamily::InverseGaussian,
            Some("tweedie") => GlrFamily::Tweedie(
                params
                    .get("variancePower")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.5),
            ),
            _ => GlrFamily::Gaussian,
        };
        let link = match text("link").as_deref() {
            Some("log") => GlrLink::Log,
            Some("inverse") => GlrLink::Inverse,
            Some("inverseSquare") => GlrLink::InverseSquare,
            Some("logit") => GlrLink::Logit,
            Some("probit") => GlrLink::Probit,
            Some("cloglog") => GlrLink::Cloglog,
            Some("sqrt") => GlrLink::Sqrt,
            _ => family.default_link(),
        };
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("GeneralizedLinearRegression")
            } else {
                uid
            },
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            family,
            link,
            fit_intercept: params
                .get("fitIntercept")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
            intercept,
            coefficients,
        })
    }
}
