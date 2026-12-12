//! Local vector core for Spark ML `UnivariateFeatureSelector`.
//!
//! Implements chi-square, one-way ANOVA F, and univariate regression F scoring
//! over a single in-memory batch, plus Spark's five p-value selection modes.
//! DataFrame schema/metadata handling, distributed aggregation, Spark model
//! persistence, and exact Commons Math floating-point parity are not included.

use std::collections::HashMap;
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnivariateFeatureType {
    Categorical,
    #[default]
    Continuous,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnivariateLabelType {
    #[default]
    Categorical,
    Continuous,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnivariateSelectionMode {
    #[default]
    NumTopFeatures,
    Percentile,
    Fpr,
    Fdr,
    Fwe,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnivariateFeatureSelector {
    feature_type: UnivariateFeatureType,
    label_type: UnivariateLabelType,
    selection_mode: UnivariateSelectionMode,
    selection_threshold: Option<f64>,
    features_col: String,
    label_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnivariateFeatureSelectorModel {
    uid: String,
    label_col: String,
    selected_features: Vec<usize>,
    input_dimension: usize,
    features_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UnivariateFeatureSelectorError {
    EmptyInput,
    NoFeatures,
    LabelCountMismatch {
        vectors: usize,
        labels: usize,
    },
    DimensionMismatch {
        sample: usize,
        expected: usize,
        actual: usize,
    },
    NonFiniteValue {
        sample: usize,
        feature: Option<usize>,
    },
    InvalidSelectionThreshold {
        mode: UnivariateSelectionMode,
        value: f64,
    },
    UnsupportedTypeCombination {
        feature_type: UnivariateFeatureType,
        label_type: UnivariateLabelType,
    },
    InvalidColumnName(&'static str),
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for UnivariateFeatureSelectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "UnivariateFeatureSelector requires at least one sample"),
            Self::NoFeatures => {
                write!(f, "UnivariateFeatureSelector requires at least one feature")
            }
            Self::LabelCountMismatch { vectors, labels } => {
                write!(f, "received {vectors} vectors but {labels} labels")
            }
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::NonFiniteValue {
                sample,
                feature: Some(feature),
            } => write!(f, "sample {sample}, feature {feature} is not finite"),
            Self::NonFiniteValue {
                sample,
                feature: None,
            } => write!(f, "label {sample} is not finite"),
            Self::InvalidSelectionThreshold { mode, value } => {
                write!(f, "selectionThreshold {value} is invalid for {mode:?}")
            }
            Self::UnsupportedTypeCombination {
                feature_type,
                label_type,
            } => write!(
                f,
                "unsupported featureType/labelType combination: {feature_type:?}/{label_type:?}"
            ),
            Self::InvalidColumnName(name) => write!(f, "{name} must be a non-empty column name"),
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "transform vector has dimension {actual}, expected {expected}"
            ),
            Self::Vector(error) => write!(f, "vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "UnivariateFeatureSelector persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for UnivariateFeatureSelectorError {}

impl From<VectorError> for UnivariateFeatureSelectorError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for UnivariateFeatureSelector {
    fn default() -> Self {
        Self {
            feature_type: UnivariateFeatureType::Continuous,
            label_type: UnivariateLabelType::Categorical,
            selection_mode: UnivariateSelectionMode::NumTopFeatures,
            selection_threshold: None,
            features_col: "features".into(),
            label_col: "label".into(),
            output_col: "selectedFeatures".into(),
        }
    }
}

impl UnivariateFeatureSelector {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_feature_type(mut self, value: UnivariateFeatureType) -> Self {
        self.feature_type = value;
        self
    }
    pub fn with_label_type(mut self, value: UnivariateLabelType) -> Self {
        self.label_type = value;
        self
    }
    pub fn with_selection_mode(mut self, value: UnivariateSelectionMode) -> Self {
        self.selection_mode = value;
        self
    }
    pub fn with_selection_threshold(
        mut self,
        value: f64,
    ) -> Result<Self, UnivariateFeatureSelectorError> {
        validate_threshold(self.selection_mode, value)?;
        self.selection_threshold = Some(value);
        Ok(self)
    }
    pub fn with_features_col(mut self, value: impl Into<String>) -> Self {
        self.features_col = value.into();
        self
    }
    pub fn with_label_col(mut self, value: impl Into<String>) -> Self {
        self.label_col = value.into();
        self
    }
    pub fn with_output_col(mut self, value: impl Into<String>) -> Self {
        self.output_col = value.into();
        self
    }
    pub fn feature_type(&self) -> UnivariateFeatureType {
        self.feature_type
    }
    pub fn label_type(&self) -> UnivariateLabelType {
        self.label_type
    }
    pub fn selection_mode(&self) -> UnivariateSelectionMode {
        self.selection_mode
    }
    pub fn selection_threshold(&self) -> f64 {
        self.selection_threshold
            .unwrap_or_else(|| default_threshold(self.selection_mode))
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn label_col(&self) -> &str {
        &self.label_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }

    pub fn validate_columns(&self, columns: &[&str]) -> Result<(), UnivariateFeatureSelectorError> {
        for (name, value) in [
            ("featuresCol", &self.features_col),
            ("labelCol", &self.label_col),
            ("outputCol", &self.output_col),
        ] {
            if value.is_empty() {
                return Err(UnivariateFeatureSelectorError::InvalidColumnName(name));
            }
        }
        if !columns.contains(&self.features_col.as_str()) {
            return Err(UnivariateFeatureSelectorError::InvalidColumnName(
                "featuresCol",
            ));
        }
        if !columns.contains(&self.label_col.as_str()) {
            return Err(UnivariateFeatureSelectorError::InvalidColumnName(
                "labelCol",
            ));
        }
        Ok(())
    }

    pub fn fit(
        &self,
        vectors: &[MlVector],
        labels: &[f64],
    ) -> Result<UnivariateFeatureSelectorModel, UnivariateFeatureSelectorError> {
        let threshold = self.selection_threshold();
        validate_threshold(self.selection_mode, threshold)?;
        let first = vectors
            .first()
            .ok_or(UnivariateFeatureSelectorError::EmptyInput)?;
        if vectors.len() != labels.len() {
            return Err(UnivariateFeatureSelectorError::LabelCountMismatch {
                vectors: vectors.len(),
                labels: labels.len(),
            });
        }
        let dimension = first.size();
        if dimension == 0 {
            return Err(UnivariateFeatureSelectorError::NoFeatures);
        }
        let rows = vectors.len();
        let mut columns = vec![Vec::with_capacity(rows); dimension];
        for (sample, (vector, &label)) in vectors.iter().zip(labels).enumerate() {
            if vector.size() != dimension {
                return Err(UnivariateFeatureSelectorError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            if !label.is_finite() {
                return Err(UnivariateFeatureSelectorError::NonFiniteValue {
                    sample,
                    feature: None,
                });
            }
            visit(vector, |feature, value| columns[feature].push(value));
            for (feature, value) in columns
                .iter()
                .enumerate()
                .map(|(feature, values)| (feature, values.last().copied().unwrap_or(0.0)))
            {
                if !value.is_finite() {
                    return Err(UnivariateFeatureSelectorError::NonFiniteValue {
                        sample,
                        feature: Some(feature),
                    });
                }
            }
        }
        let mut scores = Vec::with_capacity(dimension);
        for values in &columns {
            let (statistic, df1, df2) = match (self.feature_type, self.label_type) {
                (UnivariateFeatureType::Categorical, UnivariateLabelType::Categorical) => {
                    let (chi, df) = chi_square(values, labels);
                    (chi, df, 0)
                }
                (UnivariateFeatureType::Continuous, UnivariateLabelType::Categorical) => {
                    anova_f(values, labels)
                }
                (UnivariateFeatureType::Continuous, UnivariateLabelType::Continuous) => {
                    regression_f(values, labels)
                }
                (feature_type, label_type) => {
                    return Err(UnivariateFeatureSelectorError::UnsupportedTypeCombination {
                        feature_type,
                        label_type,
                    });
                }
            };
            scores.push(if df1 == 0 {
                1.0
            } else if df2 == 0 {
                chi_square_survival(statistic, df1)
            } else {
                f_survival(statistic, df1 as f64, df2 as f64)
            });
        }
        let selected_features = select(&scores, self.selection_mode, threshold);
        Ok(UnivariateFeatureSelectorModel {
            uid: crate::string_indexer::generate_ml_uid("UnivariateFeatureSelector"),
            label_col: self.label_col.clone(),
            selected_features,
            input_dimension: dimension,
            features_col: self.features_col.clone(),
            output_col: self.output_col.clone(),
        })
    }
}

impl UnivariateFeatureSelectorModel {
    pub fn selected_features(&self) -> &[usize] {
        &self.selected_features
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn label_col(&self) -> &str {
        &self.label_col
    }

    /// Write in Spark 4.3.0's `UnivariateFeatureSelectorModel` layout.
    pub fn save(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<(), UnivariateFeatureSelectorError> {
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
            "outputCol".to_string(),
            serde_json::Value::String(self.output_col.clone()),
        );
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
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert(
            "selectionMode".to_string(),
            serde_json::Value::String("numTopFeatures".to_string()),
        );
        crate::spark_ml_write_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.UnivariateFeatureSelectorModel",
            &self.uid,
            param_map,
            default_map,
            &self.selected_features,
        )
        .map_err(UnivariateFeatureSelectorError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, UnivariateFeatureSelectorError> {
        let (uid, params, selected_features) = crate::spark_ml_read_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.UnivariateFeatureSelectorModel",
        )
        .map_err(UnivariateFeatureSelectorError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let dimension = selected_features.iter().max().map(|v| v + 1).unwrap_or(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("UnivariateFeatureSelector")
            } else {
                uid
            },
            label_col: text("labelCol").unwrap_or_else(|| "label".to_string()),
            selected_features,
            input_dimension: dimension,
            features_col: text("featuresCol").unwrap_or_else(|| "features".to_string()),
            output_col: text("outputCol").unwrap_or_else(|| "selectedFeatures".to_string()),
        })
    }
    pub fn input_dimension(&self) -> usize {
        self.input_dimension
    }
    pub fn features_col(&self) -> &str {
        &self.features_col
    }
    pub fn output_col(&self) -> &str {
        &self.output_col
    }
    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, UnivariateFeatureSelectorError> {
        if vector.size() != self.input_dimension {
            return Err(UnivariateFeatureSelectorError::TransformDimensionMismatch {
                expected: self.input_dimension,
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                self.selected_features.iter().map(|&i| values[i]).collect(),
            )),
            MlVector::Sparse(sparse) => {
                let mut indices = Vec::new();
                let mut values = Vec::new();
                let mut source = 0;
                for (out, &feature) in self.selected_features.iter().enumerate() {
                    while source < sparse.indices().len() && sparse.indices()[source] < feature {
                        source += 1;
                    }
                    if source < sparse.indices().len() && sparse.indices()[source] == feature {
                        indices.push(out);
                        values.push(sparse.values()[source]);
                    }
                }
                Ok(MlVector::Sparse(SparseVector::new(
                    self.selected_features.len(),
                    indices,
                    values,
                )?))
            }
        }
    }
    pub fn transform_column(
        &self,
        vectors: &[MlVector],
    ) -> Result<Vec<MlVector>, UnivariateFeatureSelectorError> {
        vectors.iter().map(|v| self.transform(v)).collect()
    }
}

fn validate_threshold(
    mode: UnivariateSelectionMode,
    value: f64,
) -> Result<(), UnivariateFeatureSelectorError> {
    let valid = match mode {
        UnivariateSelectionMode::NumTopFeatures => {
            value.is_finite() && value >= 1.0 && value.fract() == 0.0
        }
        _ => value.is_finite() && (0.0..=1.0).contains(&value),
    };
    if valid {
        Ok(())
    } else {
        Err(UnivariateFeatureSelectorError::InvalidSelectionThreshold { mode, value })
    }
}
fn default_threshold(mode: UnivariateSelectionMode) -> f64 {
    match mode {
        UnivariateSelectionMode::NumTopFeatures => 50.0,
        UnivariateSelectionMode::Percentile => 0.1,
        _ => 0.05,
    }
}
fn select(p: &[f64], mode: UnivariateSelectionMode, threshold: f64) -> Vec<usize> {
    let mut rank: Vec<usize> = (0..p.len()).collect();
    rank.sort_by(|&a, &b| p[a].total_cmp(&p[b]).then_with(|| a.cmp(&b)));
    let n = p.len();
    let mut result = match mode {
        UnivariateSelectionMode::NumTopFeatures => {
            rank.into_iter().take((threshold as usize).min(n)).collect()
        }
        UnivariateSelectionMode::Percentile => rank
            .into_iter()
            .take((n as f64 * threshold) as usize)
            .collect(),
        UnivariateSelectionMode::Fpr => rank.into_iter().filter(|&i| p[i] < threshold).collect(),
        UnivariateSelectionMode::Fdr => {
            let cutoff = threshold / n as f64;
            let max = rank
                .iter()
                .enumerate()
                .filter(|(r, i)| p[**i] <= cutoff * (*r + 1) as f64)
                .map(|(r, _)| r)
                .max();
            match max {
                Some(i) => rank.into_iter().take(i + 1).collect(),
                None => Vec::new(),
            }
        }
        UnivariateSelectionMode::Fwe => rank
            .into_iter()
            .filter(|&i| p[i] < threshold / n as f64)
            .collect(),
    };
    result.sort_unstable();
    result
}
fn visit(v: &MlVector, mut f: impl FnMut(usize, f64)) {
    match v {
        MlVector::Dense(x) => {
            for (i, &value) in x.iter().enumerate() {
                f(i, value);
            }
        }
        MlVector::Sparse(x) => {
            let mut j = 0;
            for i in 0..x.size() {
                let value = if j < x.indices().len() && x.indices()[j] == i {
                    let z = x.values()[j];
                    j += 1;
                    z
                } else {
                    0.0
                };
                f(i, value);
            }
        }
    }
}
fn canonical(x: f64) -> u64 {
    if x == 0.0 {
        0.0f64.to_bits()
    } else {
        x.to_bits()
    }
}
fn chi_square(x: &[f64], y: &[f64]) -> (f64, usize) {
    let mut xs = x.to_vec();
    xs.sort_by(f64::total_cmp);
    xs.dedup_by(|a, b| canonical(*a) == canonical(*b));
    let mut ys = y.to_vec();
    ys.sort_by(f64::total_cmp);
    ys.dedup_by(|a, b| canonical(*a) == canonical(*b));
    let xi: HashMap<u64, usize> = xs
        .iter()
        .enumerate()
        .map(|(i, v)| (canonical(*v), i))
        .collect();
    let yi: HashMap<u64, usize> = ys
        .iter()
        .enumerate()
        .map(|(i, v)| (canonical(*v), i))
        .collect();
    let mut cells = HashMap::<(usize, usize), f64>::new();
    let mut xr = vec![0.0; xs.len()];
    let mut yr = vec![0.0; ys.len()];
    for (&a, &b) in x.iter().zip(y) {
        let i = xi[&canonical(a)];
        let j = yi[&canonical(b)];
        *cells.entry((i, j)).or_default() += 1.0;
        xr[i] += 1.0;
        yr[j] += 1.0;
    }
    let n = x.len() as f64;
    let df = (xs.len().saturating_sub(1)).saturating_mul(ys.len().saturating_sub(1));
    if df == 0 {
        return (0.0, 0);
    }
    let mut chi = -n;
    for ((i, j), obs) in cells {
        let expected = xr[i] * yr[j] / n;
        chi += obs * obs / expected;
    }
    (chi.max(0.0), df)
}
fn anova_f(x: &[f64], y: &[f64]) -> (f64, usize, usize) {
    let mut groups = HashMap::<u64, (usize, f64)>::new();
    let mut total = 0.0;
    for (&v, &label) in x.iter().zip(y) {
        let e = groups.entry(canonical(label)).or_default();
        e.0 += 1;
        e.1 += v;
        total += v;
    }
    let n = x.len() as f64;
    let k = groups.len();
    if k < 2 || x.len() <= k {
        return (0.0, 0, 0);
    }
    let mean = total / n;
    let mut between = 0.0;
    let mut within = 0.0;
    for (&v, &label) in x.iter().zip(y) {
        let (count, sum) = groups[&canonical(label)];
        let m = sum / count as f64;
        between += count as f64 * (m - mean).powi(2);
        within += (v - m).powi(2);
    }
    let df1 = k - 1;
    let df2 = x.len() - k;
    if within == 0.0 {
        return (if between > 0.0 { f64::INFINITY } else { 0.0 }, df1, df2);
    }
    (between / df1 as f64 / (within / df2 as f64), df1, df2)
}
fn regression_f(x: &[f64], y: &[f64]) -> (f64, usize, usize) {
    if x.len() < 3 {
        return (0.0, 0, 0);
    }
    let n = x.len() as f64;
    let mx = x.iter().sum::<f64>() / n;
    let my = y.iter().sum::<f64>() / n;
    let (mut xx, mut yy, mut xy) = (0.0, 0.0, 0.0);
    for (&a, &b) in x.iter().zip(y) {
        let da = a - mx;
        let db = b - my;
        xx += da * da;
        yy += db * db;
        xy += da * db;
    }
    if xx == 0.0 || yy == 0.0 {
        return (0.0, 1, x.len() - 2);
    }
    let r2 = (xy * xy / (xx * yy)).clamp(0.0, 1.0 - f64::EPSILON);
    (r2 / (1.0 - r2) * (n - 2.0), 1, x.len() - 2)
}
fn chi_square_survival(x: f64, df: usize) -> f64 {
    regularized_gamma_q(df as f64 * 0.5, x * 0.5)
}
fn f_survival(f: f64, df1: f64, df2: f64) -> f64 {
    if f <= 0.0 {
        1.0
    } else if f.is_infinite() {
        0.0
    } else {
        regularized_beta(df2 / (df2 + df1 * f), df2 * 0.5, df1 * 0.5)
    }
}
fn regularized_beta(x: f64, a: f64, b: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }
    let bt =
        (log_gamma(a + b) - log_gamma(a) - log_gamma(b) + a * x.ln() + b * (1.0 - x).ln()).exp();
    if x < (a + 1.0) / (a + b + 2.0) {
        bt * beta_cf(x, a, b) / a
    } else {
        1.0 - bt * beta_cf(1.0 - x, b, a) / b
    }
}
fn beta_cf(x: f64, a: f64, b: f64) -> f64 {
    let tiny = 1e-300;
    let qab = a + b;
    let qap = a + 1.0;
    let qam = a - 1.0;
    let mut c = 1.0;
    let mut d = 1.0 - qab * x / qap;
    if d.abs() < tiny {
        d = tiny
    }
    d = 1.0 / d;
    let mut h = d;
    for m in 1..=500 {
        let m2 = 2.0 * m as f64;
        let mut aa = m as f64 * (b - m as f64) * x / ((qam + m2) * (a + m2));
        d = 1.0 + aa * d;
        if d.abs() < tiny {
            d = tiny
        }
        c = 1.0 + aa / c;
        if c.abs() < tiny {
            c = tiny
        }
        d = 1.0 / d;
        h *= d * c;
        aa = -(a + m as f64) * (qab + m as f64) * x / ((a + m2) * (qap + m2));
        d = 1.0 + aa * d;
        if d.abs() < tiny {
            d = tiny
        }
        c = 1.0 + aa / c;
        if c.abs() < tiny {
            c = tiny
        }
        d = 1.0 / d;
        let delta = d * c;
        h *= delta;
        if (delta - 1.0).abs() < 3e-14 {
            break;
        }
    }
    h
}
fn regularized_gamma_q(a: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 1.0;
    }
    let scale = (-x + a * x.ln() - log_gamma(a)).exp();
    if x < a + 1.0 {
        let (mut ap, mut term, mut sum) = (a, 1.0 / a, 1.0 / a);
        for _ in 0..10000 {
            ap += 1.0;
            term *= x / ap;
            sum += term;
            if term.abs() < sum.abs() * 1e-15 {
                break;
            }
        }
        (1.0 - sum * scale).clamp(0.0, 1.0)
    } else {
        let tiny = 1e-300;
        let (mut b, mut c) = (x + 1.0 - a, 1.0 / tiny);
        let mut d = 1.0 / b;
        let mut h = d;
        for i in 1..=10000 {
            let an = -(i as f64) * (i as f64 - a);
            b += 2.0;
            d = an * d + b;
            if d.abs() < tiny {
                d = tiny
            }
            c = b + an / c;
            if c.abs() < tiny {
                c = tiny
            }
            d = 1.0 / d;
            let delta = d * c;
            h *= delta;
            if (delta - 1.0).abs() < 1e-15 {
                break;
            }
        }
        (scale * h).clamp(0.0, 1.0)
    }
}
fn log_gamma(z: f64) -> f64 {
    const C: [f64; 8] = [
        676.5203681218851,
        -1259.1392167224028,
        771.3234287776531,
        -176.6150291621406,
        12.507343278686905,
        -0.13857109526572012,
        9.984369578019572e-6,
        1.5056327351493116e-7,
    ];
    if z < 0.5 {
        return std::f64::consts::PI.ln()
            - (std::f64::consts::PI * z).sin().ln()
            - log_gamma(1.0 - z);
    }
    let q = z - 1.0;
    let mut x = 0.9999999999998099;
    for (i, c) in C.iter().enumerate() {
        x += c / (q + i as f64 + 1.0)
    }
    let t = q + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (q + 0.5) * t.ln() - t + x.ln()
}
