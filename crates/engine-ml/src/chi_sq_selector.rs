//! Local native core for Spark ML `ChiSqSelector`.
//!
//! This implementation computes a Pearson contingency-table chi-square test
//! for each feature against a numeric categorical label, then applies Spark's
//! selector modes (`numTopFeatures`, `percentile`, `fpr`, `fdr`, or `fwe`).
//! It operates on one local batch; DataFrame metadata, distributed reduction,
//! persistence, and exact Apache Commons Math floating-point parity are not
//! included.

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::{MlVector, SparseVector, VectorError};

// Spark stores category counts and degrees of freedom in signed Int values;
// avoid an extra local cap below that API limit.
const MAX_CATEGORIES: usize = i32::MAX as usize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChiSqSelectorType {
    #[default]
    NumTopFeatures,
    Percentile,
    Fpr,
    Fdr,
    Fwe,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChiSqSelector {
    selector_type: ChiSqSelectorType,
    num_top_features: usize,
    percentile: f64,
    fpr: f64,
    fdr: f64,
    fwe: f64,
    features_col: String,
    label_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChiSqSelectorModel {
    uid: String,
    selected_features: Vec<usize>,
    input_dimension: usize,
    features_col: String,
    output_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChiSqSelectorError {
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
    TooManyCategories {
        feature: Option<usize>,
        count: usize,
    },
    InvalidNumTopFeatures(usize),
    InvalidProbability {
        parameter: &'static str,
        value: f64,
    },
    InvalidColumnName(&'static str),
    TransformDimensionMismatch {
        expected: usize,
        actual: usize,
    },
    Vector(VectorError),
    Persistence(String),
}

impl fmt::Display for ChiSqSelectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "ChiSqSelector requires at least one sample"),
            Self::NoFeatures => write!(f, "ChiSqSelector requires at least one feature"),
            Self::LabelCountMismatch { vectors, labels } => write!(
                f,
                "ChiSqSelector received {vectors} vectors but {labels} labels"
            ),
            Self::DimensionMismatch {
                sample,
                expected,
                actual,
            } => write!(
                f,
                "ChiSqSelector sample {sample} has dimension {actual}, expected {expected}"
            ),
            Self::TooManyCategories { feature, count } => match feature {
                Some(feature) => write!(
                    f,
                    "ChiSqSelector feature {feature} has {count} categories; Spark supports at most {MAX_CATEGORIES}"
                ),
                None => write!(
                    f,
                    "ChiSqSelector label has {count} categories; Spark supports at most {MAX_CATEGORIES}"
                ),
            },
            Self::InvalidNumTopFeatures(value) => write!(
                f,
                "numTopFeatures must be greater than or equal to 1, got {value}"
            ),
            Self::InvalidProbability { parameter, value } => write!(
                f,
                "{parameter} must be a finite number between 0 and 1, got {value}"
            ),
            Self::InvalidColumnName(parameter) => {
                write!(
                    f,
                    "ChiSqSelector {parameter} must be a non-empty column name"
                )
            }
            Self::TransformDimensionMismatch { expected, actual } => write!(
                f,
                "ChiSqSelector transform vector has dimension {actual}, expected {expected}"
            ),
            Self::Vector(error) => write!(f, "ChiSqSelector vector operation failed: {error}"),
            Self::Persistence(detail) => {
                write!(f, "ChiSqSelector persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for ChiSqSelectorError {}

impl From<VectorError> for ChiSqSelectorError {
    fn from(value: VectorError) -> Self {
        Self::Vector(value)
    }
}

impl Default for ChiSqSelector {
    fn default() -> Self {
        Self {
            selector_type: ChiSqSelectorType::NumTopFeatures,
            num_top_features: 50,
            percentile: 0.1,
            fpr: 0.05,
            fdr: 0.05,
            fwe: 0.05,
            features_col: "features".into(),
            label_col: "label".into(),
            output_col: "selectedFeatures".into(),
        }
    }
}

impl ChiSqSelector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_selector_type(mut self, value: ChiSqSelectorType) -> Self {
        self.selector_type = value;
        self
    }

    pub fn with_num_top_features(mut self, value: usize) -> Result<Self, ChiSqSelectorError> {
        if value == 0 {
            return Err(ChiSqSelectorError::InvalidNumTopFeatures(value));
        }
        self.num_top_features = value;
        Ok(self)
    }

    pub fn with_percentile(mut self, value: f64) -> Result<Self, ChiSqSelectorError> {
        validate_probability("percentile", value)?;
        self.percentile = value;
        Ok(self)
    }

    pub fn with_fpr(mut self, value: f64) -> Result<Self, ChiSqSelectorError> {
        validate_probability("fpr", value)?;
        self.fpr = value;
        Ok(self)
    }

    pub fn with_fdr(mut self, value: f64) -> Result<Self, ChiSqSelectorError> {
        validate_probability("fdr", value)?;
        self.fdr = value;
        Ok(self)
    }

    pub fn with_fwe(mut self, value: f64) -> Result<Self, ChiSqSelectorError> {
        validate_probability("fwe", value)?;
        self.fwe = value;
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

    pub fn selector_type(&self) -> ChiSqSelectorType {
        self.selector_type
    }

    pub fn num_top_features(&self) -> usize {
        self.num_top_features
    }

    pub fn percentile(&self) -> f64 {
        self.percentile
    }

    pub fn fpr(&self) -> f64 {
        self.fpr
    }

    pub fn fdr(&self) -> f64 {
        self.fdr
    }

    pub fn fwe(&self) -> f64 {
        self.fwe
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

    pub fn validate_columns(&self, schema_columns: &[&str]) -> Result<(), ChiSqSelectorError> {
        for (parameter, column) in [
            ("featuresCol", self.features_col.as_str()),
            ("labelCol", self.label_col.as_str()),
            ("outputCol", self.output_col.as_str()),
        ] {
            if column.is_empty() {
                return Err(ChiSqSelectorError::InvalidColumnName(parameter));
            }
        }
        if !schema_columns.contains(&self.features_col.as_str()) {
            return Err(ChiSqSelectorError::InvalidColumnName("featuresCol"));
        }
        if !schema_columns.contains(&self.label_col.as_str()) {
            return Err(ChiSqSelectorError::InvalidColumnName("labelCol"));
        }
        Ok(())
    }

    /// Fits local chi-square tests and selects feature indices using Spark's
    /// configured selector mode. Labels are numeric values treated as
    /// categorical, matching `ChiSquareTest`.
    pub fn fit(
        &self,
        vectors: &[MlVector],
        labels: &[f64],
    ) -> Result<ChiSqSelectorModel, ChiSqSelectorError> {
        let first = vectors.first().ok_or(ChiSqSelectorError::EmptyInput)?;
        if vectors.len() != labels.len() {
            return Err(ChiSqSelectorError::LabelCountMismatch {
                vectors: vectors.len(),
                labels: labels.len(),
            });
        }
        let dimension = first.size();
        if dimension == 0 {
            return Err(ChiSqSelectorError::NoFeatures);
        }

        let labels: Vec<f64> = labels.iter().copied().map(canonical_value).collect();
        let mut label_values = labels.clone();
        sort_dedup(&mut label_values);
        if label_values.len() > MAX_CATEGORIES {
            return Err(ChiSqSelectorError::TooManyCategories {
                feature: None,
                count: label_values.len(),
            });
        }
        let label_indices: HashMap<u64, usize> = label_values
            .iter()
            .enumerate()
            .map(|(index, value)| (value.to_bits(), index))
            .collect();

        let mut feature_values = vec![Vec::<f64>::new(); dimension];
        let mut feature_seen = vec![HashSet::<u64>::new(); dimension];
        for (sample, vector) in vectors.iter().enumerate() {
            if vector.size() != dimension {
                return Err(ChiSqSelectorError::DimensionMismatch {
                    sample,
                    expected: dimension,
                    actual: vector.size(),
                });
            }
            visit_coordinates(vector, |feature, raw_value| {
                let value = canonical_value(raw_value);
                if feature_seen[feature].insert(value.to_bits()) {
                    feature_values[feature].push(value);
                }
            });
        }
        for (feature, values) in feature_values.iter_mut().enumerate() {
            sort_dedup(values);
            if values.len() > MAX_CATEGORIES {
                return Err(ChiSqSelectorError::TooManyCategories {
                    feature: Some(feature),
                    count: values.len(),
                });
            }
        }

        let feature_indices: Vec<HashMap<u64, usize>> = feature_values
            .iter()
            .map(|values| {
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| (value.to_bits(), index))
                    .collect()
            })
            .collect();
        let mut contingency_counts: Vec<HashMap<(usize, usize), u64>> =
            (0..dimension).map(|_| HashMap::new()).collect();
        for (sample, vector) in vectors.iter().enumerate() {
            let label_index = label_indices[&labels[sample].to_bits()];
            visit_coordinates(vector, |feature, raw_value| {
                let value_index = feature_indices[feature][&canonical_value(raw_value).to_bits()];
                *contingency_counts[feature]
                    .entry((value_index, label_index))
                    .or_default() += 1;
            });
        }

        let mut p_values = Vec::with_capacity(dimension);
        for feature in 0..dimension {
            let (statistic, degrees_of_freedom) = pearson_statistic(
                feature_values[feature].len(),
                label_values.len(),
                &contingency_counts[feature],
                vectors.len() as f64,
            );
            let p_value = if degrees_of_freedom == 0 {
                1.0
            } else {
                chi_square_survival(statistic, degrees_of_freedom)
            };
            p_values.push(p_value);
        }

        let selected_features = self.select(&p_values);
        Ok(ChiSqSelectorModel {
            uid: crate::string_indexer::generate_ml_uid("ChiSqSelector"),
            selected_features,
            input_dimension: dimension,
            features_col: self.features_col.clone(),
            output_col: self.output_col.clone(),
        })
    }

    fn select(&self, p_values: &[f64]) -> Vec<usize> {
        let mut ranked: Vec<usize> = (0..p_values.len()).collect();
        ranked.sort_by(|&left, &right| {
            p_values[left]
                .total_cmp(&p_values[right])
                .then_with(|| left.cmp(&right))
        });
        let n = p_values.len();
        let mut selected = match self.selector_type {
            ChiSqSelectorType::NumTopFeatures => ranked
                .into_iter()
                .take(self.num_top_features.min(n))
                .collect(),
            ChiSqSelectorType::Percentile => {
                let count = (n as f64 * self.percentile) as usize;
                ranked.into_iter().take(count).collect()
            }
            ChiSqSelectorType::Fpr => ranked
                .into_iter()
                .filter(|&feature| p_values[feature] < self.fpr)
                .collect(),
            ChiSqSelectorType::Fdr => {
                let cutoff = self.fdr / n as f64;
                let max_rank = ranked
                    .iter()
                    .enumerate()
                    .filter(|(rank, feature)| p_values[**feature] <= cutoff * (*rank + 1) as f64)
                    .map(|(rank, _)| rank)
                    .max();
                match max_rank {
                    Some(last) => ranked.into_iter().take(last + 1).collect(),
                    None => Vec::new(),
                }
            }
            ChiSqSelectorType::Fwe => ranked
                .into_iter()
                .filter(|&feature| p_values[feature] < self.fwe / n as f64)
                .collect(),
        };
        selected.sort_unstable();
        selected
    }
}

impl ChiSqSelectorModel {
    pub fn selected_features(&self) -> &[usize] {
        &self.selected_features
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `ChiSqSelectorModel` layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), ChiSqSelectorError> {
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String(self.features_col.clone()),
        );
        param_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(self.output_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("fdr".to_string(), serde_json::json!(0.05_f64));
        default_map.insert(
            "featuresCol".to_string(),
            serde_json::Value::String("features".to_string()),
        );
        default_map.insert("fpr".to_string(), serde_json::json!(0.05_f64));
        default_map.insert("fwe".to_string(), serde_json::json!(0.05_f64));
        default_map.insert(
            "labelCol".to_string(),
            serde_json::Value::String("label".to_string()),
        );
        default_map.insert("numTopFeatures".to_string(), serde_json::json!(50_i64));
        default_map.insert(
            "outputCol".to_string(),
            serde_json::Value::String(format!("{}__output", self.uid)),
        );
        default_map.insert("percentile".to_string(), serde_json::json!(0.1_f64));
        default_map.insert(
            "selectorType".to_string(),
            serde_json::Value::String("numTopFeatures".to_string()),
        );
        crate::spark_ml_write_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.ChiSqSelectorModel",
            &self.uid,
            param_map,
            default_map,
            &self.selected_features,
        )
        .map_err(ChiSqSelectorError::Persistence)
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, ChiSqSelectorError> {
        let (uid, params, selected_features) = crate::spark_ml_read_selected_features(
            path.as_ref(),
            "org.apache.spark.ml.feature.ChiSqSelectorModel",
        )
        .map_err(ChiSqSelectorError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let dimension = selected_features.iter().max().map(|v| v + 1).unwrap_or(0);
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("ChiSqSelector")
            } else {
                uid
            },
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

    pub fn transform(&self, vector: &MlVector) -> Result<MlVector, ChiSqSelectorError> {
        if vector.size() != self.input_dimension {
            return Err(ChiSqSelectorError::TransformDimensionMismatch {
                expected: self.input_dimension,
                actual: vector.size(),
            });
        }
        match vector {
            MlVector::Dense(values) => Ok(MlVector::Dense(
                self.selected_features
                    .iter()
                    .map(|&index| values[index])
                    .collect(),
            )),
            MlVector::Sparse(sparse) => {
                let mut indices = Vec::new();
                let mut values = Vec::new();
                let mut source = 0;
                for (output, &selected) in self.selected_features.iter().enumerate() {
                    while source < sparse.indices().len() && sparse.indices()[source] < selected {
                        source += 1;
                    }
                    if source < sparse.indices().len() && sparse.indices()[source] == selected {
                        indices.push(output);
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
    ) -> Result<Vec<MlVector>, ChiSqSelectorError> {
        vectors
            .iter()
            .map(|vector| self.transform(vector))
            .collect()
    }
}

fn validate_probability(parameter: &'static str, value: f64) -> Result<(), ChiSqSelectorError> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(ChiSqSelectorError::InvalidProbability { parameter, value });
    }
    Ok(())
}

fn canonical_value(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}

fn sort_dedup(values: &mut Vec<f64>) {
    values.sort_by(f64::total_cmp);
    values.dedup_by(|left, right| left.to_bits() == right.to_bits());
}

fn visit_coordinates(vector: &MlVector, mut visit: impl FnMut(usize, f64)) {
    match vector {
        MlVector::Dense(values) => {
            for (feature, value) in values.iter().copied().enumerate() {
                visit(feature, value);
            }
        }
        MlVector::Sparse(sparse) => {
            let mut stored = 0;
            for feature in 0..sparse.size() {
                let value =
                    if stored < sparse.indices().len() && sparse.indices()[stored] == feature {
                        let value = sparse.values()[stored];
                        stored += 1;
                        value
                    } else {
                        0.0
                    };
                visit(feature, value);
            }
        }
    }
}

fn pearson_statistic(
    num_feature_categories: usize,
    num_labels: usize,
    counts: &HashMap<(usize, usize), u64>,
    total: f64,
) -> (f64, usize) {
    let degrees_of_freedom = num_feature_categories
        .saturating_sub(1)
        .saturating_mul(num_labels.saturating_sub(1));
    if degrees_of_freedom == 0 || total == 0.0 {
        return (0.0, 0);
    }
    let mut feature_sums = vec![0.0; num_feature_categories];
    let mut label_sums = vec![0.0; num_labels];
    for (&(feature, label), &count) in counts {
        feature_sums[feature] += count as f64;
        label_sums[label] += count as f64;
    }
    // Sum observed^2/expected over nonzero cells, then subtract the total;
    // zero cells contribute zero to that equivalent Pearson expansion.
    let mut statistic = -total;
    for (&(feature, label), &count) in counts {
        let observed = count as f64;
        let expected = feature_sums[feature] * label_sums[label] / total;
        statistic += observed * observed / expected;
    }
    (statistic.max(0.0), degrees_of_freedom)
}

fn chi_square_survival(statistic: f64, degrees_of_freedom: usize) -> f64 {
    if statistic <= 0.0 {
        return 1.0;
    }
    regularized_gamma_q(degrees_of_freedom as f64 * 0.5, statistic * 0.5)
}

// Regularized upper incomplete gamma Q(a, x), used for chi-square survival.
fn regularized_gamma_q(a: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 1.0;
    }
    if !x.is_finite() {
        return 0.0;
    }
    let log_scale = -x + a * x.ln() - log_gamma(a);
    if x < a + 1.0 {
        let mut ap = a;
        let mut term = 1.0 / a;
        let mut sum = term;
        for _ in 0..10_000 {
            ap += 1.0;
            term *= x / ap;
            sum += term;
            if term.abs() <= sum.abs() * 1.0e-15 {
                break;
            }
        }
        (1.0 - sum * log_scale.exp()).clamp(0.0, 1.0)
    } else {
        let tiny = 1.0e-300;
        let mut b = x + 1.0 - a;
        let mut c = 1.0 / tiny;
        let mut d = 1.0 / b;
        let mut h = d;
        for index in 1..=10_000 {
            let i = index as f64;
            let an = -i * (i - a);
            b += 2.0;
            d = an * d + b;
            if d.abs() < tiny {
                d = tiny;
            }
            c = b + an / c;
            if c.abs() < tiny {
                c = tiny;
            }
            d = 1.0 / d;
            let delta = d * c;
            h *= delta;
            if (delta - 1.0).abs() <= 1.0e-15 {
                break;
            }
        }
        (log_scale.exp() * h).clamp(0.0, 1.0)
    }
}

fn log_gamma(z: f64) -> f64 {
    const COEFFICIENTS: [f64; 8] = [
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if z < 0.5 {
        return std::f64::consts::PI.ln()
            - (std::f64::consts::PI * z).sin().ln()
            - log_gamma(1.0 - z);
    }
    let shifted = z - 1.0;
    let mut x = 0.999_999_999_999_809_9;
    for (index, coefficient) in COEFFICIENTS.iter().enumerate() {
        x += coefficient / (shifted + index as f64 + 1.0);
    }
    let t = shifted + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (shifted + 0.5) * t.ln() - t + x.ln()
}
