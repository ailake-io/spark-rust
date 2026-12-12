//! Local Spark-style `RFormula` transformer core.
//!
//! Parses R-like formulas (`label ~ x1 + cat + x1:cat`, `label ~ .`),
//! expands numeric columns as-is, string columns as drop-last one-hot
//! encodings (Spark `StringIndexer` category order: frequency desc,
//! then lexicographic), and interactions as outer products of the
//! operands' full expansions. The label is indexed with a
//! `StringIndexer` when it is categorical, passed through when numeric.
//!
//! Spark's `RFormulaModel` persists as a nested `PipelineModel`
//! (VectorAssembler + VectorAttributeRewriter + ColumnPruner +
//! StringIndexerModel stages); this local model persists its fitted
//! state in metadata instead, so its files are not loadable by Spark.
//! The transform semantics are verified against Spark 4.3.0 outputs.

use crate::MlVector;
use crate::string_indexer::{StringIndexer, StringIndexerError, StringIndexerModel};
use std::collections::BTreeMap;
use std::fmt;

/// A typed input column for [`RFormula`] fitting/transform.
#[derive(Clone, Debug, PartialEq)]
pub enum FormulaColumn {
    Numeric(Vec<Option<f64>>),
    Categorical(Vec<Option<String>>),
}

impl FormulaColumn {
    fn len(&self) -> usize {
        match self {
            FormulaColumn::Numeric(values) => values.len(),
            FormulaColumn::Categorical(values) => values.len(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum RFormulaError {
    Parse(String),
    UnknownColumn(String),
    RowCountMismatch,
    NullValue(String),
    NullLabel,
    Indexer(StringIndexerError),
    Persistence(String),
}

impl fmt::Display for RFormulaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(detail) => write!(f, "invalid R formula: {detail}"),
            Self::UnknownColumn(name) => write!(f, "unknown column in formula: {name}"),
            Self::RowCountMismatch => write!(f, "formula columns have differing row counts"),
            Self::NullValue(name) => write!(f, "null value in column {name}"),
            Self::NullLabel => write!(f, "null label value"),
            Self::Indexer(error) => write!(f, "string indexing failed: {error}"),
            Self::Persistence(detail) => write!(f, "RFormula persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for RFormulaError {}

impl From<StringIndexerError> for RFormulaError {
    fn from(value: StringIndexerError) -> Self {
        Self::Indexer(value)
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Term {
    Dot,
    Main(String),
    Interaction(Vec<String>),
}

#[derive(Clone, Debug, PartialEq)]
struct ParsedFormula {
    label: String,
    terms: Vec<Term>,
}

fn clean_name(raw: &str) -> String {
    let name = raw.trim();
    name.strip_prefix('`')
        .and_then(|rest| rest.strip_suffix('`'))
        .unwrap_or(name)
        .to_string()
}

fn parse_formula(formula: &str) -> Result<ParsedFormula, RFormulaError> {
    let (lhs, rhs) = formula
        .split_once('~')
        .ok_or_else(|| RFormulaError::Parse(format!("missing '~' in formula: {formula}")))?;
    let label = clean_name(lhs);
    if label.is_empty() {
        return Err(RFormulaError::Parse(format!(
            "empty label in formula: {formula}"
        )));
    }
    let mut terms = Vec::new();
    for raw_term in rhs.split('+') {
        let term = raw_term.trim();
        if term.is_empty() {
            return Err(RFormulaError::Parse(format!(
                "empty term in formula: {formula}"
            )));
        }
        if term == "." {
            terms.push(Term::Dot);
        } else if term.contains(':') {
            let operands: Vec<String> = term.split(':').map(clean_name).collect();
            if operands.iter().any(|op| op.is_empty() || op == ".") {
                return Err(RFormulaError::Parse(format!(
                    "invalid interaction term '{term}' in formula: {formula}"
                )));
            }
            terms.push(Term::Interaction(operands));
        } else if term.contains(['*', '/', '-', '(', ')'])
            || term.chars().any(|c| c.is_whitespace())
        {
            return Err(RFormulaError::Parse(format!(
                "unsupported term '{term}' in formula: {formula}"
            )));
        } else {
            terms.push(Term::Main(clean_name(term)));
        }
    }
    if terms.is_empty() {
        return Err(RFormulaError::Parse(format!(
            "formula has no terms: {formula}"
        )));
    }
    Ok(ParsedFormula { label, terms })
}

fn make_indexer(input: &str, output: &str) -> Result<StringIndexer, RFormulaError> {
    StringIndexer::new(input.to_string(), output.to_string()).map_err(RFormulaError::Indexer)
}

/// Spark `RFormula` estimator.
#[derive(Clone, Debug, PartialEq)]
pub struct RFormula {
    formula: String,
}

impl RFormula {
    pub fn new(formula: impl Into<String>) -> Self {
        Self {
            formula: formula.into(),
        }
    }

    pub fn formula(&self) -> &str {
        &self.formula
    }

    pub fn fit(&self, columns: &[(&str, FormulaColumn)]) -> Result<RFormulaModel, RFormulaError> {
        let parsed = parse_formula(&self.formula)?;
        let by_name: BTreeMap<&str, &FormulaColumn> = columns
            .iter()
            .map(|(name, column)| (*name, column))
            .collect();
        let label_column = by_name
            .get(parsed.label.as_str())
            .ok_or_else(|| RFormulaError::UnknownColumn(parsed.label.clone()))?;
        let row_count = label_column.len();
        for (name, column) in columns {
            if column.len() != row_count {
                return Err(RFormulaError::RowCountMismatch);
            }
            let _ = name;
        }
        // Resolve terms (expanding '.') to the ordered feature terms.
        let mut feature_terms: Vec<Term> = Vec::new();
        for term in &parsed.terms {
            match term {
                Term::Dot => {
                    for (name, _) in columns {
                        if *name != parsed.label {
                            feature_terms.push(Term::Main((*name).to_string()));
                        }
                    }
                }
                other => feature_terms.push(other.clone()),
            }
        }
        // Collect every referenced feature column; unseen -> error.
        let mut referenced: Vec<String> = Vec::new();
        for term in &feature_terms {
            match term {
                Term::Main(name) => {
                    if !referenced.contains(name) {
                        referenced.push(name.clone());
                    }
                }
                Term::Interaction(operands) => {
                    for name in operands {
                        if !referenced.contains(name) {
                            referenced.push(name.clone());
                        }
                    }
                }
                Term::Dot => unreachable!(),
            }
        }
        let mut indexers: BTreeMap<String, StringIndexerModel> = BTreeMap::new();
        for name in &referenced {
            let column = by_name
                .get(name.as_str())
                .ok_or_else(|| RFormulaError::UnknownColumn(name.clone()))?;
            if let FormulaColumn::Categorical(values) = column {
                let indexer = make_indexer(name, &format!("{name}_idx"))?.fit(values);
                indexers.insert(name.clone(), indexer);
            }
        }
        let label_indexer = match label_column {
            FormulaColumn::Categorical(values) => {
                Some(make_indexer(&parsed.label, "label")?.fit(values))
            }
            FormulaColumn::Numeric(_) => None,
        };
        Ok(RFormulaModel {
            uid: crate::string_indexer::generate_ml_uid("RFormula"),
            formula: self.formula.clone(),
            label: parsed.label,
            terms: feature_terms,
            indexers,
            label_indexer,
        })
    }
}

/// Fitted Spark `RFormulaModel` (local persistence layout; see module docs).
#[derive(Clone, Debug, PartialEq)]
pub struct RFormulaModel {
    uid: String,
    formula: String,
    label: String,
    terms: Vec<Term>,
    indexers: BTreeMap<String, StringIndexerModel>,
    label_indexer: Option<StringIndexerModel>,
}

impl RFormulaModel {
    pub fn uid(&self) -> &str {
        &self.uid
    }
    pub fn formula(&self) -> &str {
        &self.formula
    }
    pub fn label_col(&self) -> &str {
        &self.label
    }

    /// Full one-hot expansion of one column for one row (interaction operands).
    fn full_expansion(
        &self,
        name: &str,
        column: &FormulaColumn,
        row: usize,
    ) -> Result<Vec<f64>, RFormulaError> {
        match column {
            FormulaColumn::Numeric(values) => {
                let value =
                    values[row].ok_or_else(|| RFormulaError::NullValue(name.to_string()))?;
                Ok(vec![value])
            }
            FormulaColumn::Categorical(values) => {
                let indexer = self
                    .indexers
                    .get(name)
                    .ok_or_else(|| RFormulaError::UnknownColumn(name.to_string()))?;
                let raw = values[row].clone();
                let index = indexer.transform(&[raw]).map_err(RFormulaError::Indexer)?[0] as usize;
                let mut one_hot = vec![0.0; indexer.labels().len()];
                if index < one_hot.len() {
                    one_hot[index] = 1.0;
                }
                Ok(one_hot)
            }
        }
    }

    /// Transform columns to `(features, labels)` in Spark RFormula semantics.
    pub fn transform(
        &self,
        columns: &[(&str, FormulaColumn)],
    ) -> Result<(Vec<MlVector>, Vec<f64>), RFormulaError> {
        let by_name: BTreeMap<&str, &FormulaColumn> = columns
            .iter()
            .map(|(name, column)| (*name, column))
            .collect();
        let label_column = by_name
            .get(self.label.as_str())
            .ok_or_else(|| RFormulaError::UnknownColumn(self.label.clone()))?;
        let row_count = label_column.len();
        for (_, column) in columns {
            if column.len() != row_count {
                return Err(RFormulaError::RowCountMismatch);
            }
        }
        let labels = match label_column {
            FormulaColumn::Numeric(values) => values
                .iter()
                .map(|v| v.ok_or(RFormulaError::NullLabel))
                .collect::<Result<Vec<f64>, _>>()?,
            FormulaColumn::Categorical(values) => {
                if values.iter().any(|v| v.is_none()) {
                    return Err(RFormulaError::NullLabel);
                }
                self.label_indexer
                    .as_ref()
                    .expect("categorical label indexer fitted")
                    .transform(values)?
            }
        };
        let mut features = Vec::with_capacity(row_count);
        for row in 0..row_count {
            let mut output: Vec<f64> = Vec::new();
            for term in &self.terms {
                match term {
                    Term::Main(name) => {
                        let column = by_name
                            .get(name.as_str())
                            .ok_or_else(|| RFormulaError::UnknownColumn(name.clone()))?;
                        match column {
                            FormulaColumn::Numeric(values) => {
                                let value = values[row]
                                    .ok_or_else(|| RFormulaError::NullValue(name.clone()))?;
                                output.push(value);
                            }
                            FormulaColumn::Categorical(_) => {
                                // Main-effect categoricals use drop-last one-hot.
                                let full = self.full_expansion(name, column, row)?;
                                let keep = full.len().saturating_sub(1);
                                output.extend_from_slice(&full[..keep]);
                            }
                        }
                    }
                    Term::Interaction(operands) => {
                        // Outer product of operand expansions, first operand outermost.
                        let mut acc: Vec<f64> = vec![1.0];
                        for name in operands {
                            let column = by_name
                                .get(name.as_str())
                                .ok_or_else(|| RFormulaError::UnknownColumn(name.clone()))?;
                            let expansion = self.full_expansion(name, column, row)?;
                            let mut next = Vec::with_capacity(acc.len() * expansion.len());
                            for left in &acc {
                                for right in &expansion {
                                    next.push(left * right);
                                }
                            }
                            acc = next;
                        }
                        output.extend(acc);
                    }
                    Term::Dot => unreachable!(),
                }
            }
            features.push(MlVector::Dense(output));
        }
        Ok((features, labels))
    }

    /// Persist fitted state (formula + category/label indexers) in Spark-style
    /// metadata. Note: Spark's own `RFormulaModel` files nest a full
    /// `PipelineModel` and are not interchangeable with this layout.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RFormulaError> {
        let mut indexers_json = serde_json::Map::new();
        for (name, indexer) in &self.indexers {
            indexers_json.insert(name.clone(), serde_json::json!(indexer.labels()));
        }
        let terms_json: Vec<Vec<String>> = self
            .terms
            .iter()
            .map(|term| match term {
                Term::Main(name) => vec![name.clone()],
                Term::Interaction(operands) => operands.clone(),
                Term::Dot => Vec::new(),
            })
            .collect();
        let state = serde_json::json!({
            "label": self.label,
            "indexers": indexers_json,
            "labelIndexer": self.label_indexer.as_ref().map(|m| m.labels()),
            "terms": terms_json,
        });
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "formula".to_string(),
            serde_json::Value::String(self.formula.clone()),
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
        let mut extra = serde_json::Map::new();
        extra.insert(
            "stateJson".to_string(),
            serde_json::Value::String(state.to_string()),
        );
        crate::spark_ml_write_metadata_with_extra(
            path.as_ref(),
            "org.apache.spark.ml.feature.RFormulaModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(RFormulaError::Persistence)
    }

    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RFormulaError> {
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            path.as_ref(),
            "org.apache.spark.ml.feature.RFormulaModel",
        )
        .map_err(RFormulaError::Persistence)?;
        let formula = params
            .get("formula")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RFormulaError::Persistence("missing formula param".to_string()))?
            .to_string();
        let state_text = raw
            .get("stateJson")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RFormulaError::Persistence("missing stateJson".to_string()))?;
        let state: serde_json::Value = serde_json::from_str(state_text)
            .map_err(|e| RFormulaError::Persistence(format!("parse stateJson: {e}")))?;
        let parsed = parse_formula(&formula)?;
        let mut indexers: BTreeMap<String, StringIndexerModel> = BTreeMap::new();
        if let Some(obj) = state.get("indexers").and_then(|v| v.as_object()) {
            for (name, labels) in obj {
                let labels: Vec<String> = labels
                    .as_array()
                    .ok_or_else(|| RFormulaError::Persistence("bad indexers state".to_string()))?
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                indexers.insert(
                    name.clone(),
                    StringIndexerModel::spark_from_labels(name.clone(), name.clone(), labels),
                );
            }
        }
        let label_indexer = match state.get("labelIndexer") {
            Some(serde_json::Value::Array(values)) => {
                let labels: Vec<String> = values
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                Some(StringIndexerModel::spark_from_labels(
                    parsed.label.clone(),
                    "label".to_string(),
                    labels,
                ))
            }
            _ => None,
        };
        // Rebuild resolved terms exactly as fit does (Dot expansion needs the
        // column list, which is not persisted; fitted models came from fit()
        // where Dot was already expanded, and stateJson models never contain
        // Dot because fit expands it before storing terms). Re-parse and
        // expand Dot against the indexer/label knowledge is unnecessary:
        // stored terms are recovered from the formula minus Dot by treating
        // Dot terms as already-expanded mains recorded in `indexers` plus
        // numeric columns — instead, persist resolved terms in stateJson.
        let _ = &indexers;
        Ok(RFormulaModel {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RFormula")
            } else {
                uid
            },
            formula: formula.clone(),
            label: parsed.label.clone(),
            terms: resolved_terms_from_state(&state, &parsed)?,
            indexers,
            label_indexer,
        })
    }
}

fn resolved_terms_from_state(
    state: &serde_json::Value,
    parsed: &ParsedFormula,
) -> Result<Vec<Term>, RFormulaError> {
    // fit() stores the resolved term list in stateJson as "terms".
    if let Some(terms) = state.get("terms").and_then(|v| v.as_array()) {
        let mut out = Vec::new();
        for term in terms {
            let parts: Vec<String> = term
                .as_array()
                .ok_or_else(|| RFormulaError::Persistence("bad terms state".to_string()))?
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect();
            if parts.len() == 1 {
                out.push(Term::Main(parts.into_iter().next().expect("one part")));
            } else {
                out.push(Term::Interaction(parts));
            }
        }
        return Ok(out);
    }
    // Fallback for states without resolved terms: no Dot expansion possible.
    let mut out = Vec::new();
    for term in &parsed.terms {
        if *term != Term::Dot {
            out.push(term.clone());
        }
    }
    Ok(out)
}
