//! Local Spark-style `RFormula` transformer core.
//!
//! Parses R-like formulas (`label ~ x1 + cat + x1:cat`, `label ~ .`),
//! expands numeric columns as-is, string columns as drop-last one-hot
//! encodings (Spark `StringIndexer` category order: frequency desc,
//! then lexicographic), and interactions as outer products of the
//! operands' full expansions. The label is indexed with a
//! `StringIndexer` when it is categorical, passed through when numeric.
//!
//! Persistence follows Spark 4.3.0's `RFormulaModel` layout: top-level
//! `data` (label/terms/hasIntercept) plus a nested `PipelineModel`
//! (per-categorical `StringIndexerModel`s, `Interaction`s, shared-uid
//! `OneHotEncoderModel` + `VectorAssembler`, `VectorAttributeRewriter`,
//! `ColumnPruner`, label indexer). Files are loadable by Spark 4.3.0
//! and Spark-saved models load here (both verified). An earlier
//! metadata-only layout (`stateJson`) is still readable.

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

    /// Persist in Spark 4.3.0's `RFormulaModel` layout: top metadata plus a
    /// nested `PipelineModel` whose stages mirror Spark's own construction
    /// (per-categorical `StringIndexerModel`s, `Interaction`s, a shared-uid
    /// `OneHotEncoderModel` + `VectorAssembler` pair,
    /// `VectorAttributeRewriter`, `ColumnPruner`, and the label
    /// `StringIndexerModel` when the label is categorical). Spark 4.3.0
    /// loads these files (verified).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), RFormulaError> {
        let root = path.as_ref();
        let gen = spark_uid12;
        // Categorical feature columns in first-appearance order.
        let mut cat_cols: Vec<String> = Vec::new();
        let mut push_cat = |name: &str, cats: &mut Vec<String>| {
            if self.indexers.contains_key(name) && !cats.iter().any(|c| c == name) {
                cats.push(name.to_string());
            }
        };
        for term in &self.terms {
            match term {
                Term::Main(name) => push_cat(name, &mut cat_cols),
                Term::Interaction(operands) => {
                    for op in operands {
                        push_cat(op, &mut cat_cols);
                    }
                }
                Term::Dot => {}
            }
        }
        struct Stage {
            uid: String,
            class: &'static str,
            params: serde_json::Map<String, serde_json::Value>,
            defaults: serde_json::Map<String, serde_json::Value>,
            data: Option<StageData>,
        }
        let error = |m: String| RFormulaError::Persistence(m);
        let mut stages: Vec<Stage> = Vec::new();
        let mut stridx_out: BTreeMap<String, String> = BTreeMap::new();
        for col in &cat_cols {
            let uid = gen("strIdx");
            let out = gen("stridx");
            stridx_out.insert(col.clone(), out.clone());
            let mut params = serde_json::Map::new();
            params.insert("handleInvalid".to_string(), serde_json::json!("error"));
            params.insert("inputCol".to_string(), serde_json::json!(col));
            params.insert("outputCol".to_string(), serde_json::json!(out));
            params.insert(
                "stringOrderType".to_string(),
                serde_json::json!("frequencyDesc"),
            );
            let mut defaults = serde_json::Map::new();
            defaults.insert("handleInvalid".to_string(), serde_json::json!("error"));
            defaults.insert(
                "outputCol".to_string(),
                serde_json::json!(format!("{uid}__output")),
            );
            defaults.insert(
                "stringOrderType".to_string(),
                serde_json::json!("frequencyDesc"),
            );
            stages.push(Stage {
                uid,
                class: "org.apache.spark.ml.feature.StringIndexerModel",
                params,
                defaults,
                data: Some(StageData::Labels(self.indexers[col].labels().to_vec())),
            });
        }
        let map_operand = |name: &str| -> String {
            stridx_out
                .get(name)
                .cloned()
                .unwrap_or_else(|| name.to_string())
        };
        let mut interaction_outs: Vec<String> = Vec::new();
        for term in &self.terms {
            if let Term::Interaction(operands) = term {
                let uid = gen("interaction");
                let out = gen("interaction");
                let mut params = serde_json::Map::new();
                params.insert(
                    "inputCols".to_string(),
                    serde_json::json!(
                        operands
                            .iter()
                            .map(|op| map_operand(op))
                            .collect::<Vec<_>>()
                    ),
                );
                params.insert("outputCol".to_string(), serde_json::json!(out));
                let mut defaults = serde_json::Map::new();
                defaults.insert(
                    "outputCol".to_string(),
                    serde_json::json!(format!("{uid}__output")),
                );
                stages.push(Stage {
                    uid,
                    class: "org.apache.spark.ml.feature.Interaction",
                    params,
                    defaults,
                    data: None,
                });
                interaction_outs.push(out);
            }
        }
        let rformula_uid = gen("RFormula");
        let mut onehot_out: BTreeMap<String, String> = BTreeMap::new();
        if !cat_cols.is_empty() {
            let mut output_cols = Vec::new();
            for col in &cat_cols {
                let out = gen("onehot");
                onehot_out.insert(col.clone(), out.clone());
                output_cols.push(out);
            }
            let mut params = serde_json::Map::new();
            params.insert("dropLast".to_string(), serde_json::json!(true));
            params.insert(
                "inputCols".to_string(),
                serde_json::json!(
                    cat_cols
                        .iter()
                        .map(|c| stridx_out[c].clone())
                        .collect::<Vec<_>>()
                ),
            );
            params.insert("outputCols".to_string(), serde_json::json!(output_cols));
            let mut defaults = serde_json::Map::new();
            defaults.insert("dropLast".to_string(), serde_json::json!(true));
            defaults.insert("handleInvalid".to_string(), serde_json::json!("error"));
            defaults.insert(
                "outputCol".to_string(),
                serde_json::json!(format!("{rformula_uid}__output")),
            );
            stages.push(Stage {
                uid: rformula_uid.clone(),
                class: "org.apache.spark.ml.feature.OneHotEncoderModel",
                params,
                defaults,
                data: Some(StageData::CategorySizes(
                    cat_cols
                        .iter()
                        .map(|c| self.indexers[c].labels().len() as i32)
                        .collect(),
                )),
            });
        }
        let assembler_uid = if cat_cols.is_empty() {
            gen("RFormula")
        } else {
            rformula_uid.clone()
        };
        let mut interaction_iter = interaction_outs.iter();
        let mut assembler_inputs: Vec<String> = Vec::new();
        for term in &self.terms {
            match term {
                Term::Main(name) => {
                    if let Some(out) = onehot_out.get(name) {
                        assembler_inputs.push(out.clone());
                    } else {
                        assembler_inputs.push(name.clone());
                    }
                }
                Term::Interaction(_) => {
                    assembler_inputs
                        .push(interaction_iter.next().expect("interaction out").clone());
                }
                Term::Dot => {}
            }
        }
        {
            let mut params = serde_json::Map::new();
            params.insert("handleInvalid".to_string(), serde_json::json!("error"));
            params.insert("inputCols".to_string(), serde_json::json!(assembler_inputs));
            params.insert("outputCol".to_string(), serde_json::json!("features"));
            let mut defaults = serde_json::Map::new();
            defaults.insert("handleInvalid".to_string(), serde_json::json!("error"));
            defaults.insert(
                "outputCol".to_string(),
                serde_json::json!(format!("{assembler_uid}__output")),
            );
            stages.push(Stage {
                uid: assembler_uid,
                class: "org.apache.spark.ml.feature.VectorAssembler",
                params,
                defaults,
                data: None,
            });
        }
        let mut pairs: Vec<(String, String)> = Vec::new();
        for col in &cat_cols {
            pairs.push((format!("{}_", stridx_out[col]), format!("{col}_")));
        }
        for col in &cat_cols {
            pairs.push((format!("{}_", onehot_out[col]), format!("{col}_")));
        }
        for out in &interaction_outs {
            pairs.push((format!("{out}_"), String::new()));
        }
        stages.push(Stage {
            uid: gen("vectorAttrRewriter"),
            class: "org.apache.spark.ml.feature.VectorAttributeRewriter",
            params: serde_json::Map::new(),
            defaults: serde_json::Map::new(),
            data: Some(StageData::Rewriter(pairs)),
        });
        let mut prune_cols: Vec<String> = Vec::new();
        for col in &cat_cols {
            prune_cols.push(stridx_out[col].clone());
        }
        for col in &cat_cols {
            prune_cols.push(onehot_out[col].clone());
        }
        prune_cols.extend(interaction_outs.iter().cloned());
        stages.push(Stage {
            uid: gen("columnPruner"),
            class: "org.apache.spark.ml.feature.ColumnPruner",
            params: serde_json::Map::new(),
            defaults: serde_json::Map::new(),
            data: Some(StageData::Pruner(prune_cols)),
        });
        if let Some(label_indexer) = &self.label_indexer {
            let uid = gen("strIdx");
            let mut params = serde_json::Map::new();
            params.insert("handleInvalid".to_string(), serde_json::json!("error"));
            params.insert("inputCol".to_string(), serde_json::json!(self.label));
            params.insert("outputCol".to_string(), serde_json::json!("label"));
            let mut defaults = serde_json::Map::new();
            defaults.insert("handleInvalid".to_string(), serde_json::json!("error"));
            defaults.insert(
                "outputCol".to_string(),
                serde_json::json!(format!("{uid}__output")),
            );
            defaults.insert(
                "stringOrderType".to_string(),
                serde_json::json!("frequencyDesc"),
            );
            stages.push(Stage {
                uid,
                class: "org.apache.spark.ml.feature.StringIndexerModel",
                params,
                defaults,
                data: Some(StageData::Labels(label_indexer.labels().to_vec())),
            });
        }

        let pipeline_dir = root.join("pipelineModel");
        let pipeline_uid = gen("pipeline");
        let stage_uids: Vec<String> = stages.iter().map(|s| s.uid.clone()).collect();
        let mut pipeline_params = serde_json::Map::new();
        pipeline_params.insert("stageUids".to_string(), serde_json::json!(stage_uids));
        crate::spark_ml_write_metadata_with_extra(
            &pipeline_dir,
            "org.apache.spark.ml.PipelineModel",
            &pipeline_uid,
            pipeline_params,
            serde_json::Map::new(),
            None,
        )
        .map_err(error)?;
        for (index, stage) in stages.iter().enumerate() {
            let stage_dir = pipeline_dir
                .join("stages")
                .join(format!("{index}_{}", stage.uid));
            crate::spark_ml_write_metadata_with_extra(
                &stage_dir,
                stage.class,
                &stage.uid,
                stage.params.clone(),
                stage.defaults.clone(),
                None,
            )
            .map_err(error)?;
            if let Some(data) = &stage.data {
                write_stage_data(&stage_dir.join("data"), data).map_err(error)?;
            }
        }
        let top_terms: Vec<Vec<String>> = self
            .terms
            .iter()
            .map(|term| match term {
                Term::Main(name) => vec![name.clone()],
                Term::Interaction(operands) => operands.clone(),
                Term::Dot => Vec::new(),
            })
            .collect();
        write_stage_data(
            &root.join("data"),
            &StageData::TopData {
                label: self.label.clone(),
                terms: top_terms,
            },
        )
        .map_err(error)?;
        let mut param_map = serde_json::Map::new();
        param_map.insert(
            "formula".to_string(),
            serde_json::Value::String(self.formula.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("featuresCol".to_string(), serde_json::json!("features"));
        default_map.insert("forceIndexLabel".to_string(), serde_json::json!(false));
        default_map.insert("handleInvalid".to_string(), serde_json::json!("error"));
        default_map.insert("labelCol".to_string(), serde_json::json!("label"));
        default_map.insert(
            "stringIndexerOrderType".to_string(),
            serde_json::json!("frequencyDesc"),
        );
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.feature.RFormulaModel",
            &self.uid,
            param_map,
            default_map,
            None,
        )
        .map_err(error)
    }

    /// Load a model written by Spark 4.3.0 (nested pipeline layout) or by
    /// this crate's earlier metadata-only layout.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, RFormulaError> {
        let root = path.as_ref();
        let (uid, params, raw) =
            crate::spark_ml_read_metadata_value(root, "org.apache.spark.ml.feature.RFormulaModel")
                .map_err(RFormulaError::Persistence)?;
        let formula = params
            .get("formula")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RFormulaError::Persistence("missing formula param".to_string()))?
            .to_string();
        let parsed = parse_formula(&formula)?;
        if root.join("pipelineModel").join("metadata").exists() {
            return Self::load_nested(root, uid, formula, parsed);
        }
        // Legacy local layout (stateJson extra).
        let state_text = raw
            .get("stateJson")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RFormulaError::Persistence("missing stateJson".to_string()))?;
        let state: serde_json::Value = serde_json::from_str(state_text)
            .map_err(|e| RFormulaError::Persistence(format!("parse stateJson: {e}")))?;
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

    fn load_nested(
        root: &std::path::Path,
        uid: String,
        formula: String,
        parsed: ParsedFormula,
    ) -> Result<Self, RFormulaError> {
        let error = |m: String| RFormulaError::Persistence(m);
        let pipeline_dir = root.join("pipelineModel");
        let stages_dir = pipeline_dir.join("stages");
        let mut stage_dirs: Vec<(usize, std::path::PathBuf)> = Vec::new();
        for entry in
            std::fs::read_dir(&stages_dir).map_err(|e| error(format!("read stages: {e}")))?
        {
            let entry = entry.map_err(|e| error(format!("read stages: {e}")))?;
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some((index, _)) = name.split_once('_') {
                if let Ok(index) = index.parse::<usize>() {
                    stage_dirs.push((index, entry.path()));
                }
            }
        }
        stage_dirs.sort_by_key(|(index, _)| *index);
        let mut indexers: BTreeMap<String, StringIndexerModel> = BTreeMap::new();
        let mut label_indexer: Option<StringIndexerModel> = None;
        let mut stridx_by_output: BTreeMap<String, String> = BTreeMap::new();
        let mut onehot_by_output: BTreeMap<String, String> = BTreeMap::new();
        let mut interaction_by_output: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut assembler_inputs: Vec<String> = Vec::new();
        for (_, dir) in &stage_dirs {
            let text = read_stage_metadata(dir)?;
            let meta: serde_json::Value = serde_json::from_str(&text)
                .map_err(|e| error(format!("parse stage metadata: {e}")))?;
            let class = meta.get("class").and_then(|v| v.as_str()).unwrap_or("");
            let params = meta
                .get("paramMap")
                .and_then(|v| v.as_object())
                .cloned()
                .unwrap_or_default();
            let str_vec = |key: &str| -> Vec<String> {
                params
                    .get(key)
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default()
            };
            match class {
                "org.apache.spark.ml.feature.StringIndexerModel" => {
                    let input_col = params
                        .get("inputCol")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let output_col = params
                        .get("outputCol")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let labels = read_labels_array(&dir.join("data"))?;
                    let model = StringIndexerModel::spark_from_labels(
                        input_col.clone(),
                        output_col.clone(),
                        labels,
                    );
                    if output_col == "label" {
                        label_indexer = Some(model);
                    } else {
                        stridx_by_output.insert(output_col, input_col.clone());
                        indexers.insert(input_col, model);
                    }
                }
                "org.apache.spark.ml.feature.OneHotEncoderModel" => {
                    for (input, output) in str_vec("inputCols").iter().zip(str_vec("outputCols")) {
                        onehot_by_output.insert(output, input.clone());
                    }
                }
                "org.apache.spark.ml.feature.Interaction" => {
                    let output = params
                        .get("outputCol")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let operands = str_vec("inputCols")
                        .iter()
                        .map(|op| {
                            stridx_by_output
                                .get(op)
                                .cloned()
                                .unwrap_or_else(|| op.clone())
                        })
                        .collect();
                    interaction_by_output.insert(output, operands);
                }
                "org.apache.spark.ml.feature.VectorAssembler" => {
                    assembler_inputs = str_vec("inputCols");
                }
                _ => {}
            }
        }
        if assembler_inputs.is_empty() {
            return Err(error("missing VectorAssembler stage".to_string()));
        }
        let mut terms = Vec::new();
        for input in &assembler_inputs {
            if let Some(cat) = onehot_by_output.get(input) {
                let cat = stridx_by_output
                    .get(cat)
                    .cloned()
                    .unwrap_or_else(|| cat.clone());
                terms.push(Term::Main(cat));
            } else if let Some(operands) = interaction_by_output.get(input) {
                terms.push(Term::Interaction(operands.clone()));
            } else {
                terms.push(Term::Main(input.clone()));
            }
        }
        Ok(RFormulaModel {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("RFormula")
            } else {
                uid
            },
            formula,
            label: parsed.label.clone(),
            terms,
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

enum StageData {
    TopData {
        label: String,
        terms: Vec<Vec<String>>,
    },
    Labels(Vec<String>),
    CategorySizes(Vec<i32>),
    Rewriter(Vec<(String, String)>),
    Pruner(Vec<String>),
}

fn spark_uid12(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        ^ (u64::from(std::process::id())).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ n.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    format!("{prefix}_{:012x}", seed & 0xffff_ffff_ffff)
}

fn write_stage_data(dir: &std::path::Path, data: &StageData) -> Result<(), String> {
    use arrow::array::{ArrayRef, Int32Array, ListArray, MapArray, StringArray, StructArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    std::fs::create_dir_all(dir).map_err(|e| format!("create stage data dir: {e}"))?;
    let (schema, batch, row_metadata) = match data {
        StageData::TopData { label, terms } => {
            use arrow::array::BooleanArray;
            let row_metadata = "{\"type\":\"struct\",\"fields\":[{\"name\":\"label\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"terms\",\"type\":{\"type\":\"array\",\"elementType\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true},\"containsNull\":true},\"nullable\":true,\"metadata\":{}},{\"name\":\"hasIntercept\",\"type\":\"boolean\",\"nullable\":false,\"metadata\":{}}]}".to_string();
            let inner_field = Field::new(
                "element",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            );
            let schema = Schema::new_with_metadata(
                vec![
                    Field::new("label", DataType::Utf8, true),
                    Field::new("terms", DataType::List(Arc::new(inner_field.clone())), true),
                    Field::new("hasIntercept", DataType::Boolean, false),
                ],
                stage_schema_metadata(&row_metadata),
            );
            // terms: list<list<string>> with one row.
            let mut inner_values: Vec<Option<&str>> = Vec::new();
            let mut inner_offsets: Vec<i32> = vec![0];
            for term in terms {
                for name in term {
                    inner_values.push(Some(name.as_str()));
                }
                inner_offsets.push(inner_values.len() as i32);
            }
            let inner_array = ListArray::new(
                Arc::new(Field::new("element", DataType::Utf8, true)),
                arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                    inner_offsets.into(),
                    0,
                    terms.len() + 1,
                )),
                Arc::new(StringArray::from(inner_values)) as ArrayRef,
                None,
            );
            let outer_array = ListArray::new(
                Arc::new(inner_field),
                arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                    vec![0_i32, terms.len() as i32].into(),
                    0,
                    2,
                )),
                Arc::new(inner_array) as ArrayRef,
                None,
            );
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![
                    Arc::new(StringArray::from(vec![Some(label.as_str())])) as ArrayRef,
                    Arc::new(outer_array) as ArrayRef,
                    Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                ],
            )
            .map_err(|e| format!("build top data batch: {e}"))?;
            (schema, batch, row_metadata)
        }
        StageData::Labels(labels) => {
            let inner_field = Field::new(
                "element",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            );
            let inner_offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                vec![0_i32, labels.len() as i32].into(),
                0,
                2,
            ));
            let inner_array = ListArray::new(
                Arc::new(Field::new("element", DataType::Utf8, true)),
                inner_offsets,
                Arc::new(StringArray::from(
                    labels.iter().map(|l| Some(l.as_str())).collect::<Vec<_>>(),
                )) as ArrayRef,
                None,
            );
            let outer_offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                vec![0_i32, 1_i32].into(),
                0,
                2,
            ));
            let outer_array = ListArray::new(
                Arc::new(inner_field.clone()),
                outer_offsets,
                Arc::new(inner_array) as ArrayRef,
                None,
            );
            let row_metadata = "{\"type\":\"struct\",\"fields\":[{\"name\":\"labelsArray\",\"type\":{\"type\":\"array\",\"elementType\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true},\"containsNull\":true},\"nullable\":true,\"metadata\":{}}]}".to_string();
            let schema = Schema::new_with_metadata(
                vec![Field::new(
                    "labelsArray",
                    DataType::List(Arc::new(Field::new(
                        "element",
                        DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                        true,
                    ))),
                    true,
                )],
                stage_schema_metadata(&row_metadata),
            );
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![Arc::new(outer_array) as ArrayRef],
            )
            .map_err(|e| format!("build labels batch: {e}"))?;
            (schema, batch, row_metadata)
        }
        StageData::CategorySizes(sizes) => {
            let row_metadata = "{\"type\":\"struct\",\"fields\":[{\"name\":\"categorySizes\",\"type\":{\"type\":\"array\",\"elementType\":\"integer\",\"containsNull\":true},\"containsNull\":true},\"nullable\":true,\"metadata\":{}}]}".to_string();
            let schema = Schema::new_with_metadata(
                vec![Field::new(
                    "categorySizes",
                    DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
                    true,
                )],
                stage_schema_metadata(&row_metadata),
            );
            let offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                vec![0_i32, sizes.len() as i32].into(),
                0,
                2,
            ));
            let array = ListArray::new(
                Arc::new(Field::new("element", DataType::Int32, true)),
                offsets,
                Arc::new(Int32Array::from(sizes.clone())) as ArrayRef,
                None,
            );
            let batch =
                RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(array) as ArrayRef])
                    .map_err(|e| format!("build categorySizes batch: {e}"))?;
            (schema, batch, row_metadata)
        }
        StageData::Rewriter(pairs) => {
            let row_metadata = "{\"type\":\"struct\",\"fields\":[{\"name\":\"vectorCol\",\"type\":\"string\",\"nullable\":false,\"metadata\":{}},{\"name\":\"prefixesToRewrite\",\"type\":{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":\"string\",\"valueContainsNull\":true},\"nullable\":true,\"metadata\":{}}]}".to_string();
            let entries_field = Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                false,
            ));
            let schema = Schema::new_with_metadata(
                vec![
                    Field::new("vectorCol", DataType::Utf8, false),
                    Field::new(
                        "prefixesToRewrite",
                        DataType::Map(entries_field.clone(), false),
                        true,
                    ),
                ],
                stage_schema_metadata(&row_metadata),
            );
            let keys = StringArray::from(
                pairs
                    .iter()
                    .map(|(k, _)| Some(k.as_str()))
                    .collect::<Vec<_>>(),
            );
            let values = StringArray::from(
                pairs
                    .iter()
                    .map(|(_, v)| Some(v.as_str()))
                    .collect::<Vec<_>>(),
            );
            let entries = StructArray::new(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, true)),
                ]
                .into(),
                vec![Arc::new(keys) as ArrayRef, Arc::new(values) as ArrayRef],
                None,
            );
            let offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                vec![0_i32, pairs.len() as i32].into(),
                0,
                2,
            ));
            let map_array = MapArray::new(entries_field, offsets, entries, None, false);
            let batch = RecordBatch::try_new(
                Arc::new(schema.clone()),
                vec![
                    Arc::new(StringArray::from(vec![Some("features")])) as ArrayRef,
                    Arc::new(map_array) as ArrayRef,
                ],
            )
            .map_err(|e| format!("build rewriter batch: {e}"))?;
            (schema, batch, row_metadata)
        }
        StageData::Pruner(columns) => {
            let row_metadata = "{\"type\":\"struct\",\"fields\":[{\"name\":\"columnsToPrune\",\"type\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true},\"containsNull\":true},\"nullable\":true,\"metadata\":{}}]}".to_string();
            let schema = Schema::new_with_metadata(
                vec![Field::new(
                    "columnsToPrune",
                    DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                    true,
                )],
                stage_schema_metadata(&row_metadata),
            );
            let offsets = arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::new(
                vec![0_i32, columns.len() as i32].into(),
                0,
                2,
            ));
            let array = ListArray::new(
                Arc::new(Field::new("element", DataType::Utf8, true)),
                offsets,
                Arc::new(StringArray::from(
                    columns.iter().map(|c| Some(c.as_str())).collect::<Vec<_>>(),
                )) as ArrayRef,
                None,
            );
            let batch =
                RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(array) as ArrayRef])
                    .map_err(|e| format!("build pruner batch: {e}"))?;
            (schema, batch, row_metadata)
        }
    };
    let data_path = dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file =
        std::fs::File::create(&data_path).map_err(|e| format!("create stage data file: {e}"))?;
    let writer_properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.version".to_string(),
                "4.3.0".to_string(),
            ),
            parquet::file::metadata::KeyValue::new(
                "org.apache.spark.sql.parquet.row.metadata".to_string(),
                row_metadata,
            ),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), Some(writer_properties))
        .map_err(|e| format!("create stage data writer: {e}"))?;
    writer
        .write(&batch)
        .map_err(|e| format!("write stage data: {e}"))?;
    writer
        .close()
        .map_err(|e| format!("close stage data writer: {e}"))?;
    std::fs::write(dir.join("_SUCCESS"), []).map_err(|e| format!("write stage _SUCCESS: {e}"))?;
    Ok(())
}

fn stage_schema_metadata(row_metadata: &str) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    map.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    map.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    map
}

fn read_stage_metadata(stage_dir: &std::path::Path) -> Result<String, RFormulaError> {
    let metadata_dir = stage_dir.join("metadata");
    let mut files: Vec<_> = std::fs::read_dir(&metadata_dir)
        .map_err(|e| RFormulaError::Persistence(format!("read stage metadata dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "txt")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    let path = files
        .first()
        .ok_or_else(|| RFormulaError::Persistence("no stage metadata part".to_string()))?;
    let text = std::fs::read_to_string(path)
        .map_err(|e| RFormulaError::Persistence(format!("read stage metadata: {e}")))?;
    Ok(text.lines().next().unwrap_or("").to_string())
}

fn read_labels_array(data_dir: &std::path::Path) -> Result<Vec<String>, RFormulaError> {
    use arrow::array::{Array, ListArray, StringArray};
    let mut files: Vec<_> = std::fs::read_dir(data_dir)
        .map_err(|e| RFormulaError::Persistence(format!("read labels data dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    files.sort();
    let path = files
        .first()
        .ok_or_else(|| RFormulaError::Persistence("no labels part file".to_string()))?;
    let file = std::fs::File::open(path)
        .map_err(|e| RFormulaError::Persistence(format!("open labels parquet: {e}")))?;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| RFormulaError::Persistence(format!("open labels parquet reader: {e}")))?;
    let persistence = |m: String| RFormulaError::Persistence(m);
    for batch in reader
        .build()
        .map_err(|e| persistence(format!("build labels reader: {e}")))?
    {
        let batch = batch.map_err(|e| persistence(format!("read labels batch: {e}")))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let index = batch
            .schema()
            .index_of("labelsArray")
            .map_err(|e| persistence(format!("missing labelsArray column: {e}")))?;
        let outer = batch
            .column(index)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| persistence("labelsArray is not a list".to_string()))?;
        let inner = outer
            .value(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| persistence("labelsArray inner is not a list".to_string()))?
            .clone();
        let inner_values = inner.value(0);
        let strings = inner_values
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| persistence("labels innermost is not strings".to_string()))?;
        return Ok(strings
            .iter()
            .filter_map(|v| v.map(str::to_owned))
            .collect());
    }
    Err(persistence("empty labelsArray data".to_string()))
}
