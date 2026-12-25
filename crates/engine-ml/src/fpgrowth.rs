//! Local, JVM-independent frequent pattern mining core.
//!
//! `FPGrowth` mines one in-memory batch using conditional FP-trees. Items must
//! have a stable total order so itemsets and rule generation are deterministic.
//! This is not the distributed PFP implementation used by Spark: DataFrame
//! schema handling, distributed aggregation, Spark persistence, and exact
//! output ordering parity remain outside this module.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;

#[derive(Clone, Debug, PartialEq)]
pub struct FPGrowth {
    min_support: f64,
    min_confidence: f64,
    items_col: String,
    prediction_col: String,
    max_itemset_size: Option<usize>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FrequentItemset<T> {
    pub items: Vec<T>,
    pub frequency: u64,
    pub support: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AssociationRule<T> {
    pub premise: Vec<T>,
    pub consequent: Vec<T>,
    pub confidence: f64,
    /// Additional local metric; Spark's `FPGrowthModel.associationRules`
    /// exposes confidence only.
    pub lift: f64,
    /// Additional local metric. It is `None` when confidence is exactly one.
    pub conviction: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FPGrowthModel<T> {
    uid: String,
    min_confidence: f64,
    itemsets: Vec<FrequentItemset<T>>,
    rules: Vec<AssociationRule<T>>,
    transaction_count: usize,
    items_col: String,
    prediction_col: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FPGrowthError {
    InvalidMinSupport(f64),
    InvalidMinConfidence(f64),
    InvalidMaxItemsetSize(usize),
    InvalidColumnName(&'static str),
    Persistence(String),
}

impl fmt::Display for FPGrowthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMinSupport(value) => {
                write!(f, "minSupport must be in [0, 1], got {value}")
            }
            Self::InvalidMinConfidence(value) => {
                write!(f, "minConfidence must be in [0, 1], got {value}")
            }
            Self::InvalidMaxItemsetSize(value) => {
                write!(f, "maxItemsetSize must be greater than zero, got {value}")
            }
            Self::InvalidColumnName(name) => write!(f, "{name} must be a non-empty column name"),
            Self::Persistence(detail) => {
                write!(f, "FPGrowth persistence failed: {detail}")
            }
        }
    }
}

impl std::error::Error for FPGrowthError {}

impl Default for FPGrowth {
    fn default() -> Self {
        Self {
            min_support: 0.3,
            min_confidence: 0.8,
            items_col: "items".into(),
            prediction_col: "prediction".into(),
            max_itemset_size: None,
        }
    }
}

impl FPGrowth {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_min_support(mut self, value: f64) -> Result<Self, FPGrowthError> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            return Err(FPGrowthError::InvalidMinSupport(value));
        }
        self.min_support = value;
        Ok(self)
    }

    pub fn with_min_confidence(mut self, value: f64) -> Result<Self, FPGrowthError> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            return Err(FPGrowthError::InvalidMinConfidence(value));
        }
        self.min_confidence = value;
        Ok(self)
    }

    pub fn with_items_col(mut self, value: impl Into<String>) -> Self {
        self.items_col = value.into();
        self
    }

    pub fn with_prediction_col(mut self, value: impl Into<String>) -> Self {
        self.prediction_col = value.into();
        self
    }

    /// Caps emitted itemset length to bound combinatorial local workloads.
    /// The default is unlimited, matching Spark's parameter surface.
    pub fn with_max_itemset_size(mut self, value: usize) -> Result<Self, FPGrowthError> {
        if value == 0 {
            return Err(FPGrowthError::InvalidMaxItemsetSize(value));
        }
        self.max_itemset_size = Some(value);
        Ok(self)
    }

    pub fn min_support(&self) -> f64 {
        self.min_support
    }

    pub fn min_confidence(&self) -> f64 {
        self.min_confidence
    }

    pub fn items_col(&self) -> &str {
        &self.items_col
    }

    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }

    pub fn validate_columns(&self, columns: &[&str]) -> Result<(), FPGrowthError> {
        if self.items_col.is_empty() {
            return Err(FPGrowthError::InvalidColumnName("itemsCol"));
        }
        if self.prediction_col.is_empty() {
            return Err(FPGrowthError::InvalidColumnName("predictionCol"));
        }
        if !columns.contains(&self.items_col.as_str()) {
            return Err(FPGrowthError::InvalidColumnName("itemsCol"));
        }
        Ok(())
    }

    /// Fits local FP-Growth over transactions. Repeated items in a transaction
    /// count once, and empty transactions remain in the support denominator.
    pub fn fit<T>(&self, transactions: &[Vec<T>]) -> Result<FPGrowthModel<T>, FPGrowthError>
    where
        T: Clone + Eq + Hash + Ord,
    {
        if self.items_col.is_empty() {
            return Err(FPGrowthError::InvalidColumnName("itemsCol"));
        }
        if self.prediction_col.is_empty() {
            return Err(FPGrowthError::InvalidColumnName("predictionCol"));
        }
        let transaction_count = transactions.len();
        let min_count = ((self.min_support * transaction_count as f64).ceil() as u64).max(1);
        let mut singleton_counts = HashMap::<T, u64>::new();
        let normalized: Vec<Vec<T>> = transactions
            .iter()
            .map(|transaction| {
                let set: HashSet<&T> = transaction.iter().collect();
                let mut unique: Vec<T> = set.into_iter().map(Clone::clone).collect();
                unique.sort();
                for item in &unique {
                    *singleton_counts.entry(item.clone()).or_default() += 1;
                }
                unique
            })
            .collect();

        let frequent: HashMap<T, u64> = singleton_counts
            .into_iter()
            .filter(|(_, count)| *count >= min_count)
            .collect();
        let mut order: Vec<(T, u64)> = frequent
            .iter()
            .map(|(item, count)| (item.clone(), *count))
            .collect();
        order.sort_by(|(left_item, left_count), (right_item, right_count)| {
            right_count
                .cmp(left_count)
                .then_with(|| left_item.cmp(right_item))
        });
        let rank: HashMap<T, usize> = order
            .iter()
            .enumerate()
            .map(|(index, (item, _))| (item.clone(), index))
            .collect();
        let weighted_paths: Vec<(Vec<T>, u64)> = normalized
            .iter()
            .filter_map(|transaction| {
                let mut path: Vec<T> = transaction
                    .iter()
                    .filter(|item| frequent.contains_key(*item))
                    .cloned()
                    .collect();
                path.sort_by_key(|item| rank[item]);
                (!path.is_empty()).then_some((path, 1))
            })
            .collect();
        let tree = FpTree::from_weighted_paths(weighted_paths, min_count);
        let mut found = Vec::<(Vec<T>, u64)>::new();
        if let Some(tree) = tree {
            tree.mine(
                &mut Vec::new(),
                min_count,
                self.max_itemset_size,
                &mut found,
            )?;
        }

        let mut support_counts = HashMap::<Vec<T>, u64>::new();
        for (mut items, count) in found {
            items.sort();
            support_counts.insert(items, count);
        }
        let mut itemsets: Vec<FrequentItemset<T>> = support_counts
            .into_iter()
            .map(|(items, frequency)| FrequentItemset {
                items,
                frequency,
                support: if transaction_count == 0 {
                    0.0
                } else {
                    frequency as f64 / transaction_count as f64
                },
            })
            .collect();
        itemsets.sort_by(|left, right| {
            left.items
                .len()
                .cmp(&right.items.len())
                .then_with(|| left.items.cmp(&right.items))
        });
        let rules = generate_rules(&itemsets, self.min_confidence);
        Ok(FPGrowthModel {
            uid: crate::string_indexer::generate_ml_uid("FPGrowth"),
            min_confidence: self.min_confidence,
            itemsets,
            rules,
            transaction_count,
            items_col: self.items_col.clone(),
            prediction_col: self.prediction_col.clone(),
        })
    }
}

impl<T> FPGrowthModel<T> {
    pub fn model_uid(&self) -> &str {
        &self.uid
    }

    pub fn min_confidence(&self) -> f64 {
        self.min_confidence
    }

    pub fn freq_itemsets(&self) -> &[FrequentItemset<T>] {
        &self.itemsets
    }

    pub fn association_rules(&self) -> &[AssociationRule<T>] {
        &self.rules
    }

    pub fn transaction_count(&self) -> usize {
        self.transaction_count
    }

    pub fn items_col(&self) -> &str {
        &self.items_col
    }

    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }
}

impl<T> FPGrowthModel<T>
where
    T: Clone + Eq + Hash + Ord,
{
    /// Rebuild a model from persisted `(items, freq)` rows; rules are
    /// regenerated as Spark does on load.
    pub fn from_itemsets(
        uid: String,
        itemsets: Vec<(Vec<T>, u64)>,
        transaction_count: usize,
        min_confidence: f64,
        items_col: String,
        prediction_col: String,
    ) -> Self {
        let itemsets: Vec<FrequentItemset<T>> = itemsets
            .into_iter()
            .map(|(items, frequency)| FrequentItemset {
                items,
                frequency,
                support: if transaction_count > 0 {
                    frequency as f64 / transaction_count as f64
                } else {
                    0.0
                },
            })
            .collect();
        let rules = generate_rules(&itemsets, min_confidence);
        Self {
            uid,
            min_confidence,
            itemsets,
            rules,
            transaction_count,
            items_col,
            prediction_col,
        }
    }

    /// Predicts novel items from every rule whose premise is contained in a
    /// transaction. Predictions are unique and sorted for deterministic output.
    pub fn transform(&self, transactions: &[Vec<T>]) -> Vec<Vec<T>> {
        transactions
            .iter()
            .map(|transaction| {
                let present: HashSet<T> = transaction.iter().cloned().collect();
                let mut predictions = HashSet::<T>::new();
                for rule in &self.rules {
                    if rule.premise.iter().all(|item| present.contains(item)) {
                        for item in &rule.consequent {
                            if !present.contains(item) {
                                predictions.insert(item.clone());
                            }
                        }
                    }
                }
                let mut predictions: Vec<T> = predictions.into_iter().collect();
                predictions.sort();
                predictions
            })
            .collect()
    }
}

#[derive(Debug)]
struct FpNode<T> {
    item: Option<T>,
    count: u64,
    parent: Option<usize>,
    children: HashMap<T, usize>,
}

#[derive(Debug)]
struct FpTree<T> {
    nodes: Vec<FpNode<T>>,
    occurrences: HashMap<T, Vec<usize>>,
    supports: HashMap<T, u64>,
    order: HashMap<T, usize>,
}

impl<T> FpTree<T>
where
    T: Clone + Eq + Hash + Ord,
{
    fn from_weighted_paths(paths: Vec<(Vec<T>, u64)>, min_count: u64) -> Option<Self> {
        let mut supports = HashMap::<T, u64>::new();
        for (path, count) in &paths {
            for item in path {
                *supports.entry(item.clone()).or_default() += count;
            }
        }
        supports.retain(|_, count| *count >= min_count);
        if supports.is_empty() {
            return None;
        }
        let mut sorted: Vec<(T, u64)> = supports
            .iter()
            .map(|(item, count)| (item.clone(), *count))
            .collect();
        sorted.sort_by(|(left_item, left_count), (right_item, right_count)| {
            right_count
                .cmp(left_count)
                .then_with(|| left_item.cmp(right_item))
        });
        let order: HashMap<T, usize> = sorted
            .iter()
            .enumerate()
            .map(|(index, (item, _))| (item.clone(), index))
            .collect();
        let mut tree = Self {
            nodes: vec![FpNode {
                item: None,
                count: 0,
                parent: None,
                children: HashMap::new(),
            }],
            occurrences: HashMap::new(),
            supports,
            order,
        };
        for (mut path, count) in paths {
            path.retain(|item| tree.supports.contains_key(item));
            path.sort_by_key(|item| tree.order[item]);
            tree.insert_path(&path, count);
        }
        Some(tree)
    }

    fn insert_path(&mut self, path: &[T], count: u64) {
        let mut parent = 0;
        for item in path {
            let child = if let Some(&child) = self.nodes[parent].children.get(item) {
                self.nodes[child].count += count;
                child
            } else {
                let child = self.nodes.len();
                self.nodes.push(FpNode {
                    item: Some(item.clone()),
                    count,
                    parent: Some(parent),
                    children: HashMap::new(),
                });
                self.nodes[parent].children.insert(item.clone(), child);
                self.occurrences
                    .entry(item.clone())
                    .or_default()
                    .push(child);
                child
            };
            parent = child;
        }
    }

    fn mine(
        &self,
        suffix: &mut Vec<T>,
        min_count: u64,
        max_size: Option<usize>,
        output: &mut Vec<(Vec<T>, u64)>,
    ) -> Result<(), FPGrowthError> {
        let mut items: Vec<(T, u64)> = self
            .supports
            .iter()
            .map(|(item, count)| (item.clone(), *count))
            .collect();
        // Grow from least frequent items, the standard FP-growth traversal.
        items.sort_by(|(left_item, left_count), (right_item, right_count)| {
            left_count
                .cmp(right_count)
                .then_with(|| left_item.cmp(right_item))
        });
        for (item, frequency) in items {
            if suffix.contains(&item) {
                continue;
            }
            if max_size.is_some_and(|limit| suffix.len() >= limit) {
                continue;
            }
            suffix.push(item.clone());
            output.push((suffix.clone(), frequency));
            let conditional = self.conditional_pattern_base(&item);
            if !conditional.is_empty() {
                if let Some(tree) = Self::from_weighted_paths(conditional, min_count) {
                    tree.mine(suffix, min_count, max_size, output)?;
                }
            }
            suffix.pop();
        }
        Ok(())
    }

    fn conditional_pattern_base(&self, item: &T) -> Vec<(Vec<T>, u64)> {
        let mut paths = Vec::new();
        if let Some(nodes) = self.occurrences.get(item) {
            for &node in nodes {
                let mut path = Vec::new();
                let mut parent = self.nodes[node].parent;
                while let Some(index) = parent {
                    if let Some(value) = &self.nodes[index].item {
                        path.push(value.clone());
                    }
                    parent = self.nodes[index].parent;
                }
                if !path.is_empty() {
                    path.reverse();
                    paths.push((path, self.nodes[node].count));
                }
            }
        }
        paths
    }
}

fn generate_rules<T>(
    itemsets: &[FrequentItemset<T>],
    min_confidence: f64,
) -> Vec<AssociationRule<T>>
where
    T: Clone + Eq + Hash + Ord,
{
    let support: HashMap<Vec<T>, (u64, f64)> = itemsets
        .iter()
        .map(|itemset| (itemset.items.clone(), (itemset.frequency, itemset.support)))
        .collect();
    let mut rules = Vec::new();
    for itemset in itemsets.iter().filter(|itemset| itemset.items.len() > 1) {
        let mut consequent = Vec::new();
        generate_consequents(
            &itemset.items,
            0,
            &mut consequent,
            itemset.frequency,
            min_confidence,
            &support,
            &mut rules,
        );
    }
    rules.sort_by(|left, right| {
        left.premise
            .cmp(&right.premise)
            .then_with(|| left.consequent.cmp(&right.consequent))
    });
    rules
}

#[allow(clippy::too_many_arguments)]
fn generate_consequents<T>(
    items: &[T],
    start: usize,
    current: &mut Vec<T>,
    union_frequency: u64,
    min_confidence: f64,
    support: &HashMap<Vec<T>, (u64, f64)>,
    rules: &mut Vec<AssociationRule<T>>,
) where
    T: Clone + Eq + Hash + Ord,
{
    for index in start..items.len() {
        current.push(items[index].clone());
        if current.len() < items.len() {
            let mut premise: Vec<T> = items
                .iter()
                .filter(|item| !current.contains(item))
                .cloned()
                .collect();
            premise.sort();
            let mut key = premise.clone();
            key.sort();
            if let Some(&(premise_frequency, _premise_support)) = support.get(&key) {
                let confidence = union_frequency as f64 / premise_frequency as f64;
                if confidence >= min_confidence {
                    let mut consequent = current.clone();
                    consequent.sort();
                    let consequent_support = support
                        .get(&consequent)
                        .map(|(_, value)| *value)
                        .unwrap_or(0.0);
                    let lift = if consequent_support == 0.0 {
                        f64::INFINITY
                    } else {
                        confidence / consequent_support
                    };
                    let conviction = if confidence >= 1.0 {
                        None
                    } else {
                        Some((1.0 - consequent_support) / (1.0 - confidence))
                    };
                    rules.push(AssociationRule {
                        premise,
                        consequent,
                        confidence,
                        lift,
                        conviction,
                    });
                    // Confidence cannot increase as the consequent is extended:
                    // its complementary premise can only have equal/higher support.
                    generate_consequents(
                        items,
                        index + 1,
                        current,
                        union_frequency,
                        min_confidence,
                        support,
                        rules,
                    );
                }
            }
        }
        current.pop();
    }
}

impl FPGrowthModel<i64> {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `FPGrowthModel` layout: `(items, freq)`
    /// rows plus a top-level `numTrainingRecords` metadata field.
    /// Association rules are not persisted by Spark; they are
    /// regenerated on load from the itemsets.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), FPGrowthError> {
        let itemsets: Vec<(Vec<i64>, u64)> = self
            .itemsets
            .iter()
            .map(|itemset| (itemset.items.clone(), itemset.frequency))
            .collect();
        write_fpgrowth_itemsets(
            path.as_ref(),
            &self.uid,
            &self.items_col,
            &self.prediction_col,
            self.min_confidence,
            self.transaction_count,
            &itemsets,
        )
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, FPGrowthError> {
        let loaded = read_fpgrowth_itemsets(path.as_ref())?;
        let itemsets: Vec<FrequentItemset<i64>> = loaded
            .itemsets
            .iter()
            .map(|(items, frequency)| FrequentItemset {
                items: items.clone(),
                frequency: *frequency,
                support: if loaded.transaction_count > 0 {
                    *frequency as f64 / loaded.transaction_count as f64
                } else {
                    0.0
                },
            })
            .collect();
        let rules = generate_rules(&itemsets, loaded.min_confidence);
        Ok(Self {
            uid: loaded.uid,
            min_confidence: loaded.min_confidence,
            itemsets,
            rules,
            transaction_count: loaded.transaction_count,
            items_col: target_items_col(&loaded.items_col),
            prediction_col: loaded.prediction_col,
        })
    }
}

impl FPGrowthModel<i32> {
    pub fn uid(&self) -> &str {
        &self.uid
    }

    /// Write in Spark 4.3.0's `FPGrowthModel` layout (see i64 impl).
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), FPGrowthError> {
        let itemsets: Vec<(Vec<i64>, u64)> = self
            .itemsets
            .iter()
            .map(|itemset| {
                (
                    itemset.items.iter().map(|item| *item as i64).collect(),
                    itemset.frequency,
                )
            })
            .collect();
        write_fpgrowth_itemsets(
            path.as_ref(),
            &self.uid,
            &self.items_col,
            &self.prediction_col,
            self.min_confidence,
            self.transaction_count,
            &itemsets,
        )
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above).
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, FPGrowthError> {
        let loaded = read_fpgrowth_itemsets(path.as_ref())?;
        let itemsets: Vec<FrequentItemset<i32>> = loaded
            .itemsets
            .iter()
            .map(|(items, frequency)| FrequentItemset {
                items: items.iter().map(|item| *item as i32).collect(),
                frequency: *frequency,
                support: if loaded.transaction_count > 0 {
                    *frequency as f64 / loaded.transaction_count as f64
                } else {
                    0.0
                },
            })
            .collect();
        let rules = generate_rules(&itemsets, loaded.min_confidence);
        Ok(Self {
            uid: loaded.uid,
            min_confidence: loaded.min_confidence,
            itemsets,
            rules,
            transaction_count: loaded.transaction_count,
            items_col: target_items_col(&loaded.items_col),
            prediction_col: loaded.prediction_col,
        })
    }
}

fn target_items_col(items_col: &str) -> String {
    items_col.to_string()
}

struct LoadedFpgrowth {
    uid: String,
    itemsets: Vec<(Vec<i64>, u64)>,
    transaction_count: usize,
    items_col: String,
    prediction_col: String,
    min_confidence: f64,
}

fn write_fpgrowth_itemsets(
    root: &std::path::Path,
    uid: &str,
    items_col: &str,
    prediction_col: &str,
    min_confidence: f64,
    transaction_count: usize,
    itemsets: &[(Vec<i64>, u64)],
) -> Result<(), FPGrowthError> {
    use arrow::array::{ArrayRef, Int64Array, ListArray};
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    let mut flat: Vec<i64> = Vec::new();
    let mut offsets: Vec<i32> = vec![0];
    let mut freqs: Vec<i64> = Vec::with_capacity(itemsets.len());
    for (items, frequency) in itemsets {
        flat.extend_from_slice(items);
        offsets.push(flat.len() as i32);
        freqs.push(*frequency as i64);
    }
    let items_list = ListArray::new(
        Arc::new(Field::new("element", DataType::Int64, true)),
        OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, itemsets.len() + 1)),
        Arc::new(Int64Array::from(flat)) as ArrayRef,
        None,
    );
    write_fpgrowth_model(
        root,
        uid,
        items_col,
        prediction_col,
        min_confidence,
        transaction_count,
        &items_list,
        freqs,
    )
}

/// Write an `FPGrowthModel` in Spark 4.3.0's layout from typed rows:
/// `items` (a list column of any Spark-supported element type) and `freq`.
#[allow(clippy::too_many_arguments)]
pub fn write_fpgrowth_model(
    root: &std::path::Path,
    uid: &str,
    items_col: &str,
    prediction_col: &str,
    min_confidence: f64,
    transaction_count: usize,
    items_list: &arrow::array::ListArray,
    freqs: Vec<i64>,
) -> Result<(), FPGrowthError> {
    use arrow::array::{Array, ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;
    let element_type = match items_list.value_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Int64 => "long",
        DataType::Int32 => "integer",
        DataType::Int16 => "short",
        DataType::Int8 => "byte",
        DataType::Float64 => "double",
        DataType::Float32 => "float",
        DataType::Boolean => "boolean",
        other => {
            return Err(FPGrowthError::Persistence(format!(
                "FPGrowthModel items of type {other} cannot be saved"
            )))
        }
    };

    let mut param_map = serde_json::Map::new();
    param_map.insert(
        "itemsCol".to_string(),
        serde_json::Value::String(items_col.to_string()),
    );
    if min_confidence != 0.8 {
        param_map.insert(
            "minConfidence".to_string(),
            serde_json::json!(min_confidence),
        );
    }
    param_map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String(prediction_col.to_string()),
    );
    let mut default_map = serde_json::Map::new();
    default_map.insert(
        "itemsCol".to_string(),
        serde_json::Value::String("items".to_string()),
    );
    default_map.insert("minConfidence".to_string(), serde_json::json!(0.8_f64));
    default_map.insert("minSupport".to_string(), serde_json::json!(0.3_f64));
    default_map.insert(
        "predictionCol".to_string(),
        serde_json::Value::String("prediction".to_string()),
    );
    let mut extra = serde_json::Map::new();
    extra.insert(
        "numTrainingRecords".to_string(),
        serde_json::json!(transaction_count as i64),
    );
    crate::spark_ml_write_metadata_with_extra(
        root,
        "org.apache.spark.ml.fpm.FPGrowthModel",
        uid,
        param_map,
        default_map,
        Some(extra),
    )
    .map_err(FPGrowthError::Persistence)?;

    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| FPGrowthError::Persistence(format!("create data dir: {e}")))?;
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "items", "type": {"type": "array", "elementType": element_type, "containsNull": true}, "nullable": false, "metadata": {}},
            {"name": "freq", "type": "long", "nullable": false, "metadata": {}}
        ]
    });
    let mut schema_metadata = std::collections::HashMap::new();
    schema_metadata.insert("org.apache.spark.version".to_string(), "4.3.0".to_string());
    schema_metadata.insert(
        "org.apache.spark.sql.parquet.row.metadata".to_string(),
        row_metadata.to_string(),
    );
    let schema = Schema::new_with_metadata(
        vec![
            Field::new(
                "items",
                DataType::List(Arc::new(Field::new("element", items_list.value_type(), true))),
                false,
            ),
            Field::new("freq", DataType::Int64, false),
        ],
        schema_metadata,
    );
    let items_list = arrow::array::ListArray::new(
        Arc::new(Field::new("element", items_list.value_type(), true)),
        items_list.offsets().clone(),
        Arc::clone(items_list.values()),
        None,
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(items_list) as ArrayRef,
            Arc::new(Int64Array::from(freqs)) as ArrayRef,
        ],
    )
    .map_err(|e| FPGrowthError::Persistence(format!("build data batch: {e}")))?;
    let data_path = data_dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| FPGrowthError::Persistence(format!("create data file: {e}")))?;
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
        .map_err(|e| FPGrowthError::Persistence(format!("create parquet writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| FPGrowthError::Persistence(format!("write parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| FPGrowthError::Persistence(format!("close parquet writer: {e}")))?;
    std::fs::write(data_dir.join("_SUCCESS"), [])
        .map_err(|e| FPGrowthError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

fn read_fpgrowth_itemsets(root: &std::path::Path) -> Result<LoadedFpgrowth, FPGrowthError> {
    use arrow::array::{Array, Int64Array, ListArray};

    let (uid, params, raw) =
        crate::spark_ml_read_metadata_value(root, "org.apache.spark.ml.fpm.FPGrowthModel")
            .map_err(FPGrowthError::Persistence)?;
    let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
    let data_dir = root.join("data");
    let mut data_files: Vec<_> = std::fs::read_dir(&data_dir)
        .map_err(|e| FPGrowthError::Persistence(format!("read data dir: {e}")))?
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
    let mut itemsets: Vec<(Vec<i64>, u64)> = Vec::new();
    for data_path in &data_files {
        let file = std::fs::File::open(data_path)
            .map_err(|e| FPGrowthError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| FPGrowthError::Persistence(format!("open parquet: {e}")))?;
        for batch in reader
            .build()
            .map_err(|e| FPGrowthError::Persistence(format!("build parquet reader: {e}")))?
        {
            let batch =
                batch.map_err(|e| FPGrowthError::Persistence(format!("read parquet: {e}")))?;
            let items_index = batch
                .schema()
                .index_of("items")
                .map_err(|e| FPGrowthError::Persistence(format!("missing items column: {e}")))?;
            let items_list = batch
                .column(items_index)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| FPGrowthError::Persistence("items is not a list".to_string()))?;
            let freq_index = batch
                .schema()
                .index_of("freq")
                .map_err(|e| FPGrowthError::Persistence(format!("missing freq column: {e}")))?;
            let freqs = batch
                .column(freq_index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| FPGrowthError::Persistence("freq is not Int64".to_string()))?;
            for row in 0..batch.num_rows() {
                let values = items_list.value(row);
                let items: Vec<i64> = values
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        FPGrowthError::Persistence("items entries are not Int64".to_string())
                    })?
                    .values()
                    .to_vec();
                itemsets.push((items, freqs.value(row).max(0) as u64));
            }
        }
    }
    Ok(LoadedFpgrowth {
        uid: if uid.is_empty() {
            crate::string_indexer::generate_ml_uid("FPGrowth")
        } else {
            uid
        },
        itemsets,
        transaction_count: raw
            .get("numTrainingRecords")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .unwrap_or(0),
        items_col: text("itemsCol").unwrap_or_else(|| "items".to_string()),
        prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
        min_confidence: params
            .get("minConfidence")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.8),
    })
}

/// A persisted `FPGrowthModel` with its items kept as typed list rows.
pub struct FpGrowthPersisted {
    pub uid: String,
    pub items: Vec<arrow::array::ArrayRef>,
    pub freqs: Vec<u64>,
    pub transaction_count: usize,
    pub items_col: String,
    pub prediction_col: String,
    pub min_confidence: f64,
}

/// Read a Spark 4.3.0 `FPGrowthModel` directory with items of any type.
pub fn read_fpgrowth_model(root: &std::path::Path) -> Result<FpGrowthPersisted, FPGrowthError> {
    use arrow::array::{Array, Int64Array, ListArray};
    let (uid, params, raw) =
        crate::spark_ml_read_metadata_value(root, "org.apache.spark.ml.fpm.FPGrowthModel")
            .map_err(FPGrowthError::Persistence)?;
    let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
    let mut data_files: Vec<_> = std::fs::read_dir(root.join("data"))
        .map_err(|e| FPGrowthError::Persistence(format!("read data dir: {e}")))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "parquet")
                && path.file_name().is_some_and(|name| name.to_string_lossy().starts_with("part-"))
        })
        .collect();
    data_files.sort();
    let (mut items, mut freqs) = (Vec::new(), Vec::new());
    for data_path in &data_files {
        let file = std::fs::File::open(data_path)
            .map_err(|e| FPGrowthError::Persistence(format!("open data file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .and_then(|b| b.build())
            .map_err(|e| FPGrowthError::Persistence(format!("open parquet: {e}")))?;
        for batch in reader {
            let batch = batch.map_err(|e| FPGrowthError::Persistence(format!("read parquet: {e}")))?;
            let column = |name: &str| {
                batch
                    .schema()
                    .index_of(name)
                    .map(|i| batch.column(i).clone())
                    .map_err(|e| FPGrowthError::Persistence(format!("missing {name} column: {e}")))
            };
            let list = column("items")?;
            let list = list
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| FPGrowthError::Persistence("items is not a list".to_string()))?;
            let freq = column("freq")?;
            let freq = freq
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| FPGrowthError::Persistence("freq is not Int64".to_string()))?;
            for row in 0..batch.num_rows() {
                items.push(list.value(row));
                freqs.push(freq.value(row).max(0) as u64);
            }
        }
    }
    Ok(FpGrowthPersisted {
        uid,
        items,
        freqs,
        transaction_count: raw
            .get("numTrainingRecords")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .unwrap_or(0),
        items_col: text("itemsCol").unwrap_or_else(|| "items".to_string()),
        prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
        min_confidence: params.get("minConfidence").and_then(|v| v.as_f64()).unwrap_or(0.8),
    })
}
