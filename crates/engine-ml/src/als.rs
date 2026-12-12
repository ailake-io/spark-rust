//! Local Alternating Least Squares recommender.
//!
//! This is a single-process Rust core. Explicit feedback follows ALS-WR
//! regularization; implicit feedback follows
//! Spark's confidence-weighted normal equations with the global Gramian term.
//! Spark's blocked RDD updates, nonnegative solver, DataFrame validation,
//! storage levels, and model persistence are not implemented here. To bound
//! local work, rank is capped at 128 and stored factor values at 32 million
//! f64 cells.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

const MAX_LOCAL_RANK: usize = 128;
const MAX_LOCAL_FACTOR_CELLS: usize = 32_000_000;

/// One user/item/rating observation. In implicit mode, positive ratings
/// indicate preference and absolute rating magnitude controls confidence.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rating {
    pub user: i32,
    pub item: i32,
    pub rating: f64,
}

impl Rating {
    pub fn new(user: i32, item: i32, rating: f64) -> Self {
        Self { user, item, rating }
    }
}

/// A scored item returned by a local recommendation query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Recommendation {
    pub item: i32,
    pub rating: f64,
}

/// Local explicit-feedback ALS configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct ALS {
    rank: usize,
    max_iter: usize,
    reg_param: f64,
    alpha: f64,
    seed: u64,
    implicit_prefs: bool,
    nonnegative: bool,
}

/// Trained local ALS factors and observed interactions.
#[derive(Clone, Debug, PartialEq)]
pub struct ALSModel {
    uid: String,
    user_col: String,
    item_col: String,
    prediction_col: String,
    rank: usize,
    user_factors: BTreeMap<i32, Vec<f64>>,
    item_factors: BTreeMap<i32, Vec<f64>>,
    seen_items: BTreeMap<i32, BTreeSet<i32>>,
}

/// Errors from ALS configuration, fitting, or model queries.
#[derive(Clone, Debug, PartialEq)]
pub enum ALSError {
    InvalidParameter { name: &'static str, value: String },
    EmptyRatings,
    NonFiniteRating { index: usize, rating: f64 },
    Persistence(String),
    ModelTooLarge { entities: usize, rank: usize },
    LocalRankLimit { requested: usize, maximum: usize },
    NonnegativeUnsupported,
    UnknownUser(i32),
    UnknownItem(i32),
    NumericalFailure { entity: i32 },
}

impl fmt::Display for ALSError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidParameter { name, value } => {
                write!(f, "ALS {name} is invalid: {value}")
            }
            Self::EmptyRatings => write!(f, "ALS requires at least one rating"),
            Self::NonFiniteRating { index, rating } => {
                write!(f, "ALS rating at row {index} is not finite: {rating}")
            }
            Self::ModelTooLarge { entities, rank } => write!(
                f,
                "ALS local factor model has {entities} entities at rank {rank}, exceeding the memory limit"
            ),
            Self::LocalRankLimit { requested, maximum } => write!(
                f,
                "ALS local rank {requested} exceeds the compute limit {maximum}"
            ),
            Self::NonnegativeUnsupported => {
                write!(f, "local ALS does not yet support nonnegative factors")
            }
            Self::UnknownUser(user) => write!(f, "ALS user {user} was not present in training"),
            Self::UnknownItem(item) => write!(f, "ALS item {item} was not present in training"),
            Self::NumericalFailure { entity } => {
                write!(f, "ALS normal equation for entity {entity} is singular")
            }
            Self::Persistence(detail) => write!(f, "ALS persistence failed: {detail}"),
        }
    }
}

impl std::error::Error for ALSError {}

impl Default for ALS {
    fn default() -> Self {
        Self {
            rank: 10,
            max_iter: 10,
            reg_param: 0.1,
            alpha: 1.0,
            seed: 0,
            implicit_prefs: false,
            nonnegative: false,
        }
    }
}

impl ALS {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_rank(mut self, value: usize) -> Result<Self, ALSError> {
        self.rank = positive("rank", value)?;
        Ok(self)
    }

    pub fn with_max_iter(mut self, value: usize) -> Self {
        self.max_iter = value;
        self
    }

    pub fn with_reg_param(mut self, value: f64) -> Result<Self, ALSError> {
        if !value.is_finite() || value < 0.0 {
            return Err(ALSError::InvalidParameter {
                name: "regParam",
                value: value.to_string(),
            });
        }
        self.reg_param = value;
        Ok(self)
    }

    /// Sets the implicit-feedback confidence multiplier (Spark default `1.0`).
    pub fn with_alpha(mut self, value: f64) -> Result<Self, ALSError> {
        if !value.is_finite() || value < 0.0 {
            return Err(ALSError::InvalidParameter {
                name: "alpha",
                value: value.to_string(),
            });
        }
        self.alpha = value;
        Ok(self)
    }

    pub fn with_seed(mut self, value: u64) -> Self {
        self.seed = value;
        self
    }

    pub fn with_implicit_prefs(mut self, value: bool) -> Self {
        self.implicit_prefs = value;
        self
    }

    pub fn with_nonnegative(mut self, value: bool) -> Self {
        self.nonnegative = value;
        self
    }

    pub fn rank(&self) -> usize {
        self.rank
    }
    pub fn max_iter(&self) -> usize {
        self.max_iter
    }
    pub fn reg_param(&self) -> f64 {
        self.reg_param
    }
    pub fn alpha(&self) -> f64 {
        self.alpha
    }
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Fits a local ALS model using explicit ratings or implicit preferences.
    pub fn fit(&self, ratings: &[Rating]) -> Result<ALSModel, ALSError> {
        if self.nonnegative {
            return Err(ALSError::NonnegativeUnsupported);
        }
        if self.rank > MAX_LOCAL_RANK {
            return Err(ALSError::LocalRankLimit {
                requested: self.rank,
                maximum: MAX_LOCAL_RANK,
            });
        }
        if ratings.is_empty() {
            return Err(ALSError::EmptyRatings);
        }
        for (index, rating) in ratings.iter().enumerate() {
            if !rating.rating.is_finite() {
                return Err(ALSError::NonFiniteRating {
                    index,
                    rating: rating.rating,
                });
            }
        }

        let mut user_ratings = BTreeMap::<i32, Vec<(i32, f64)>>::new();
        let mut item_ratings = BTreeMap::<i32, Vec<(i32, f64)>>::new();
        let mut seen_items = BTreeMap::<i32, BTreeSet<i32>>::new();
        for rating in ratings {
            user_ratings
                .entry(rating.user)
                .or_default()
                .push((rating.item, rating.rating));
            item_ratings
                .entry(rating.item)
                .or_default()
                .push((rating.user, rating.rating));
            seen_items
                .entry(rating.user)
                .or_default()
                .insert(rating.item);
        }

        let entity_count =
            user_ratings
                .len()
                .checked_add(item_ratings.len())
                .ok_or(ALSError::ModelTooLarge {
                    entities: usize::MAX,
                    rank: self.rank,
                })?;
        let factor_cells = entity_count
            .checked_mul(self.rank)
            .ok_or(ALSError::ModelTooLarge {
                entities: entity_count,
                rank: self.rank,
            })?;
        // A local model is capped at roughly 256 MiB for its f64 factors.
        if factor_cells > MAX_LOCAL_FACTOR_CELLS {
            return Err(ALSError::ModelTooLarge {
                entities: entity_count,
                rank: self.rank,
            });
        }

        let mut random = SplitMix64::new(self.seed);
        let scale = 1.0 / (self.rank as f64).sqrt();
        let mut user_factors = user_ratings
            .keys()
            .map(|&user| (user, random_vector(self.rank, scale, &mut random)))
            .collect::<BTreeMap<_, _>>();
        let mut item_factors = item_ratings
            .keys()
            .map(|&item| (item, random_vector(self.rank, scale, &mut random)))
            .collect::<BTreeMap<_, _>>();

        for _ in 0..self.max_iter {
            if self.implicit_prefs {
                user_factors = update_factors_implicit(
                    &user_ratings,
                    &item_factors,
                    self.rank,
                    self.reg_param,
                    self.alpha,
                )?;
                item_factors = update_factors_implicit(
                    &item_ratings,
                    &user_factors,
                    self.rank,
                    self.reg_param,
                    self.alpha,
                )?;
            } else {
                user_factors =
                    update_factors(&user_ratings, &item_factors, self.rank, self.reg_param)?;
                item_factors =
                    update_factors(&item_ratings, &user_factors, self.rank, self.reg_param)?;
            }
        }

        Ok(ALSModel {
            uid: crate::string_indexer::generate_ml_uid("ALS"),
            user_col: "user".to_string(),
            item_col: "item".to_string(),
            prediction_col: "prediction".to_string(),
            rank: self.rank,
            user_factors,
            item_factors,
            seen_items,
        })
    }
}

impl ALSModel {
    pub fn rank(&self) -> usize {
        self.rank
    }
    pub fn user_factors(&self) -> &BTreeMap<i32, Vec<f64>> {
        &self.user_factors
    }
    pub fn item_factors(&self) -> &BTreeMap<i32, Vec<f64>> {
        &self.item_factors
    }

    pub fn uid(&self) -> &str {
        &self.uid
    }

    pub fn user_col(&self) -> &str {
        &self.user_col
    }

    pub fn item_col(&self) -> &str {
        &self.item_col
    }

    pub fn prediction_col(&self) -> &str {
        &self.prediction_col
    }

    pub fn with_columns(
        mut self,
        user_col: impl Into<String>,
        item_col: impl Into<String>,
        prediction_col: impl Into<String>,
    ) -> Self {
        self.user_col = user_col.into();
        self.item_col = item_col.into();
        self.prediction_col = prediction_col.into();
        self
    }

    /// Write in Spark 4.3.0's `ALSModel` layout: ML metadata (with a
    /// top-level `rank` field) plus `userFactors`/`itemFactors`
    /// parquet datasets of `(id int, features array<float>)` rows.
    pub fn save(&self, path: impl AsRef<std::path::Path>) -> Result<(), ALSError> {
        let root = path.as_ref();
        let mut param_map = serde_json::Map::new();
        param_map.insert("blockSize".to_string(), serde_json::json!(4096_i64));
        param_map.insert(
            "itemCol".to_string(),
            serde_json::Value::String(self.item_col.clone()),
        );
        param_map.insert(
            "userCol".to_string(),
            serde_json::Value::String(self.user_col.clone()),
        );
        let mut default_map = serde_json::Map::new();
        default_map.insert("blockSize".to_string(), serde_json::json!(4096_i64));
        default_map.insert(
            "coldStartStrategy".to_string(),
            serde_json::Value::String("nan".to_string()),
        );
        default_map.insert(
            "itemCol".to_string(),
            serde_json::Value::String("item".to_string()),
        );
        default_map.insert(
            "predictionCol".to_string(),
            serde_json::Value::String(self.prediction_col.clone()),
        );
        default_map.insert(
            "userCol".to_string(),
            serde_json::Value::String("user".to_string()),
        );
        let mut extra = serde_json::Map::new();
        extra.insert("rank".to_string(), serde_json::json!(self.rank as i64));
        crate::spark_ml_write_metadata_with_extra(
            root,
            "org.apache.spark.ml.recommendation.ALSModel",
            &self.uid,
            param_map,
            default_map,
            Some(extra),
        )
        .map_err(ALSError::Persistence)?;
        write_als_factors(&root.join("userFactors"), &self.user_factors)?;
        write_als_factors(&root.join("itemFactors"), &self.item_factors)?;
        Ok(())
    }

    /// Load a model written by Spark 4.3.0 (or by `save` above). Seen
    /// items are not persisted by Spark and load as empty.
    pub fn load(path: impl AsRef<std::path::Path>) -> Result<Self, ALSError> {
        let root = path.as_ref();
        let (uid, params, raw) = crate::spark_ml_read_metadata_value(
            root,
            "org.apache.spark.ml.recommendation.ALSModel",
        )
        .map_err(ALSError::Persistence)?;
        let text = |key: &str| params.get(key).and_then(|v| v.as_str()).map(str::to_owned);
        let user_factors = read_als_factors(&root.join("userFactors"))?;
        let item_factors = read_als_factors(&root.join("itemFactors"))?;
        let rank = raw
            .get("rank")
            .and_then(|v| v.as_i64())
            .map(|v| v.max(0) as usize)
            .unwrap_or_else(|| {
                user_factors
                    .values()
                    .next()
                    .map(|factors| factors.len())
                    .unwrap_or(0)
            });
        Ok(Self {
            uid: if uid.is_empty() {
                crate::string_indexer::generate_ml_uid("ALS")
            } else {
                uid
            },
            user_col: text("userCol").unwrap_or_else(|| "user".to_string()),
            item_col: text("itemCol").unwrap_or_else(|| "item".to_string()),
            prediction_col: text("predictionCol").unwrap_or_else(|| "prediction".to_string()),
            rank,
            user_factors,
            item_factors,
            seen_items: BTreeMap::new(),
        })
    }

    /// Predicts a rating, returning NaN for a cold-start user or item as Spark
    /// does with its default `coldStartStrategy = "nan"`.
    pub fn predict(&self, user: i32, item: i32) -> f64 {
        match (self.user_factors.get(&user), self.item_factors.get(&item)) {
            (Some(user), Some(item)) => dot(user, item),
            _ => f64::NAN,
        }
    }

    pub fn predict_checked(&self, user: i32, item: i32) -> Result<f64, ALSError> {
        let user_factor = self
            .user_factors
            .get(&user)
            .ok_or(ALSError::UnknownUser(user))?;
        let item_factor = self
            .item_factors
            .get(&item)
            .ok_or(ALSError::UnknownItem(item))?;
        Ok(dot(user_factor, item_factor))
    }

    /// Returns the highest-scoring unseen items for a trained user. Ties are
    /// resolved by ascending item id for deterministic local output.
    pub fn recommend_for_user(
        &self,
        user: i32,
        count: usize,
    ) -> Result<Vec<Recommendation>, ALSError> {
        let user_factor = self
            .user_factors
            .get(&user)
            .ok_or(ALSError::UnknownUser(user))?;
        let empty_seen = BTreeSet::new();
        let seen = self.seen_items.get(&user).unwrap_or(&empty_seen);
        let mut recommendations: Vec<_> = self
            .item_factors
            .iter()
            .filter(|(item, _)| !seen.contains(item))
            .map(|(&item, factor)| Recommendation {
                item,
                rating: dot(user_factor, factor),
            })
            .collect();
        recommendations.sort_by(|left, right| {
            right
                .rating
                .total_cmp(&left.rating)
                .then_with(|| left.item.cmp(&right.item))
        });
        recommendations.truncate(count);
        Ok(recommendations)
    }
}

fn update_factors(
    ratings: &BTreeMap<i32, Vec<(i32, f64)>>,
    fixed_factors: &BTreeMap<i32, Vec<f64>>,
    rank: usize,
    reg_param: f64,
) -> Result<BTreeMap<i32, Vec<f64>>, ALSError> {
    let mut factors = BTreeMap::new();
    for (&entity, observations) in ratings {
        let mut normal = vec![0.0; rank * rank];
        let mut target = vec![0.0; rank];
        for &(other, rating) in observations {
            let factor = &fixed_factors[&other];
            for row in 0..rank {
                target[row] += factor[row] * rating;
                for column in 0..rank {
                    normal[row * rank + column] += factor[row] * factor[column];
                }
            }
        }
        let regularization = reg_param * observations.len() as f64;
        for index in 0..rank {
            normal[index * rank + index] += regularization;
        }
        let solution = solve_positive_definite(&normal, &target, rank)
            .ok_or(ALSError::NumericalFailure { entity })?;
        factors.insert(entity, solution);
    }
    Ok(factors)
}

/// Updates entity factors for implicit preferences. Starting with the global
/// Gramian `YᵀY`, each observed rating adds `(c_ui - 1) y_i y_iᵀ` to the normal
/// matrix and `c_ui p_ui y_i` to the target, where `c_ui = 1 + alpha*|r_ui|`
/// and `p_ui` is one iff the rating is positive.
fn update_factors_implicit(
    ratings: &BTreeMap<i32, Vec<(i32, f64)>>,
    fixed_factors: &BTreeMap<i32, Vec<f64>>,
    rank: usize,
    reg_param: f64,
    alpha: f64,
) -> Result<BTreeMap<i32, Vec<f64>>, ALSError> {
    let mut gram = vec![0.0; rank * rank];
    for factor in fixed_factors.values() {
        for row in 0..rank {
            for column in 0..rank {
                gram[row * rank + column] += factor[row] * factor[column];
            }
        }
    }

    let mut factors = BTreeMap::new();
    for (&entity, observations) in ratings {
        let mut normal = gram.clone();
        let mut target = vec![0.0; rank];
        let mut positive_count = 0usize;
        for &(other, rating) in observations {
            let factor = &fixed_factors[&other];
            let confidence_delta = alpha * rating.abs();
            if !confidence_delta.is_finite() {
                return Err(ALSError::NumericalFailure { entity });
            }
            let preference_is_positive = rating > 0.0;
            if preference_is_positive {
                positive_count += 1;
            }
            for row in 0..rank {
                if preference_is_positive {
                    target[row] += (1.0 + confidence_delta) * factor[row];
                }
                for column in 0..rank {
                    normal[row * rank + column] += confidence_delta * factor[row] * factor[column];
                }
            }
        }
        let regularization = reg_param * positive_count as f64;
        for index in 0..rank {
            normal[index * rank + index] += regularization;
        }
        let solution = solve_positive_definite(&normal, &target, rank)
            .ok_or(ALSError::NumericalFailure { entity })?;
        factors.insert(entity, solution);
    }
    Ok(factors)
}

fn solve_positive_definite(matrix: &[f64], rhs: &[f64], size: usize) -> Option<Vec<f64>> {
    let mut lower = vec![0.0; size * size];
    for row in 0..size {
        for column in 0..=row {
            let mut value = matrix[row * size + column];
            for k in 0..column {
                value -= lower[row * size + k] * lower[column * size + k];
            }
            if row == column {
                if !value.is_finite() || value <= 0.0 {
                    return None;
                }
                lower[row * size + column] = value.sqrt();
            } else {
                let divisor = lower[column * size + column];
                if divisor == 0.0 {
                    return None;
                }
                lower[row * size + column] = value / divisor;
            }
        }
    }
    let mut intermediate = vec![0.0; size];
    for row in 0..size {
        let mut value = rhs[row];
        for column in 0..row {
            value -= lower[row * size + column] * intermediate[column];
        }
        intermediate[row] = value / lower[row * size + row];
    }
    let mut solution = vec![0.0; size];
    for row in (0..size).rev() {
        let mut value = intermediate[row];
        for column in row + 1..size {
            value -= lower[column * size + row] * solution[column];
        }
        solution[row] = value / lower[row * size + row];
    }
    solution
        .iter()
        .all(|value| value.is_finite())
        .then_some(solution)
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

fn positive(name: &'static str, value: usize) -> Result<usize, ALSError> {
    if value == 0 {
        Err(ALSError::InvalidParameter {
            name,
            value: value.to_string(),
        })
    } else {
        Ok(value)
    }
}

fn random_vector(size: usize, scale: f64, random: &mut SplitMix64) -> Vec<f64> {
    (0..size)
        .map(|_| (random.next_f64() - 0.5) * scale)
        .collect()
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }
    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1_u64 << 53) as f64
    }
}

fn write_als_factors(
    dir: &std::path::Path,
    factors: &BTreeMap<i32, Vec<f64>>,
) -> Result<(), ALSError> {
    use arrow::array::{ArrayRef, Float32Array, Int32Array, ListArray};
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    std::fs::create_dir_all(dir)
        .map_err(|e| ALSError::Persistence(format!("create factors dir: {e}")))?;
    let row_metadata = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": false, "metadata": {}},
            {"name": "features", "type": {"type": "array", "elementType": "float", "containsNull": false}, "nullable": true, "metadata": {}}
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
            Field::new("id", DataType::Int32, false),
            Field::new(
                "features",
                DataType::List(Arc::new(Field::new("element", DataType::Float32, false))),
                true,
            ),
        ],
        schema_metadata,
    );
    if factors.is_empty() {
        std::fs::write(dir.join("_SUCCESS"), [])
            .map_err(|e| ALSError::Persistence(format!("write _SUCCESS: {e}")))?;
        return Ok(());
    }
    let mut ids: Vec<i32> = Vec::with_capacity(factors.len());
    let mut flat: Vec<f32> = Vec::new();
    let mut offsets: Vec<i32> = vec![0];
    for (id, values) in factors {
        ids.push(*id);
        flat.extend(values.iter().map(|v| *v as f32));
        offsets.push(flat.len() as i32);
    }
    let features = ListArray::new(
        Arc::new(Field::new("element", DataType::Float32, false)),
        OffsetBuffer::new(ScalarBuffer::new(offsets.into(), 0, factors.len() + 1)),
        Arc::new(Float32Array::from(flat)) as ArrayRef,
        None,
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(features) as ArrayRef,
        ],
    )
    .map_err(|e| ALSError::Persistence(format!("build factors batch: {e}")))?;
    let data_path = dir.join("part-00000-00000000-0000-0000-0000-000000000000-c000.parquet");
    let file = std::fs::File::create(&data_path)
        .map_err(|e| ALSError::Persistence(format!("create factors file: {e}")))?;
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
        .map_err(|e| ALSError::Persistence(format!("create factors writer: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| ALSError::Persistence(format!("write factors: {e}")))?;
    writer
        .close()
        .map_err(|e| ALSError::Persistence(format!("close factors writer: {e}")))?;
    std::fs::write(dir.join("_SUCCESS"), [])
        .map_err(|e| ALSError::Persistence(format!("write _SUCCESS: {e}")))?;
    Ok(())
}

fn read_als_factors(dir: &std::path::Path) -> Result<BTreeMap<i32, Vec<f64>>, ALSError> {
    use arrow::array::{Array, Float32Array, Int32Array, ListArray};
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| ALSError::Persistence(format!("read factors dir: {e}")))?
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
    let mut out: BTreeMap<i32, Vec<f64>> = BTreeMap::new();
    for data_path in &files {
        let file = std::fs::File::open(data_path)
            .map_err(|e| ALSError::Persistence(format!("open factors file: {e}")))?;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| ALSError::Persistence(format!("open factors parquet: {e}")))?;
        for batch in reader
            .build()
            .map_err(|e| ALSError::Persistence(format!("build factors reader: {e}")))?
        {
            let batch = batch.map_err(|e| ALSError::Persistence(format!("read factors: {e}")))?;
            let id_index = batch
                .schema()
                .index_of("id")
                .map_err(|e| ALSError::Persistence(format!("missing factors id column: {e}")))?;
            let ids = batch
                .column(id_index)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| ALSError::Persistence("factors id is not Int32".to_string()))?;
            let features_index = batch.schema().index_of("features").map_err(|e| {
                ALSError::Persistence(format!("missing factors features column: {e}"))
            })?;
            let features_list = batch
                .column(features_index)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    ALSError::Persistence("factors features is not a list".to_string())
                })?;
            for row in 0..batch.num_rows() {
                let values_array = features_list.value(row);
                let values: Vec<f64> = values_array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        ALSError::Persistence("factors features are not Float32".to_string())
                    })?
                    .values()
                    .iter()
                    .map(|v| *v as f64)
                    .collect();
                out.insert(ids.value(row), values);
            }
        }
    }
    Ok(out)
}
