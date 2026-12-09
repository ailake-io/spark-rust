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
        let seen = &self.seen_items[&user];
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
