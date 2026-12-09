//! Bounded local PrefixSpan frequent sequential pattern mining.
//!
//! This Rust API accepts in-memory sequences of itemsets and returns sequence
//! counts/support. It ports the algorithm's observable parameters, but does
//! not implement Spark's distributed prefix projection, RDD model, DataFrame
//! conversion, or model persistence.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Maximum total input items accepted by one local mining call.
pub const MAX_LOCAL_INPUT_ITEMS: usize = 1_000_000;
/// Maximum recursive positions in one sequence. This bounds stack use for
/// long sequences and very large itemsets before the combinatorial search.
pub const MAX_LOCAL_RECURSIVE_POSITIONS: usize = 512;
/// Maximum distinct patterns held by the local miner.
pub const MAX_LOCAL_FREQUENT_PATTERNS: usize = 250_000;
/// Maximum recursive search steps used to bound combinatorial workloads.
pub const MAX_LOCAL_SEARCH_STEPS: usize = 8_000_000;

/// A sequential pattern returned by [`PrefixSpan`].
#[derive(Clone, Debug, PartialEq)]
pub struct FrequentSequence<T> {
    /// Ordered pattern of itemsets. Items within each itemset are canonicalized
    /// in their `Ord` order, matching Spark's internal sorted representation.
    pub sequence: Vec<Vec<T>>,
    /// Number of input sequences containing this pattern.
    pub frequency: u64,
    /// `frequency / number_of_input_sequences`, or `0.0` for an empty input.
    pub support: f64,
}

/// Model returned by local PrefixSpan mining.
#[derive(Clone, Debug, PartialEq)]
pub struct PrefixSpanModel<T> {
    freq_sequences: Vec<FrequentSequence<T>>,
    sequence_count: usize,
}

impl<T> PrefixSpanModel<T> {
    pub fn freq_sequences(&self) -> &[FrequentSequence<T>] {
        &self.freq_sequences
    }

    pub fn sequence_count(&self) -> usize {
        self.sequence_count
    }
}

/// Configuration and local implementation of Spark's PrefixSpan algorithm.
#[derive(Clone, Debug, PartialEq)]
pub struct PrefixSpan {
    min_support: f64,
    max_pattern_length: usize,
    max_local_proj_db_size: u64,
}

/// Errors from invalid PrefixSpan settings or bounded local workloads.
#[derive(Clone, Debug, PartialEq)]
pub enum PrefixSpanError {
    InvalidMinSupport(f64),
    InvalidMaxPatternLength(usize),
    InvalidMaxLocalProjDbSize(u64),
    LocalInputTooLarge(usize),
    LocalSequenceTooLong(usize),
    LocalSearchLimitExceeded,
    TooManyFrequentPatterns(usize),
}

impl fmt::Display for PrefixSpanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMinSupport(value) => {
                write!(f, "minSupport must be in [0, 1], got {value}")
            }
            Self::InvalidMaxPatternLength(value) => write!(
                f,
                "maxPatternLength must be greater than zero, got {value}"
            ),
            Self::InvalidMaxLocalProjDbSize(value) => write!(
                f,
                "maxLocalProjDBSize must be nonnegative, got {value}"
            ),
            Self::LocalInputTooLarge(value) => write!(
                f,
                "local PrefixSpan input has {value} items; limit is {MAX_LOCAL_INPUT_ITEMS}"
            ),
            Self::LocalSequenceTooLong(value) => write!(
                f,
                "local PrefixSpan sequence has {value} recursive positions; limit is {MAX_LOCAL_RECURSIVE_POSITIONS}"
            ),
            Self::LocalSearchLimitExceeded => write!(
                f,
                "local PrefixSpan search exceeded {MAX_LOCAL_SEARCH_STEPS} steps"
            ),
            Self::TooManyFrequentPatterns(value) => write!(
                f,
                "local PrefixSpan produced more than {value} frequent pattern candidates"
            ),
        }
    }
}

impl std::error::Error for PrefixSpanError {}

impl Default for PrefixSpan {
    fn default() -> Self {
        Self {
            min_support: 0.1,
            max_pattern_length: 10,
            max_local_proj_db_size: 32_000_000,
        }
    }
}

impl PrefixSpan {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_min_support(mut self, value: f64) -> Result<Self, PrefixSpanError> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            return Err(PrefixSpanError::InvalidMinSupport(value));
        }
        self.min_support = value;
        Ok(self)
    }

    pub fn with_max_pattern_length(mut self, value: usize) -> Result<Self, PrefixSpanError> {
        if value == 0 {
            return Err(PrefixSpanError::InvalidMaxPatternLength(value));
        }
        self.max_pattern_length = value;
        Ok(self)
    }

    /// Retains Spark's public parameter. In this local implementation it does
    /// not change results: Spark uses it to choose between local and
    /// distributed projection, while this engine has one local execution path.
    pub fn with_max_local_proj_db_size(mut self, value: u64) -> Result<Self, PrefixSpanError> {
        self.max_local_proj_db_size = value;
        Ok(self)
    }

    pub fn min_support(&self) -> f64 {
        self.min_support
    }

    pub fn max_pattern_length(&self) -> usize {
        self.max_pattern_length
    }

    pub fn max_local_proj_db_size(&self) -> u64 {
        self.max_local_proj_db_size
    }

    /// Mines local sequences represented as ordered itemsets.
    ///
    /// Pattern support counts each input sequence once even if it contains
    /// repeated items or multiple embeddings of the same pattern. Itemsets are
    /// normalized to sorted unique values. Results sort by descending frequency
    /// and then lexicographically for stable local output.
    pub fn run<T>(&self, input: &[Vec<Vec<T>>]) -> Result<PrefixSpanModel<T>, PrefixSpanError>
    where
        T: Clone + Ord,
    {
        let input_item_count = input
            .iter()
            .try_fold(0usize, |sum, sequence| {
                sequence
                    .iter()
                    .try_fold(sum, |sum, itemset| sum.checked_add(itemset.len()))
            })
            .ok_or(PrefixSpanError::LocalInputTooLarge(usize::MAX))?;
        if input_item_count > MAX_LOCAL_INPUT_ITEMS {
            return Err(PrefixSpanError::LocalInputTooLarge(input_item_count));
        }

        let sequence_count = input.len();
        if sequence_count == 0 {
            return Ok(PrefixSpanModel {
                freq_sequences: Vec::new(),
                sequence_count,
            });
        }
        let min_count = (self.min_support * sequence_count as f64).ceil() as u64;
        let mut counts: BTreeMap<Vec<Vec<T>>, u64> = BTreeMap::new();
        let mut search_steps = 0usize;

        for sequence in input {
            let recursive_positions = sequence
                .iter()
                .try_fold(sequence.len(), |sum, itemset| {
                    sum.checked_add(itemset.len())
                })
                .ok_or(PrefixSpanError::LocalSequenceTooLong(usize::MAX))?;
            if recursive_positions > MAX_LOCAL_RECURSIVE_POSITIONS {
                return Err(PrefixSpanError::LocalSequenceTooLong(recursive_positions));
            }
            let normalized = sequence
                .iter()
                .map(|itemset| {
                    let mut items = itemset.clone();
                    items.sort();
                    items.dedup();
                    items
                })
                .filter(|itemset| !itemset.is_empty())
                .collect::<Vec<_>>();
            let mut patterns = BTreeSet::new();
            let mut pattern = Vec::new();
            enumerate_patterns(
                0,
                &normalized,
                &mut pattern,
                &mut patterns,
                self.max_pattern_length,
                &mut search_steps,
            )?;
            for pattern in patterns {
                let count = counts.entry(pattern).or_default();
                *count += 1;
                if counts.len() > MAX_LOCAL_FREQUENT_PATTERNS {
                    return Err(PrefixSpanError::TooManyFrequentPatterns(
                        MAX_LOCAL_FREQUENT_PATTERNS,
                    ));
                }
            }
        }

        let mut freq_sequences = counts
            .into_iter()
            .filter(|(_, frequency)| *frequency >= min_count)
            .map(|(sequence, frequency)| FrequentSequence {
                sequence,
                frequency,
                support: frequency as f64 / sequence_count as f64,
            })
            .collect::<Vec<_>>();
        freq_sequences.sort_by(|left, right| {
            right
                .frequency
                .cmp(&left.frequency)
                .then_with(|| left.sequence.cmp(&right.sequence))
        });

        Ok(PrefixSpanModel {
            freq_sequences,
            sequence_count,
        })
    }
}

fn enumerate_patterns<T: Clone + Ord>(
    position: usize,
    sequence: &[Vec<T>],
    pattern: &mut Vec<Vec<T>>,
    output: &mut BTreeSet<Vec<Vec<T>>>,
    max_pattern_length: usize,
    steps: &mut usize,
) -> Result<(), PrefixSpanError> {
    bump_search_steps(steps)?;
    if position >= sequence.len()
        || pattern.iter().map(Vec::len).sum::<usize>() >= max_pattern_length
    {
        return Ok(());
    }

    // A pattern may omit any input itemset.
    enumerate_patterns(
        position + 1,
        sequence,
        pattern,
        output,
        max_pattern_length,
        steps,
    )?;

    let mut selected = Vec::new();
    enumerate_itemset_subsets(
        position,
        0,
        &sequence[position],
        &mut selected,
        sequence,
        pattern,
        output,
        max_pattern_length,
        steps,
    )
}

#[allow(clippy::too_many_arguments)]
fn enumerate_itemset_subsets<T: Clone + Ord>(
    position: usize,
    item_index: usize,
    itemset: &[T],
    selected: &mut Vec<T>,
    sequence: &[Vec<T>],
    pattern: &mut Vec<Vec<T>>,
    output: &mut BTreeSet<Vec<Vec<T>>>,
    max_pattern_length: usize,
    steps: &mut usize,
) -> Result<(), PrefixSpanError> {
    bump_search_steps(steps)?;
    if item_index == itemset.len() {
        if selected.is_empty() {
            return Ok(());
        }
        pattern.push(selected.clone());
        output.insert(pattern.clone());
        if output.len() > MAX_LOCAL_FREQUENT_PATTERNS {
            return Err(PrefixSpanError::TooManyFrequentPatterns(
                MAX_LOCAL_FREQUENT_PATTERNS,
            ));
        }
        let pattern_length = pattern.iter().map(Vec::len).sum::<usize>();
        if pattern_length < max_pattern_length {
            enumerate_patterns(
                position + 1,
                sequence,
                pattern,
                output,
                max_pattern_length,
                steps,
            )?;
        }
        pattern.pop();
        return Ok(());
    }

    if pattern.iter().map(Vec::len).sum::<usize>() + selected.len() < max_pattern_length {
        selected.push(itemset[item_index].clone());
        enumerate_itemset_subsets(
            position,
            item_index + 1,
            itemset,
            selected,
            sequence,
            pattern,
            output,
            max_pattern_length,
            steps,
        )?;
        selected.pop();
    }
    enumerate_itemset_subsets(
        position,
        item_index + 1,
        itemset,
        selected,
        sequence,
        pattern,
        output,
        max_pattern_length,
        steps,
    )
}

fn bump_search_steps(steps: &mut usize) -> Result<(), PrefixSpanError> {
    *steps = steps.saturating_add(1);
    if *steps > MAX_LOCAL_SEARCH_STEPS {
        Err(PrefixSpanError::LocalSearchLimitExceeded)
    } else {
        Ok(())
    }
}
