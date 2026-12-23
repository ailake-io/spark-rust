//! Spark `listagg(DISTINCT ...)` aggregate behind `spark_listagg`.
//!
//! DataFusion's `DISTINCT` aggregate wrapper feeds values to the inner
//! accumulator in hash-set order, so `listagg(DISTINCT 'a','a','b')` came
//! back as `ba`. This accumulator deduplicates itself, keeping the first
//! occurrence order Spark produces, and applies any `ORDER BY` keys itself
//! (custom UDAFs do not get sorted input from DataFusion). The non-distinct
//! form keeps using DataFusion's `string_agg` (see listagg.rs rewrite).

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};

use crate::collect_aggregates::Budget;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkListaggFunction {
    signature: Signature,
}

impl SparkListaggFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

fn list_field(name: &str, data_type: &DataType) -> FieldRef {
    Arc::new(Field::new(
        name,
        DataType::List(Arc::new(Field::new_list_field(data_type.clone(), true))),
        false,
    ))
}

impl AggregateUDFImpl for SparkListaggFunction {
    fn name(&self) -> &str {
        "spark_listagg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn supports_within_group_clause(&self) -> bool {
        true
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field(&self, _arguments: &[FieldRef]) -> Result<FieldRef> {
        Ok(Arc::new(Field::new("spark_listagg", DataType::Utf8, true)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let mut fields = vec![list_field("values", &DataType::Utf8)];
        for ordering in args.input_fields.iter().skip(2) {
            fields.push(list_field("ordering", ordering.data_type()));
        }
        fields.push(Arc::new(Field::new("delimiter", DataType::Utf8, true)));
        fields.push(Arc::new(Field::new(
            "delimiter_null",
            DataType::Boolean,
            false,
        )));
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let order_bys = args
            .order_bys
            .iter()
            .map(|sort| (sort.options.descending, sort.options.nulls_first))
            .collect::<Vec<_>>();
        let key_types = args
            .expr_fields
            .iter()
            .skip(2)
            .take(order_bys.len())
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Box::new(ListaggAccumulator {
            entries: Vec::new(),
            bytes: 0,
            budget: Budget::default(),
            delimiter: None,
            delimiter_null: false,
            order_bys,
            key_types,
        }))
    }
}

#[derive(Debug)]
struct ListaggAccumulator {
    entries: Vec<(String, Vec<ScalarValue>)>,
    bytes: usize,
    budget: Budget,
    delimiter: Option<String>,
    delimiter_null: bool,
    order_bys: Vec<(bool, bool)>,
    key_types: Vec<DataType>,
}

impl ListaggAccumulator {
    fn add(&mut self, value: String, keys: Vec<ScalarValue>) -> Result<()> {
        // Charge the entry and its ORDER BY keys, not just the text.
        self.bytes = self
            .bytes
            .saturating_add(value.len())
            .saturating_add(std::mem::size_of::<(String, Vec<ScalarValue>)>())
            .saturating_add(keys.iter().map(ScalarValue::size).sum::<usize>());
        self.budget.grow(self.bytes, "listagg")?;
        self.entries.push((value, keys));
        Ok(())
    }

    fn add_delimiter(&mut self, delimiter: Option<&str>) {
        match delimiter {
            None => self.delimiter_null = true,
            Some(delimiter) => {
                if self.delimiter.is_none() {
                    self.delimiter = Some(delimiter.to_owned());
                }
            }
        }
    }

    fn compare_keys(&self, a: &[ScalarValue], b: &[ScalarValue]) -> Ordering {
        for (index, (descending, nulls_first)) in self.order_bys.iter().enumerate() {
            let (ka, kb) = (
                a.get(index).cloned().unwrap_or(ScalarValue::Null),
                b.get(index).cloned().unwrap_or(ScalarValue::Null),
            );
            let ordering = match (ka.is_null(), kb.is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) => {
                    if *nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (false, true) => {
                    if *nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (false, false) => {
                    let ordering = ka.partial_cmp(&kb).unwrap_or(Ordering::Equal);
                    if *descending {
                        ordering.reverse()
                    } else {
                        ordering
                    }
                }
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        Ordering::Equal
    }
}

fn utf8_array(array: &ArrayRef) -> Result<StringArray> {
    let casted = cast(array, &DataType::Utf8)?;
    Ok(casted.as_string::<i32>().clone())
}

impl Accumulator for ListaggAccumulator {
    fn update_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        // Ordered-set planning retains the ORDER BY expressions as extra
        // input arrays after (value, delimiter); rows arrive unsorted.
        let [values, delimiters, ordering @ ..] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "spark_listagg expects two input arrays, got {}",
                arrays.len()
            )));
        };
        let values = utf8_array(values)?;
        let delimiters = utf8_array(delimiters)?;
        for row in 0..values.len() {
            if delimiters.is_null(row) {
                self.add_delimiter(None);
            } else {
                self.add_delimiter(Some(delimiters.value(row)));
            }
            if !values.is_null(row) {
                let keys = ordering
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, row))
                    .collect::<Result<Vec<_>>>()?;
                self.add(values.value(row).to_owned(), keys)?;
            }
        }
        self.budget.set(self.bytes, "listagg")
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.delimiter_null || self.entries.is_empty() {
            return Ok(ScalarValue::Utf8(None));
        }
        if !self.order_bys.is_empty() {
            let order_bys = self.order_bys.clone();
            self.entries.sort_by(|a, b| {
                let probe = ListaggAccumulator {
                    entries: Vec::new(),
                    bytes: 0,
                    budget: Budget::default(),
                    delimiter: None,
                    delimiter_null: false,
                    order_bys: order_bys.clone(),
                    key_types: Vec::new(),
                };
                probe.compare_keys(&a.1, &b.1)
            });
        }
        let mut seen = HashSet::new();
        let mut distinct_values: Vec<&str> = Vec::new();
        for (value, _) in &self.entries {
            if seen.insert(value.as_str()) {
                distinct_values.push(value);
            }
        }
        if distinct_values.is_empty() {
            return Ok(ScalarValue::Utf8(None));
        }
        let delimiter = self.delimiter.as_deref().unwrap_or_default();
        // Arrow Utf8 offsets cap one string at i32::MAX bytes.
        let out_len = distinct_values
            .iter()
            .map(|v| v.len())
            .sum::<usize>()
            .saturating_add(delimiter.len().saturating_mul(distinct_values.len() - 1));
        if out_len > i32::MAX as usize {
            return Err(DataFusionError::Execution(format!(
                "listagg result of {out_len} bytes exceeds the string size limit"
            )));
        }
        Ok(ScalarValue::Utf8(Some(distinct_values.join(delimiter))))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.bytes
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self
            .entries
            .iter()
            .map(|(value, _)| ScalarValue::Utf8(Some(value.clone())))
            .collect();
        let mut state = vec![ScalarValue::List(ScalarValue::new_list(
            &values,
            &DataType::Utf8,
            true,
        ))];
        for index in 0..self.order_bys.len() {
            let key_type = self.key_types.get(index).cloned().unwrap_or(DataType::Null);
            let keys: Vec<ScalarValue> = self
                .entries
                .iter()
                .map(|(_, keys)| keys.get(index).cloned().unwrap_or(ScalarValue::Null))
                .collect();
            state.push(ScalarValue::List(ScalarValue::new_list(
                &keys, &key_type, true,
            )));
        }
        state.push(ScalarValue::Utf8(self.delimiter.clone()));
        state.push(ScalarValue::Boolean(Some(self.delimiter_null)));
        Ok(state)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let expected = 2 + self.order_bys.len();
        if states.len() != expected {
            return Err(DataFusionError::Internal(format!(
                "spark_listagg merge expects {expected} state arrays, got {}",
                states.len()
            )));
        }
        let (value_lists, rest) = states.split_first().unwrap();
        let (key_lists, tail) = rest.split_at(self.order_bys.len());
        let (delimiters, flags) = tail.split_at(1);
        let values = value_lists
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("spark_listagg state was not a list".into())
            })?;
        let delimiters = utf8_array(&delimiters[0])?;
        let flags = flags[0]
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("spark_listagg state flag was not boolean".into())
            })?;
        let key_lists: Vec<&ListArray> = key_lists
            .iter()
            .map(|array| {
                array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    DataFusionError::Internal("spark_listagg ordering state was not a list".into())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for row in 0..values.len() {
            if flags.value(row) {
                self.delimiter_null = true;
            }
            if !delimiters.is_null(row) {
                self.add_delimiter(Some(delimiters.value(row)));
            }
            if values.is_null(row) {
                continue;
            }
            let list = values.value(row);
            let key_arrays: Vec<ArrayRef> = key_lists.iter().map(|keys| keys.value(row)).collect();
            for index in 0..list.len() {
                if list.is_null(index) {
                    continue;
                }
                let keys = key_arrays
                    .iter()
                    .map(|keys| ScalarValue::try_from_array(keys, index))
                    .collect::<Result<Vec<_>>>()?;
                self.add(list.as_string::<i32>().value(index).to_owned(), keys)?;
            }
        }
        self.budget.set(self.bytes, "listagg")
    }
}
