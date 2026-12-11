//! Spark `collect_union(array)`: the distinct non-NULL elements of every
//! input array. Like Catalyst's `CollectUnion`, NULL arrays and NULL
//! elements are skipped, `-0.0`/`0.0` and all NaNs dedupe together, and no
//! input yields an empty array rather than NULL.
//!
//! ponytail: Spark returns its `HashSet` iteration order, which is
//! unspecified; the engine sorts, which matches Spark for small integers.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ListArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct CollectUnionFunction {
    signature: Signature,
}

pub(crate) fn collect_union() -> AggregateUDF {
    AggregateUDF::new_from_impl(CollectUnionFunction {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

fn element_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Ok(field.data_type().clone())
        }
        other => plan_err!("collect_union expects an ARRAY argument, got {other}"),
    }
}

fn list_type(element: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(element, true)))
}

impl AggregateUDFImpl for CollectUnionFunction {
    fn name(&self) -> &str {
        "collect_union"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [data_type] => Ok(vec![list_type(element_type(data_type)?)]),
            _ => plan_err!("collect_union expects one argument"),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(list_type(element_type(&arg_types[0])?))
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[elements]", args.name),
            args.input_fields[0].data_type().clone(),
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CollectUnionAccumulator {
            element_type: element_type(&args.exprs[0].data_type(args.schema)?)?,
            seen: HashSet::new(),
            elements: Vec::new(),
        }))
    }
}

#[derive(Debug)]
struct CollectUnionAccumulator {
    element_type: DataType,
    seen: HashSet<ScalarValue>,
    elements: Vec<ScalarValue>,
}

/// Spark's `NormalizeFloatingNumbers`: one NaN and one zero.
fn normalize(value: ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Float64(Some(v)) if v.is_nan() => ScalarValue::Float64(Some(f64::NAN)),
        ScalarValue::Float64(Some(v)) if v == 0.0 => ScalarValue::Float64(Some(0.0)),
        ScalarValue::Float32(Some(v)) if v.is_nan() => ScalarValue::Float32(Some(f32::NAN)),
        ScalarValue::Float32(Some(v)) if v == 0.0 => ScalarValue::Float32(Some(0.0)),
        other => other,
    }
}

impl CollectUnionAccumulator {
    fn add_lists(&mut self, lists: &ArrayRef) -> Result<()> {
        let Some(lists) = lists.as_any().downcast_ref::<ListArray>() else {
            return exec_err!("collect_union input must be a list");
        };
        for row in 0..lists.len() {
            if lists.is_null(row) {
                continue;
            }
            let items = lists.value(row);
            for index in 0..items.len() {
                if items.is_null(index) {
                    continue;
                }
                let value = normalize(ScalarValue::try_from_array(&items, index)?);
                if self.seen.insert(value.clone()) {
                    self.elements.push(value);
                }
            }
        }
        Ok(())
    }
}

impl Accumulator for CollectUnionAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add_lists(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.add_lists(&states[0])
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(
            &self.elements,
            &self.element_type,
        ))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut elements = self.elements.clone();
        elements.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        Ok(ScalarValue::List(ScalarValue::new_list_nullable(
            &elements,
            &self.element_type,
        )))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.elements.iter().map(ScalarValue::size).sum::<usize>() * 2
    }
}
