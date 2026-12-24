//! Spark's `histogram_numeric(expr, nb)`: Hive's `NumericHistogram`
//! (Ben-Haim/Tom-Tov streaming histogram). Ties between equally close bins
//! are broken with `java.util.Random(31183)`, as in Spark.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, ListArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct HistogramNumeric {
    signature: Signature,
}

pub(crate) fn histogram_numeric() -> AggregateUDF {
    AggregateUDF::new_from_impl(HistogramNumeric {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

fn result_type(x: &DataType) -> DataType {
    let fields = Fields::from(vec![
        Field::new("x", x.clone(), true),
        Field::new("y", DataType::Float64, true),
    ]);
    DataType::List(Arc::new(Field::new_list_field(
        DataType::Struct(fields),
        true,
    )))
}

/// DATE and TIMESTAMP are binned by their day/microsecond counts.
fn temporal_int(x: &DataType) -> Option<DataType> {
    match x {
        DataType::Date32 => Some(DataType::Int32),
        DataType::Timestamp(..) => Some(DataType::Int64),
        _ => None,
    }
}

fn f64_list() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)))
}

impl AggregateUDFImpl for HistogramNumeric {
    fn name(&self) -> &str {
        "histogram_numeric"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [x, nb]
                if (x.is_numeric() || x == &DataType::Null || temporal_int(x).is_some())
                    && nb.is_integer() =>
            {
                Ok(vec![x.clone(), DataType::Int32])
            }
            _ => plan_err!("histogram_numeric expects (numeric, INT) arguments"),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(result_type(&arg_types[0]))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format!("{}[nb]", args.name),
                DataType::Int32,
                true,
            )),
            Arc::new(Field::new(format!("{}[x]", args.name), f64_list(), true)),
            Arc::new(Field::new(format!("{}[y]", args.name), f64_list(), true)),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(HistogramAccumulator {
            x_type: args.exprs[0].data_type(args.schema)?,
            nbins: 0,
            bins: Vec::new(),
            rng: JavaRandom::new(31183),
        }))
    }
}

/// `java.util.Random`.
#[derive(Debug)]
struct JavaRandom(u64);

impl JavaRandom {
    const MULTIPLIER: u64 = 0x5DEECE66D;
    const MASK: u64 = (1 << 48) - 1;

    fn new(seed: u64) -> Self {
        Self((seed ^ Self::MULTIPLIER) & Self::MASK)
    }

    fn next(&mut self, bits: u32) -> u64 {
        self.0 = (self.0.wrapping_mul(Self::MULTIPLIER).wrapping_add(0xB)) & Self::MASK;
        self.0 >> (48 - bits)
    }

    fn next_double(&mut self) -> f64 {
        ((self.next(26) << 27) + self.next(27)) as f64 * (1.0 / (1_u64 << 53) as f64)
    }
}

#[derive(Debug)]
struct HistogramAccumulator {
    x_type: DataType,
    nbins: usize,
    bins: Vec<(f64, f64)>,
    rng: JavaRandom,
}

impl HistogramAccumulator {
    fn add(&mut self, x: f64, y: f64) {
        match self.bins.binary_search_by(|bin| bin.0.total_cmp(&x)) {
            Ok(index) => self.bins[index].1 += y,
            Err(index) => {
                self.bins.insert(index, (x, y));
                self.trim();
            }
        }
    }

    fn trim(&mut self) {
        while self.nbins >= 2 && self.bins.len() > self.nbins {
            let mut smallest = self.bins[1].0 - self.bins[0].0;
            let (mut location, mut count) = (0, 1);
            for index in 1..self.bins.len() - 1 {
                let diff = self.bins[index + 1].0 - self.bins[index].0;
                if diff < smallest {
                    smallest = diff;
                    location = index;
                    count = 1;
                } else if diff == smallest {
                    count += 1;
                    if self.rng.next_double() <= 1.0 / count as f64 {
                        location = index;
                    }
                }
            }
            let (left, right) = (self.bins[location], self.bins[location + 1]);
            let total = left.1 + right.1;
            self.bins[location] = ((left.0 * left.1 + right.0 * right.1) / total, total);
            self.bins.remove(location + 1);
        }
    }

    fn set_nbins(&mut self, nbins: i32) -> Result<()> {
        if nbins < 2 {
            return exec_err!("histogram_numeric needs at least 2 bins, got {nbins}");
        }
        self.nbins = nbins as usize;
        Ok(())
    }
}

impl Accumulator for HistogramAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let xs = match temporal_int(values[0].data_type()) {
            Some(int) => cast(&cast(&values[0], &int)?, &DataType::Float64)?,
            None => cast(&values[0], &DataType::Float64)?,
        };
        let xs = xs.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        let nbs = values[1].as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        for row in 0..xs.len() {
            if self.nbins == 0 {
                if nbs.is_null(row) {
                    return exec_err!("histogram_numeric number of bins must not be NULL");
                }
                self.set_nbins(nbs.value(row))?;
            }
            if xs.is_valid(row) {
                self.add(xs.value(row), 1.0);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let nbs = states[0].as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        let xs = states[1].as_any().downcast_ref::<ListArray>().unwrap();
        let ys = states[2].as_any().downcast_ref::<ListArray>().unwrap();
        for row in 0..nbs.len() {
            if nbs.is_null(row) || nbs.value(row) == 0 {
                continue;
            }
            if self.nbins == 0 {
                self.set_nbins(nbs.value(row))?;
            }
            let (x, y) = (xs.value(row), ys.value(row));
            let (x, y) = (
                x.as_primitive::<datafusion::arrow::datatypes::Float64Type>(),
                y.as_primitive::<datafusion::arrow::datatypes::Float64Type>(),
            );
            for index in 0..x.len() {
                self.add(x.value(index), y.value(index));
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list = |values: Vec<f64>| {
            ScalarValue::List(Arc::new(ListArray::from_iter_primitive::<
                datafusion::arrow::datatypes::Float64Type,
                _,
                _,
            >([Some(
                values.into_iter().map(Some),
            )])))
        };
        Ok(vec![
            ScalarValue::Int32(Some(self.nbins as i32)),
            list(self.bins.iter().map(|bin| bin.0).collect()),
            list(self.bins.iter().map(|bin| bin.1).collect()),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let output = result_type(&self.x_type);
        if self.bins.is_empty() {
            return ScalarValue::try_from(&output);
        }
        let DataType::List(field) = &output else {
            unreachable!()
        };
        let DataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        let xs: ArrayRef = Arc::new(Float64Array::from_iter_values(
            self.bins.iter().map(|b| b.0),
        ));
        let ys: ArrayRef = Arc::new(Float64Array::from_iter_values(
            self.bins.iter().map(|b| b.1),
        ));
        let structs = datafusion::arrow::array::StructArray::try_new(
            fields.clone(),
            vec![
                match temporal_int(&self.x_type) {
                    Some(int) => cast(&cast(&xs, &int)?, &self.x_type)?,
                    None => cast(&xs, &self.x_type)?,
                },
                ys,
            ],
            None,
        )?;
        let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths([structs.len()]);
        let list = ListArray::try_new(field.clone(), offsets, Arc::new(structs), None)?;
        Ok(ScalarValue::List(Arc::new(list)))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.bins.capacity() * 16
    }
}
