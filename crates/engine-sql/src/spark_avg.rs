//! Spark-compatible exact decimal AVG accumulation.

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode};
use datafusion::arrow::array::{Array, Decimal128Array, StringArray, UInt64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature};

const MAX_PRECISION: u8 = 38;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkAvgFunction {
    inner: AggregateUDF,
    signature: Signature,
    /// Interval inputs (year-month/day-time), averaged like Spark.
    interval: crate::try_avg::TryAvgFunction,
    /// Without ANSI an overflowing DECIMAL average is NULL.
    null_on_overflow: bool,
}

impl SparkAvgFunction {
    pub(crate) fn new() -> Self {
        let inner =
            AggregateUDF::new_from_impl(datafusion::functions_aggregate::average::Avg::new());
        Self {
            signature: Signature::user_defined(datafusion::logical_expr::Volatility::Immutable),
            inner,
            interval: crate::try_avg::TryAvgFunction::strict(),
            null_on_overflow: false,
        }
    }

    /// `avg` without ANSI.
    pub(crate) fn lenient() -> Self {
        Self {
            null_on_overflow: true,
            ..Self::new()
        }
    }
}

fn is_interval(args: &[DataType]) -> bool {
    matches!(args, [ty] if crate::try_avg::is_interval_avg_input(ty))
}

impl AggregateUDFImpl for SparkAvgFunction {
    fn name(&self) -> &str {
        "avg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if is_interval(args) {
            return Ok(args.to_vec());
        }
        // Spark casts string input to DOUBLE.
        if matches!(
            args,
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Timestamp(..)]
        ) {
            return Ok(vec![DataType::Float64]);
        }
        let fields = args
            .iter()
            .map(|data_type| Arc::new(Field::new("value", data_type.clone(), true)))
            .collect::<Vec<_>>();
        Ok(
            datafusion::logical_expr::type_coercion::functions::fields_with_udf(
                &fields,
                &self.inner,
            )?
            .iter()
            .map(|field| field.data_type().clone())
            .collect(),
        )
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if is_interval(args) {
            return self.interval.return_type(args);
        }
        if let [ty] = args {
            if let Some((precision, scale)) = decimal_parts(ty) {
                return Ok(decimal_avg_type(precision, scale));
            }
        }
        self.inner.return_type(args)
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        if fields.len() == 1 && crate::try_avg::is_interval_avg_input(fields[0].data_type()) {
            let field = self.interval.return_field(fields)?;
            return Ok(Arc::new(field.as_ref().clone().with_name(self.name())));
        }
        let types = fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args
            .input_fields
            .first()
            .is_some_and(|f| crate::try_avg::is_interval_avg_input(f.data_type()))
        {
            return self.interval.state_fields(args);
        }
        let Some((precision, scale)) = args
            .input_fields
            .first()
            .and_then(|f| decimal_parts(f.data_type()))
        else {
            return self.inner.state_fields(args);
        };
        Ok(decimal_state_fields(args.name, precision, scale))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let input = args
            .expr_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("avg requires an input".into()))?;
        if crate::try_avg::is_interval_avg_input(input.data_type()) {
            return self.interval.accumulator(args);
        }
        if let Some((precision, scale)) = decimal_parts(input.data_type()) {
            let output = self.return_type(std::slice::from_ref(input.data_type()))?;
            return Ok(Box::new(DecimalAvgAccumulator::new(
                precision,
                scale,
                output,
                self.null_on_overflow,
            )));
        }
        self.inner.accumulator(args)
    }
}

pub(crate) fn decimal_parts(ty: &DataType) -> Option<(u8, i8)> {
    match ty {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        _ => None,
    }
}

pub(crate) fn decimal_avg_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal128(
        MAX_PRECISION.min(precision.saturating_add(4)),
        38_i8.min(scale.saturating_add(4)),
    )
}

pub(crate) fn decimal_state_fields(name: &str, _precision: u8, _scale: i8) -> Vec<FieldRef> {
    vec![
        Arc::new(Field::new(format!("{name}_sum"), DataType::Utf8, false)),
        Arc::new(Field::new(format!("{name}_count"), DataType::UInt64, false)),
        Arc::new(Field::new(
            format!("{name}_overflow"),
            DataType::Boolean,
            false,
        )),
    ]
}

#[derive(Debug)]
pub(crate) struct DecimalAvgAccumulator {
    precision: u8,
    scale: i8,
    sum: BigDecimal,
    count: u64,
    overflow: bool,
    output_type: DataType,
    null_on_overflow: bool,
}

impl DecimalAvgAccumulator {
    pub(crate) fn new(
        precision: u8,
        scale: i8,
        output_type: DataType,
        null_on_overflow: bool,
    ) -> Self {
        Self {
            precision,
            scale,
            sum: BigDecimal::from(0),
            count: 0,
            overflow: false,
            output_type,
            null_on_overflow,
        }
    }

    fn apply(&mut self, arrays: &[datafusion::arrow::array::ArrayRef], sign: i8) -> Result<()> {
        let [array] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "decimal avg expects one input array, got {}",
                arrays.len()
            )));
        };
        let values = cast(array, &DataType::Decimal128(self.precision, self.scale))?;
        let values = values
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("decimal avg cast did not produce DECIMAL128".into())
            })?;
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            let value =
                BigDecimal::from_str(&format!("{}e{}", values.value(row), -i64::from(self.scale)))
                    .map_err(|e| {
                        DataFusionError::Internal(format!("invalid decimal avg input: {e}"))
                    })?;
            if sign > 0 {
                self.sum += value;
                self.count = self.count.checked_add(1).ok_or_else(|| {
                    DataFusionError::Execution("decimal avg count overflow".into())
                })?;
            } else {
                self.sum -= value;
                self.count = self.count.saturating_sub(1);
            }
        }
        self.check_overflow();
        Ok(())
    }

    fn check_overflow(&mut self) {
        let sum_precision = MAX_PRECISION.min(self.precision.saturating_add(10));
        let (coefficient, _) = self
            .sum
            .with_scale(i64::from(self.scale))
            .as_bigint_and_exponent();
        self.overflow =
            coefficient.to_str_radix(10).trim_start_matches('-').len() > usize::from(sum_precision);
    }

    /// Spark's error for an average that does not fit the result type; it
    /// prints the quotient at Decimal's division scale (MAX_SCALE + 1).
    fn out_of_range(&self) -> DataFusionError {
        let (precision, scale) = match self.output_type {
            DataType::Decimal128(precision, scale) => (precision, scale),
            _ => (MAX_PRECISION, 0),
        };
        let value = (&self.sum / BigDecimal::from(self.count))
            .with_scale_round(39, RoundingMode::HalfUp)
            .to_plain_string();
        DataFusionError::Execution(format!(
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {value} cannot be represented as Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003"
        ))
    }

    fn null_result(&self) -> Result<ScalarValue> {
        ScalarValue::Null.cast_to(&self.output_type)
    }
}

impl Accumulator for DecimalAvgAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        self.apply(arrays, 1)
    }

    fn retract_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        self.apply(arrays, -1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            return self.null_result();
        }
        if self.overflow {
            return if self.null_on_overflow {
                self.null_result()
            } else {
                Err(self.out_of_range())
            };
        }
        let DataType::Decimal128(precision, scale) = self.output_type else {
            return Err(DataFusionError::Internal(
                "decimal avg output type is not DECIMAL128".into(),
            ));
        };
        let avg = (&self.sum / BigDecimal::from(self.count))
            .with_scale_round(i64::from(scale), RoundingMode::HalfUp);
        let (coefficient, _) = avg.as_bigint_and_exponent();
        let value = coefficient
            .to_string()
            .parse::<i128>()
            .map_err(|_| DataFusionError::Execution("decimal avg result overflow".into()))?;
        if coefficient.to_str_radix(10).trim_start_matches('-').len() > usize::from(precision) {
            return if self.null_on_overflow {
                self.null_result()
            } else {
                Err(self.out_of_range())
            };
        }
        Ok(ScalarValue::Decimal128(Some(value), precision, scale))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.sum.to_string().capacity()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Utf8(Some(self.sum.to_string())),
            ScalarValue::UInt64(Some(self.count)),
            ScalarValue::Boolean(Some(self.overflow)),
        ])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [sums, counts, overflows] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "decimal avg merge expects three states, got {}",
                arrays.len()
            )));
        };
        let sums = sums.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            DataFusionError::Internal("decimal avg sum state was not STRING".into())
        })?;
        let counts = counts
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("decimal avg count state was not UINT64".into())
            })?;
        let overflows = overflows
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("decimal avg overflow state was not BOOLEAN".into())
            })?;
        for row in 0..sums.len() {
            if !sums.is_null(row) {
                self.sum += BigDecimal::from_str(sums.value(row)).map_err(|e| {
                    DataFusionError::Internal(format!("invalid decimal avg sum state: {e}"))
                })?;
            }
            if !counts.is_null(row) {
                self.count = self.count.checked_add(counts.value(row)).ok_or_else(|| {
                    DataFusionError::Execution("decimal avg count overflow".into())
                })?;
            }
            self.overflow |= !overflows.is_null(row) && overflows.value(row);
        }
        self.check_overflow();
        Ok(())
    }
}
