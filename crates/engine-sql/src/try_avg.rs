//! Spark-compatible `try_avg` aggregate.
//!
//! This delegates numeric accumulation and result typing to DataFusion's
//! decimal-aware AVG implementation, while tracking Spark's bounded decimal
//! sum precision so decimal overflow yields NULL as `try_avg` requires.

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use datafusion::arrow::array::{Array, Decimal128Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature};

const SPARK_MAX_DECIMAL_PRECISION: u8 = 38;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TryAvgFunction {
    inner: AggregateUDF,
    signature: Signature,
}

impl TryAvgFunction {
    pub(crate) fn new() -> Self {
        let inner =
            AggregateUDF::new_from_impl(datafusion::functions_aggregate::average::Avg::new());
        Self {
            signature: inner.signature().clone(),
            inner,
        }
    }
}

impl AggregateUDFImpl for TryAvgFunction {
    fn name(&self) -> &str {
        "try_avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if let [ty] = args {
            if let Some((precision, scale)) = crate::spark_avg::decimal_parts(ty) {
                return Ok(crate::spark_avg::decimal_avg_type(precision, scale));
            }
        }
        self.inner.return_type(args)
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if let Some((precision, scale)) = args
            .input_fields
            .first()
            .and_then(|f| crate::spark_avg::decimal_parts(f.data_type()))
        {
            return Ok(crate::spark_avg::decimal_state_fields(
                args.name, precision, scale,
            ));
        }
        let mut fields = vec![Arc::new(Field::new(
            format!("{}_decimal_overflow", args.name),
            DataType::Boolean,
            false,
        ))];
        fields.extend(self.inner.state_fields(args)?);
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let input_type = args
            .expr_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("try_avg requires an input".into()))?
            .data_type()
            .clone();
        let decimal = crate::spark_avg::decimal_parts(&input_type);
        let return_type = self.return_type(std::slice::from_ref(&input_type))?;
        if let Some((precision, scale)) = decimal {
            return Ok(Box::new(crate::spark_avg::DecimalAvgAccumulator::new(
                precision,
                scale,
                return_type,
                true,
            )));
        }
        let inner = self.inner.accumulator(args)?;
        Ok(Box::new(TryAvgAccumulator {
            inner,
            return_type,
            decimal_sum: BigDecimal::from(0),
            decimal_overflow: false,
            decimal,
        }))
    }
}

#[derive(Debug)]
struct TryAvgAccumulator {
    inner: Box<dyn Accumulator>,
    return_type: DataType,
    decimal_sum: BigDecimal,
    decimal_overflow: bool,
    decimal: Option<(u8, i8)>,
}

impl Accumulator for TryAvgAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if let Some(decimal) = self.decimal {
            self.update_decimal_sum(arrays, decimal)?;
        }
        match self.inner.update_batch(arrays) {
            Ok(()) => Ok(()),
            Err(error) if self.decimal.is_some() && is_overflow_error(&error) => {
                self.decimal_overflow = true;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.decimal_overflow {
            return self.null_result();
        }
        match self.inner.evaluate() {
            Ok(value) => Ok(value),
            Err(error) if self.decimal.is_some() && is_overflow_error(&error) => self.null_result(),
            Err(error) => Err(error),
        }
    }

    fn size(&self) -> usize {
        self.inner.size() + std::mem::size_of::<Self>() + self.decimal_sum.to_string().capacity()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut state = vec![ScalarValue::Boolean(Some(self.decimal_overflow))];
        if let Some((_, scale)) = self.decimal {
            state.push(ScalarValue::Utf8(Some(decimal_sum_state(
                &self.decimal_sum,
                scale,
            ))));
        }
        state.extend(self.inner.state()?);
        Ok(state)
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let offset = if self.decimal.is_some() { 2 } else { 1 };
        if arrays.len() < offset {
            return Err(DataFusionError::Internal(format!(
                "try_avg merge expected at least {offset} state arrays, got {}",
                arrays.len()
            )));
        }
        let overflow = arrays[0]
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("try_avg overflow state was not BOOLEAN".into())
            })?;
        if let Some((precision, scale)) = self.decimal {
            let sums = arrays[1]
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("try_avg sum state was not STRING".into())
                })?;
            for row in 0..arrays[0].len() {
                if !overflow.is_null(row) && overflow.value(row) {
                    self.decimal_overflow = true;
                }
                if !sums.is_null(row) {
                    self.decimal_sum += BigDecimal::from_str(sums.value(row)).map_err(|error| {
                        DataFusionError::Internal(format!(
                            "invalid try_avg decimal sum state: {error}"
                        ))
                    })?;
                    self.check_decimal_overflow(precision, scale);
                }
            }
            self.inner.merge_batch(&arrays[offset..])
        } else {
            for row in 0..arrays[0].len() {
                if !overflow.is_null(row) && overflow.value(row) {
                    self.decimal_overflow = true;
                }
            }
            self.inner.merge_batch(&arrays[offset..])
        }
    }

    fn retract_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if let Some((precision, scale)) = self.decimal {
            self.update_decimal_sum_with_sign(arrays, precision, scale, -1)?;
            self.inner.retract_batch(arrays)?;
        } else {
            self.inner.retract_batch(arrays)?;
        }
        Ok(())
    }
}

impl TryAvgAccumulator {
    fn null_result(&self) -> Result<ScalarValue> {
        ScalarValue::Null.cast_to(&self.return_type)
    }

    fn update_decimal_sum(
        &mut self,
        arrays: &[datafusion::arrow::array::ArrayRef],
        (precision, scale): (u8, i8),
    ) -> Result<()> {
        self.update_decimal_sum_with_sign(arrays, precision, scale, 1)
    }

    fn update_decimal_sum_with_sign(
        &mut self,
        arrays: &[datafusion::arrow::array::ArrayRef],
        precision: u8,
        scale: i8,
        sign: i8,
    ) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "try_avg expects one input array, got {}",
                arrays.len()
            )));
        };
        let cast_type = DataType::Decimal128(precision, scale);
        let values = cast(values, &cast_type)?;
        let values = values
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| DataFusionError::Internal("try_avg decimal cast failed".into()))?;
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            let exponent = -i64::from(scale);
            let value = BigDecimal::from_str(&format!("{}e{exponent}", values.value(row)))
                .map_err(|error| {
                    DataFusionError::Internal(format!("invalid try_avg decimal input: {error}"))
                })?;
            if sign > 0 {
                self.decimal_sum += value;
            } else {
                self.decimal_sum -= value;
            }
        }
        self.check_decimal_overflow(precision, scale);
        Ok(())
    }

    fn check_decimal_overflow(&mut self, input_precision: u8, scale: i8) {
        let sum_precision = SPARK_MAX_DECIMAL_PRECISION.min(input_precision.saturating_add(10));
        let scaled_sum = self.decimal_sum.with_scale(i64::from(scale));
        let (coefficient, _) = scaled_sum.as_bigint_and_exponent();
        let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
        self.decimal_overflow |= digits > usize::from(sum_precision);
    }
}

fn decimal_sum_state(sum: &BigDecimal, scale: i8) -> String {
    let scaled_sum = sum.with_scale(i64::from(scale));
    let (coefficient, _) = scaled_sum.as_bigint_and_exponent();
    format!("{}e{}", coefficient, -i64::from(scale))
}

fn is_overflow_error(error: &DataFusionError) -> bool {
    error.to_string().to_ascii_lowercase().contains("overflow")
}
