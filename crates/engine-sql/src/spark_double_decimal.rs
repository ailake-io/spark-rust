//! Spark's CAST of FLOAT/DOUBLE to DECIMAL: `Decimal(d)` reads the double's
//! shortest text (`0.1`, not its binary expansion; a FLOAT goes through
//! DOUBLE), rounds HALF_UP to the scale and, out of range, is an error under
//! ANSI (naming that text) or NULL. NaN and infinities are NULL.

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode};
use datafusion::arrow::array::{Array, AsArray, Decimal128Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, expr::ScalarFunction, lit,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct DoubleDecimalCast {
    signature: Signature,
}

/// `spark_double_decimal_cast(x, precision, scale, try)`.
pub(crate) fn call(inner: Expr, precision: u8, scale: i8, try_cast: bool) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(DoubleDecimalCast {
            signature: Signature::any(4, Volatility::Immutable),
        })),
        vec![
            inner,
            lit(i64::from(precision)),
            lit(i64::from(scale)),
            lit(try_cast),
        ],
    ))
}

/// The unscaled DECIMAL(precision, scale) value of `value`, or the text
/// Spark names when it does not fit (`None` text: NaN / infinite).
fn to_decimal(value: f64, precision: u8, scale: i8) -> std::result::Result<i128, Option<String>> {
    if !value.is_finite() {
        return Err(None);
    }
    // Rust's `{}` is the shortest text that reads back as `value`.
    let text = format!("{value}");
    let decimal = BigDecimal::from_str(&text).map_err(|_| Some(text.clone()))?;
    let (unscaled, _) = decimal
        .with_scale_round(i64::from(scale), RoundingMode::HalfUp)
        .as_bigint_and_exponent();
    let digits = unscaled.to_str_radix(10).trim_start_matches('-').len();
    if digits > usize::from(precision) {
        return Err(Some(text));
    }
    unscaled.to_string().parse::<i128>().map_err(|_| Some(text))
}

impl ScalarUDFImpl for DoubleDecimalCast {
    fn name(&self) -> &str {
        "spark_double_decimal_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("spark_double_decimal_cast types from its arguments")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (Some(Some(ScalarValue::Int64(Some(p)))), Some(Some(ScalarValue::Int64(Some(s))))) =
            (args.scalar_arguments.get(1), args.scalar_arguments.get(2))
        else {
            return plan_err!("spark_double_decimal_cast expects literal precision and scale");
        };
        // Out of range is NULL without ANSI or under TRY_CAST.
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Decimal128(*p as u8, *s as i8),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::Decimal128(precision, scale) = args.return_field.data_type().clone() else {
            return plan_err!("spark_double_decimal_cast returns a DECIMAL");
        };
        let try_cast = matches!(
            args.args.get(3),
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        );
        let null_on_error = try_cast || !args.config_options.execution.enable_ansi_mode;
        let input = args.args[0].to_array(args.number_rows)?;
        let input = datafusion::arrow::compute::cast(&input, &DataType::Float64)?;
        let input = input.as_primitive::<Float64Type>();
        let mut values = Vec::with_capacity(input.len());
        for value in input.iter() {
            let Some(value) = value else {
                values.push(None);
                continue;
            };
            match to_decimal(value, precision, scale) {
                Ok(unscaled) => values.push(Some(unscaled)),
                Err(_) if null_on_error => values.push(None),
                Err(Some(text)) => {
                    return Err(DataFusionError::Execution(format!(
                        "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {text} cannot be represented as Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003"
                    )));
                }
                // NaN / infinite: NULL, ANSI too.
                Err(None) => values.push(None),
            }
        }
        let output = Decimal128Array::from(values).with_precision_and_scale(precision, scale)?;
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(output)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::to_decimal;

    #[test]
    fn doubles_read_their_shortest_text() {
        assert_eq!(to_decimal(9e37, 38, 0), Ok(9 * 10_i128.pow(37)));
        assert_eq!(to_decimal(0.1, 38, 37), Ok(10_i128.pow(36)));
        assert_eq!(to_decimal(123.456, 5, 2), Ok(12346));
        assert_eq!(
            to_decimal(1e38, 38, 0),
            Err(Some("100000000000000000000000000000000000000".into()))
        );
        assert_eq!(to_decimal(1234.5, 3, 0), Err(Some("1234.5".into())));
        assert_eq!(to_decimal(f64::NAN, 10, 0), Err(None));
    }
}
