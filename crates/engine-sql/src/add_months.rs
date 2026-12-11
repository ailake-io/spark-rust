//! Spark-compatible native SQL `add_months` implementation.

use datafusion::arrow::array::{Array, Date32Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct AddMonthsFunction {
    signature: Signature,
}

impl AddMonthsFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for AddMonthsFunction {
    fn name(&self) -> &str {
        "add_months"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [date, _months] = arg_types else {
            return Err(DataFusionError::Plan(format!(
                "add_months requires exactly two arguments, got {}",
                arg_types.len()
            )));
        };
        if !matches!(
            date,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        ) {
            return Err(DataFusionError::Plan(format!(
                "add_months requires a DATE or TIMESTAMP first argument, got {date}"
            )));
        }
        Ok(vec![DataType::Date32, DataType::Int32])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types == [DataType::Date32, DataType::Int32] {
            Ok(DataType::Date32)
        } else {
            Err(DataFusionError::Plan(format!(
                "add_months expects DATE and INT after coercion, got {arg_types:?}"
            )))
        }
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        self.return_type(&[DataType::Date32, DataType::Int32])?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [date, months] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "add_months requires exactly two arguments, got {}",
                args.args.len()
            )));
        };
        let scalar =
            matches!(date, ColumnarValue::Scalar(_)) && matches!(months, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let date = date.cast_to(&DataType::Date32, None)?.into_array(rows)?;
        // Catalyst's `num_months` input is INT. DataFusion's SQL numeric
        // literals are INT64, so apply the Spark cast at this UDF boundary.
        let months = months.cast_to(&DataType::Int32, None)?.into_array(rows)?;
        let dates = date.as_any().downcast_ref::<Date32Array>().ok_or_else(|| {
            DataFusionError::Internal("add_months date was not cast to DATE".into())
        })?;
        let months = months
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("add_months count was not cast to INT".into())
            })?;

        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if dates.is_null(row) || months.is_null(row) {
                output.push(None);
                continue;
            }
            output.push(Some(add_months_days(dates.value(row), months.value(row))?));
        }
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::Date32(output[0]),
            ))
        } else {
            Ok(ColumnarValue::Array(Arc::new(Date32Array::from(output))))
        }
    }
}

pub(crate) fn add_months_days(days_since_epoch: i32, month_delta: i32) -> Result<i32> {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid date");
    let date = epoch
        .checked_add_signed(chrono::Duration::days(i64::from(days_since_epoch)))
        .ok_or_else(|| DataFusionError::Execution("add_months date is out of range".into()))?;
    let month_index =
        i64::from(date.year()) * 12 + i64::from(date.month0()) + i64::from(month_delta);
    let year = i32::try_from(month_index.div_euclid(12))
        .map_err(|_| DataFusionError::Execution("add_months result is out of range".into()))?;
    let month = u32::try_from(month_index.rem_euclid(12) + 1)
        .map_err(|_| DataFusionError::Execution("add_months result is out of range".into()))?;
    let first = chrono::NaiveDate::from_ymd_opt(year, month, 1)
        .ok_or_else(|| DataFusionError::Execution("add_months result is out of range".into()))?;
    let first_next_month = first
        .checked_add_months(chrono::Months::new(1))
        .ok_or_else(|| DataFusionError::Execution("add_months result is out of range".into()))?;
    let last_day = first_next_month
        .pred_opt()
        .ok_or_else(|| DataFusionError::Execution("add_months result is out of range".into()))?;
    let result = chrono::NaiveDate::from_ymd_opt(year, month, date.day().min(last_day.day()))
        .ok_or_else(|| DataFusionError::Execution("add_months result is out of range".into()))?;
    let result_days = result.signed_duration_since(epoch).num_days();
    i32::try_from(result_days)
        .map_err(|_| DataFusionError::Execution("add_months result exceeds DATE range".into()))
}

use chrono::Datelike;
