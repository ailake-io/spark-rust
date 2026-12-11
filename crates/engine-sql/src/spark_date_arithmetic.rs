//! Spark-compatible DATE arithmetic helpers.

use datafusion::arrow::array::{Array, ArrayRef, Date32Array, Int32Array, new_empty_array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Operation {
    Add,
    Subtract,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct DateArithmeticFunction {
    operation: Operation,
    signature: Signature,
}

impl DateArithmeticFunction {
    pub(crate) fn new(name: &str) -> Result<Self> {
        let operation = match name {
            "date_add" => Operation::Add,
            "date_sub" => Operation::Subtract,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "unknown Spark DATE arithmetic function {name}"
                )));
            }
        };
        Ok(Self {
            operation,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    fn name(&self) -> &'static str {
        match self.operation {
            Operation::Add => "date_add",
            Operation::Subtract => "date_sub",
        }
    }

    fn validate_types(&self, types: &[DataType]) -> Result<()> {
        let [date_type, days_type] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly 2 arguments, got {}",
                self.name(),
                types.len()
            )));
        };
        let date_ok = matches!(
            date_type,
            DataType::Date32
                | DataType::Date64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Null
        );
        let days_ok = matches!(
            days_type,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null
        );
        if !date_ok || !days_ok {
            return Err(DataFusionError::Plan(format!(
                "{} expects a DATE or STRING and an integer day count, got {date_type} and {days_type}",
                self.name()
            )));
        }
        Ok(())
    }
}

impl ScalarUDFImpl for DateArithmeticFunction {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        self.validate_types(argument_types)?;
        Ok(DataType::Date32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.validate_types(&types)?;
        Ok(Arc::new(Field::new(self.name(), DataType::Date32, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.validate_types(&types)?;
        let scalar_result = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }
        let dates = cast(&args.args[0].to_array(rows)?, &DataType::Date32)?;
        let days = cast(&args.args[1].to_array(rows)?, &DataType::Int32)?;
        let dates = dates
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or_else(|| DataFusionError::Internal("DATE arithmetic expected DATE32".into()))?;
        let days = days.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
            DataFusionError::Internal("DATE arithmetic expected INT32 days".into())
        })?;

        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if dates.is_null(row) || days.is_null(row) {
                output.push(None);
                continue;
            }
            let date = dates.value(row);
            let days = days.value(row);
            let result = match self.operation {
                Operation::Add => date.checked_add(days),
                Operation::Subtract => date.checked_sub(days),
            }
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "{} result is outside the supported DATE range",
                    self.name()
                ))
            })?;
            output.push(Some(result));
        }
        let result = Arc::new(Date32Array::from(output)) as ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct LastDayFunction {
    signature: Signature,
}

impl LastDayFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    fn validate_type(data_type: &DataType) -> Result<()> {
        if matches!(
            data_type,
            DataType::Date32
                | DataType::Date64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Null
        ) {
            Ok(())
        } else {
            Err(DataFusionError::Plan(format!(
                "last_day expects a date or string, got {data_type}"
            )))
        }
    }
}

impl ScalarUDFImpl for LastDayFunction {
    fn name(&self) -> &str {
        "last_day"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [data_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "last_day requires exactly 1 argument, got {}",
                argument_types.len()
            )));
        };
        Self::validate_type(data_type)?;
        Ok(DataType::Date32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [field] = args.arg_fields.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "last_day requires exactly 1 argument, got {}",
                args.arg_fields.len()
            )));
        };
        Self::validate_type(field.data_type())?;
        Ok(Arc::new(Field::new("last_day", DataType::Date32, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "last_day expects one argument, got {}",
                args.args.len()
            )));
        };
        Self::validate_type(&input.data_type())?;
        let scalar_result = matches!(input, ColumnarValue::Scalar(_));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }
        let dates = cast(&input.to_array(rows)?, &DataType::Date32)?;
        let dates = dates
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or_else(|| DataFusionError::Internal("last_day expected DATE32".into()))?;
        let epoch =
            chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("the Unix epoch is a valid date");
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if dates.is_null(row) {
                output.push(None);
                continue;
            }
            use chrono::Datelike;
            let date = epoch
                .checked_add_signed(chrono::Duration::days(i64::from(dates.value(row))))
                .ok_or_else(|| {
                    DataFusionError::Execution("last_day date is out of range".into())
                })?;
            let first_of_next_month = date
                .with_day(1)
                .and_then(|date| date.checked_add_months(chrono::Months::new(1)))
                .ok_or_else(|| {
                    DataFusionError::Execution("last_day date is out of range".into())
                })?;
            let last_day = first_of_next_month
                .checked_sub_signed(chrono::Duration::days(1))
                .ok_or_else(|| {
                    DataFusionError::Execution("last_day date is out of range".into())
                })?;
            let days = last_day.num_days_from_ce() - epoch.num_days_from_ce();
            output.push(Some(days));
        }
        let result = Arc::new(Date32Array::from(output)) as ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}
