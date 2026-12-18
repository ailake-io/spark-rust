//! Worker-registered native expression for Spark ML NGram.

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, ListArray, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::NGram;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct NGramFunction {
    signature: Signature,
}

impl NGramFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NGramFunction {
    fn name(&self) -> &str {
        "spark_ml_ngram"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_ngram expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            false,
        ))))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_ngram expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(
                &args
                    .arg_fields
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect::<Vec<_>>(),
            )?,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_ngram expects 2 arguments, got {}",
                args.args.len()
            )));
        }

        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let input = cast(&args.args[0].to_array(rows)?, &list_type)?;
        let n = cast(&args.args[1].to_array(rows)?, &DataType::Int32)?;
        let input = input
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("NGram input was not a list".into()))?;
        let n = n
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("NGram n was not INT".into()))?;
        let item_field = Arc::new(Field::new("item", DataType::Utf8, false));
        let mut output = ListBuilder::new(StringBuilder::new()).with_field(item_field);

        for row in 0..rows {
            if input.is_null(row) || n.is_null(row) {
                output.append(false);
                continue;
            }
            let n_value = usize::try_from(n.value(row)).map_err(|_| {
                DataFusionError::Execution(format!(
                    "NGram n must be greater than zero, received {}",
                    n.value(row)
                ))
            })?;
            let ngram = NGram::new()
                .with_n(n_value)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            let values = input.value(row);
            let strings = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("NGram input must be array<string>".into())
                })?;
            let tokens = strings
                .iter()
                .map(|token| token.map(str::to_owned))
                .collect::<Vec<_>>();
            let grams = ngram
                .transform_nullable(Some(&tokens))
                .ok_or_else(|| DataFusionError::Internal("NGram returned a null array".into()))?;
            for gram in grams {
                output.values().append_value(gram);
            }
            output.append(true);
        }

        let result: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}
