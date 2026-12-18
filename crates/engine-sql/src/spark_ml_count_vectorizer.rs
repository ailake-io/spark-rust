//! Worker scalar expression for Spark ML `CountVectorizerModel`.

use crate::spark_ml_max_abs_scaler::{vector_array, vector_udt_fields, vector_udt_type};
use datafusion::arrow::array::Array;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::CountVectorizerModel;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CountVectorizerFunction {
    signature: Signature,
}

impl CountVectorizerFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CountVectorizerFunction {
    fn name(&self) -> &str {
        "spark_ml_count_vectorizer"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_count_vectorizer expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_count_vectorizer expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_count_vectorizer expects 2 arguments, got {}",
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
        let fields = vector_udt_fields();
        if rows == 0 {
            return Ok(ColumnarValue::Array(vector_array(&[], fields)?));
        }

        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let input = cast(&args.args[0].to_array(rows)?, &list_type)?;
        let input = input
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("CountVectorizer input must be array<string>".into())
            })?;
        let params_json = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let params_json = params_json
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("CountVectorizer parameters were not UTF8".into())
            })?;
        let parameter_row = (0..rows)
            .find(|row| !params_json.is_null(*row))
            .ok_or_else(|| {
                DataFusionError::Execution("CountVectorizer parameters are null".into())
            })?;
        let params: serde_json::Value = serde_json::from_str(params_json.value(parameter_row))
            .map_err(|error| {
                DataFusionError::Execution(format!("invalid CountVectorizer parameters: {error}"))
            })?;
        let vocabulary: Vec<String> = serde_json::from_value(params["vocabulary"].clone())
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let min_tf = params["min_tf"]
            .as_str()
            .and_then(|value| value.parse::<f64>().ok())
            .ok_or_else(|| DataFusionError::Execution("invalid CountVectorizer minTF".into()))?;
        let binary = params["binary"]
            .as_bool()
            .ok_or_else(|| DataFusionError::Execution("invalid CountVectorizer binary".into()))?;
        let model = CountVectorizerModel::new(vocabulary)
            .and_then(|model| model.with_min_tf(min_tf))
            .map_err(|error| DataFusionError::Execution(error.to_string()))?
            .with_binary(binary);
        let mut documents = Vec::with_capacity(rows);
        for row in 0..rows {
            if input.is_null(row) {
                return Err(DataFusionError::Execution(
                    "CountVectorizer input array is null".into(),
                ));
            }
            let values = input.value(row);
            let values = values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("CountVectorizer tokens must be string".into())
                })?;
            documents.push(
                values
                    .iter()
                    .map(|value| value.map(str::to_owned))
                    .collect(),
            );
        }
        let scaled = model
            .transform_nullable_batch(&documents)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?
            .into_iter()
            .map(Some)
            .collect::<Vec<_>>();
        let output = vector_array(&scaled, fields)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
