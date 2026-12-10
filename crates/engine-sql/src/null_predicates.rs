//! Spark SQL `isnull` and `isnotnull` predicates.

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct NullPredicateFunction {
    name: &'static str,
    aliases: Vec<String>,
    is_not_null: bool,
    signature: Signature,
}

impl NullPredicateFunction {
    pub(crate) fn is_null() -> Self {
        Self::new("isnull", "is_null", false)
    }

    pub(crate) fn is_not_null() -> Self {
        Self::new("isnotnull", "is_not_null", true)
    }

    fn new(name: &'static str, alias: &'static str, is_not_null: bool) -> Self {
        Self {
            name,
            aliases: vec![alias.to_owned()],
            is_not_null,
            signature: Signature::one_of(vec![TypeSignature::Any(1)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NullPredicateFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name,
                argument_types.len()
            )));
        }
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name,
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name, DataType::Boolean, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects exactly one argument, got {}",
                self.name,
                args.args.len()
            )));
        };
        let scalar_result = matches!(input, ColumnarValue::Scalar(_));
        let arrays = ColumnarValue::values_to_arrays(std::slice::from_ref(input))?;
        let input = &arrays[0];
        let values = (0..input.len())
            .map(|row| {
                let is_null = input.data_type() == &DataType::Null || input.is_null(row);
                Some(is_null == !self.is_not_null)
            })
            .collect::<Vec<_>>();
        let output = Arc::new(BooleanArray::from(values)) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(
                output
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("null predicate builder produces booleans")
                    .value(0),
            ))))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
