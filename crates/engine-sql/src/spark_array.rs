//! Spark `array(...)` element coercion. DataFusion's type union widens
//! DECIMAL with FLOAT/DOUBLE to DECIMAL, which cannot hold NaN or large
//! doubles; Spark's `findWiderTypeForTwo` picks DOUBLE instead. Struct
//! elements differing only in field nullability get one type.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_spark::function::array::spark_array::SparkArray;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkArrayFunction {
    inner: SparkArray,
}

impl SparkArrayFunction {
    pub(crate) fn new() -> Self {
        Self {
            inner: SparkArray::new(),
        }
    }
}

impl ScalarUDFImpl for SparkArrayFunction {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    /// Spark's `containsNull`: whether any element may be NULL.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let contains_null = args.arg_fields.iter().any(|field| field.is_nullable());
        let field = self.inner.return_field_from_args(args)?;
        let DataType::List(element) = field.data_type() else {
            return Ok(field);
        };
        if element.is_nullable() == contains_null {
            return Ok(field);
        }
        let element = Arc::new(element.as_ref().clone().with_nullable(contains_null));
        Ok(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(DataType::List(element)),
        ))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let declared = args.return_field.data_type().clone();
        // GEOMETRY(0) and GEOMETRY(4326) differ only in field metadata, so
        // DataFusion drops the cast to GEOMETRY(ANY): retag them here.
        if let DataType::List(element) = &declared {
            if crate::spark_geo::geo_type_info(element.data_type()).is_some() {
                for arg in &mut args.args {
                    *arg = crate::spark_nullability::conform(arg.clone(), element.data_type())?;
                }
            }
        }
        crate::spark_nullability::conform(self.inner.invoke_with_args(args)?, &declared)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let has_string = arg_types.iter().any(DataType::is_string);
        let has_numeric = arg_types.iter().any(DataType::is_numeric);
        let has_float = arg_types.iter().any(DataType::is_floating);
        let has_decimal = arg_types
            .iter()
            .any(|t| matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..)));
        let mut types = if has_string && has_numeric {
            let target = if has_float || has_decimal {
                DataType::Float64
            } else {
                // Spark's ANSI array coercion promotes STRING + integral to
                // BIGINT, even when the integral literal is narrower.
                DataType::Int64
            };
            self.inner.coerce_types(&vec![target; arg_types.len()])?
        } else if !(has_float && has_decimal) {
            self.inner.coerce_types(arg_types)?
        } else {
            let widened = arg_types
                .iter()
                .map(|data_type| match data_type {
                    DataType::Decimal128(..) | DataType::Decimal256(..) => DataType::Float64,
                    other if other.is_floating() => DataType::Float64,
                    other => other.clone(),
                })
                .collect::<Vec<_>>();
            self.inner.coerce_types(&widened)?
        };
        crate::spark_nullability::unify_struct_nullability(&mut types);
        Ok(types)
    }
}
