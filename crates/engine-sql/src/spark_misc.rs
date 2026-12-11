//! Spark miscellaneous scalar functions with no file-source state in the
//! local engine: `input_file_name`, `input_file_block_length`,
//! `input_file_block_start`, `monotonically_increasing_id` and `collation`.
//!
//! ponytail: without a scan source Spark reports an empty file name and
//! -1 block boundaries; the local SQL layer does not track which file a
//! row came from, so these constants are returned unconditionally.
//! `monotonically_increasing_id` numbers rows within each batch (Spark
//! numbers per partition); multi-batch inputs restart at 0.
//! `collation(x)` without an explicit COLLATE returns the default binary
//! collation; an explicit `x COLLATE name` needs an AST rewrite (pending).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConstantScalar {
    name: &'static str,
    value: ScalarValue,
    signature: Signature,
}

impl ConstantScalar {
    fn new(name: &'static str, value: ScalarValue) -> Self {
        Self {
            name,
            value,
            signature: Signature::nullary(Volatility::Immutable),
        }
    }

    pub(crate) fn input_file_name() -> Self {
        Self::new("input_file_name", ScalarValue::Utf8(Some(String::new())))
    }

    pub(crate) fn input_file_block_length() -> Self {
        Self::new("input_file_block_length", ScalarValue::Int64(Some(-1)))
    }

    pub(crate) fn input_file_block_start() -> Self {
        Self::new("input_file_block_start", ScalarValue::Int64(Some(-1)))
    }
}

impl ScalarUDFImpl for ConstantScalar {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.value.data_type())
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.value.clone()))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MonotonicId {
    signature: Signature,
}

impl MonotonicId {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::nullary(Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for MonotonicId {
    fn name(&self) -> &str {
        "monotonically_increasing_id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mut builder = Int64Builder::new();
        for row in 0..args.number_rows {
            builder.append_value(row as i64);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollationFunction {
    signature: Signature,
}

impl CollationFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollationFunction {
    fn name(&self) -> &str {
        "collation"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let values = ColumnarValue::values_to_arrays(&args.args)?;
        let input = &values[0];
        let mut builder = StringBuilder::new();
        for row in 0..input.len() {
            if input.is_null(row) {
                builder.append_null();
            } else {
                builder.append_value("SYSTEM.BUILTIN.UTF8_BINARY");
            }
        }
        let array: ArrayRef = Arc::new(builder.finish());
        if matches!(args.args[0], ColumnarValue::Scalar(_)) {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}
