//! Add Spark's zero-argument form of `unix_timestamp` while delegating the
//! date/string forms to the registered DataFusion provider.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility,
};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) struct SparkUnixTimestampFunction {
    signature: Signature,
    fallback: ScalarUDF,
}

impl SparkUnixTimestampFunction {
    pub(crate) fn new(fallback: ScalarUDF) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Nullary,
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                ],
                Volatility::Stable,
            ),
            fallback,
        }
    }
}

impl std::fmt::Debug for SparkUnixTimestampFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SparkUnixTimestampFunction")
            .field("signature", &self.signature)
            .field("fallback", &self.fallback.name())
            .finish()
    }
}

impl PartialEq for SparkUnixTimestampFunction {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature && self.fallback.name() == other.fallback.name()
    }
}

impl Eq for SparkUnixTimestampFunction {}

impl Hash for SparkUnixTimestampFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
        self.fallback.name().hash(state);
    }
}

impl ScalarUDFImpl for SparkUnixTimestampFunction {
    fn name(&self) -> &str {
        "unix_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.is_empty() {
            Ok(DataType::Int64)
        } else {
            self.fallback.return_type(argument_types)
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.is_empty() {
            Ok(Arc::new(Field::new(
                "unix_timestamp",
                DataType::Int64,
                false,
            )))
        } else {
            self.fallback.return_field_from_args(args)
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !args.args.is_empty() {
            return self.fallback.invoke_with_args(args);
        }
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "unix_timestamp is before the Unix epoch: {error}"
                ))
            })?
            .as_secs();
        let seconds = i64::try_from(seconds)
            .map_err(|_| DataFusionError::Execution("unix_timestamp out of range".into()))?;
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(seconds))))
    }
}
