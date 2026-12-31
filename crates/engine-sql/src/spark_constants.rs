//! Zero-argument Spark functions with a session-constant value: `e()`, the
//! catalog/namespace functions and the user functions.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct ConstantFunction {
    name: &'static str,
    aliases: Vec<String>,
    value: ScalarValue,
    signature: Signature,
}

impl ScalarUDFImpl for ConstantFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.value.data_type())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<Arc<Field>> {
        // `spark_partition_id()` is always non-nullable INT in Spark 4.3.0.
        let nullable = self.name != "spark_partition_id";
        Ok(Arc::new(Field::new(
            self.name,
            self.value.data_type(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.value.clone()))
    }
}

fn constant(name: &'static str, aliases: &[&str], value: ScalarValue) -> ScalarUDF {
    ScalarUDF::new_from_impl(ConstantFunction {
        name,
        aliases: aliases.iter().map(|alias| (*alias).to_owned()).collect(),
        value,
        signature: Signature::nullary(Volatility::Stable),
    })
}

/// Spark's `current_user()` is the JVM `user.name`, i.e. the OS user.
fn os_user() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default()
}

pub(crate) fn functions() -> Vec<ScalarUDF> {
    let text = |value: &str| ScalarValue::Utf8(Some(value.to_owned()));
    vec![
        constant("e", &[], ScalarValue::Float64(Some(std::f64::consts::E))),
        constant("current_catalog", &[], text("spark_catalog")),
        constant("current_user", &["user", "session_user"], text(&os_user())),
        // ponytail: local execution is single-partition for these functions.
        constant("spark_partition_id", &[], ScalarValue::Int32(Some(0))),
    ]
    .into_iter()
    .chain(namespace_functions("default"))
    .collect()
}

/// `current_database()`/`current_schema()` and `current_path()` for the
/// session's current database; re-registered on `USE db`.
pub fn namespace_functions(database: &str) -> Vec<ScalarUDF> {
    let text = |value: String| ScalarValue::Utf8(Some(value));
    vec![
        constant("current_database", &["current_schema"], text(database.to_owned())),
        constant(
            "current_path",
            &[],
            text(format!("system.builtin,system.session,spark_catalog.{database}")),
        ),
    ]
}
