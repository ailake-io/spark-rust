//! Zero-argument Spark functions with a session-constant value: `e()`, the
//! catalog/namespace functions and the user functions.
//!
//! ponytail: the engine has no `USE`, so the namespace is always Spark's
//! default `spark_catalog`.`default`; track it here once `USE` exists.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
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
        constant("current_database", &["current_schema"], text("default")),
        constant("current_user", &["user", "session_user"], text(&os_user())),
        // ponytail: no `USE` yet, so the namespace path is always Spark's default.
        constant(
            "current_path",
            &[],
            text("system.builtin,system.session,spark_catalog.default"),
        ),
        // ponytail: local execution is single-partition for these functions.
        constant("spark_partition_id", &[], ScalarValue::Int32(Some(0))),
    ]
}
