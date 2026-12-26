//! Spark `reflect` / `java_method` / `try_reflect`.
//!
//! With a JVM bridge (the hook set by the server) any public static method
//! runs as Spark's `CallMethodViaReflection` does. Without one only the
//! documented Java surface is supported (`java.util.UUID.randomUUID`,
//! `java.util.UUID.fromString`, `java.net.URLDecoder.decode`); anything
//! else is an execution error, or NULL for `try_reflect`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// Calls `class.method` once per row of `args` through a JVM:
/// `(class, method, try_mode, args) -> one string column`. The error
/// `class_missing` / `method_missing` is Spark's analysis error;
/// `unavailable` falls back to the built-in methods.
pub type ReflectHook =
    dyn Fn(&str, &str, bool, datafusion::arrow::record_batch::RecordBatch) -> std::result::Result<ArrayRef, String>
        + Send
        + Sync;

static REFLECT_HOOK: std::sync::OnceLock<Box<ReflectHook>> = std::sync::OnceLock::new();

/// Installs the JVM call behind `reflect` (once per process).
pub fn set_reflect_hook(hook: Box<ReflectHook>) {
    let _ = REFLECT_HOOK.set(hook);
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkReflectFunction {
    name: &'static str,
    try_mode: bool,
    /// False for a restricted session: never calls the JVM hook.
    jvm: bool,
    signature: Signature,
}

/// `reflect`, `java_method` and `try_reflect` that never reach the JVM
/// (a restricted session's), to register over the built-in ones.
pub fn reflect_without_jvm() -> Vec<datafusion::logical_expr::ScalarUDF> {
    ["reflect", "java_method", "try_reflect"]
        .into_iter()
        .map(|name| {
            let mut f = SparkReflectFunction::new(name, name == "try_reflect");
            f.jvm = false;
            datafusion::logical_expr::ScalarUDF::new_from_impl(f)
        })
        .collect()
}

impl SparkReflectFunction {
    pub(crate) fn reflect() -> Self {
        Self::new("reflect", false)
    }

    pub(crate) fn try_reflect() -> Self {
        Self::new("try_reflect", true)
    }

    fn new(name: &'static str, try_mode: bool) -> Self {
        Self { name, try_mode, jvm: true, signature: Signature::variadic_any(Volatility::Volatile) }
    }

    fn name_for(&self) -> &'static str {
        self.name
    }
}

/// Spark's analysis errors of `reflect`, raised when it first runs.
fn mismatch(display: &str, detail: String) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[DATATYPE_MISMATCH.{detail}. SQLSTATE: 42K09",
        detail = detail.replacen(' ', &format!(" Cannot resolve \"{display}\" due to data type mismatch: "), 1)
    ))
}

fn ordinal(index: usize) -> String {
    match index {
        0 => "first".into(),
        1 => "second".into(),
        2 => "third".into(),
        _ => format!("{}th", index + 1),
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// The argument types Spark's reflect accepts (its typeMapping).
fn accepted(data_type: &DataType) -> bool {
    is_string(data_type)
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Null
        )
}

fn random_uuid() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| DataFusionError::Execution(format!("no randomness for UUID: {error}")))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format_uuid(&bytes))
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

/// Mirrors `java.util.UUID.fromString`: five dash-separated hex numbers
/// assembled with wrapping 64-bit shifts, rendered canonically.
fn uuid_from_string(input: &str) -> Result<String> {
    let parts: Vec<&str> = input.split('-').collect();
    if parts.len() != 5 {
        return Err(DataFusionError::Execution(format!(
            "Invalid UUID string: {input}"
        )));
    }
    let parse = |part: &str| -> Result<i64> {
        let hex = part.strip_prefix('+').unwrap_or(part);
        i64::from_str_radix(hex, 16)
            .map_err(|_| DataFusionError::Execution(format!("Invalid UUID string: {input}")))
    };
    let numbers: Vec<i64> = parts
        .iter()
        .map(|part| parse(part))
        .collect::<Result<_>>()?;
    let most_significant = (numbers[0] << 32) | (numbers[1] << 16) | numbers[2];
    let least_significant = (numbers[3] << 48) | numbers[4];
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&most_significant.to_be_bytes());
    bytes[8..].copy_from_slice(&least_significant.to_be_bytes());
    Ok(format_uuid(&bytes))
}

/// Mirrors `java.net.URLDecoder.decode` (application/x-www-form-urlencoded
/// decoding with UTF-8 bytes). Malformed `%` escapes are errors.
fn url_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut decoded: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err(DataFusionError::Execution(format!(
                        "URLDecoder: incomplete trailing escape (%) pattern: {input}"
                    )));
                }
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
                let byte = u8::from_str_radix(hex, 16).map_err(|_| {
                    DataFusionError::Execution(format!(
                        "URLDecoder: illegal hex characters in escape (%) pattern: {input}"
                    ))
                })?;
                decoded.push(byte);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&decoded).into_owned())
}

fn invoke_reflect(
    try_mode: bool,
    class: &str,
    method: &str,
    args: &[Option<String>],
) -> Result<Option<String>> {
    let outcome = match (class, method) {
        ("java.util.UUID", "randomUUID") if args.is_empty() => random_uuid().map(Some),
        ("java.util.UUID", "fromString") if args.len() == 1 => match &args[0] {
            Some(value) => uuid_from_string(value).map(Some),
            None => Err(DataFusionError::Execution(
                "UUID.fromString requires a non-null argument".into(),
            )),
        },
        ("java.net.URLDecoder", "decode") if args.len() == 1 || args.len() == 2 => {
            if let Some(Some(charset)) = args.get(1) {
                if !charset.eq_ignore_ascii_case("UTF-8") && !charset.eq_ignore_ascii_case("UTF8") {
                    return Err(DataFusionError::Execution(format!(
                        "URLDecoder: unsupported charset {charset}"
                    )));
                }
            }
            match &args[0] {
                Some(value) => url_decode(value).map(Some),
                None => Err(DataFusionError::Execution(
                    "URLDecoder.decode requires a non-null argument".into(),
                )),
            }
        }
        _ => Err(DataFusionError::Execution(format!(
            "reflect: unsupported class/method without a JVM: {class}.{method}"
        ))),
    };
    match outcome {
        Ok(value) => Ok(value),
        Err(_error) if try_mode => Ok(None),
        Err(error) => Err(error),
    }
}

impl ScalarUDFImpl for SparkReflectFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() < 2 {
            return Err(DataFusionError::Execution(format!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires > 1 parameters but the actual number is {}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605",
                self.name(),
                args.args.len()
            )));
        }
        // Each argument as Spark shows it: a literal's value, else the expression's name.
        let shown: Vec<String> = args
            .args
            .iter()
            .zip(&args.arg_fields)
            .map(|(arg, field)| match arg {
                ColumnarValue::Scalar(value) if value.is_null() && value.data_type() == DataType::Null => "NULL".to_owned(),
                ColumnarValue::Scalar(value) if value.is_null() => {
                    format!("CAST(NULL AS {})", crate::spark_error_sql::type_sql(&value.data_type()))
                }
                ColumnarValue::Scalar(value) => value.to_string(),
                ColumnarValue::Array(_) => field.name().clone(),
            })
            .collect();
        let display = format!("{}({})", self.name(), shown.join(", "));
        for (index, input) in ["class", "method"].iter().enumerate() {
            let foldable_string = matches!(&args.args[index], ColumnarValue::Scalar(v) if is_string(&v.data_type()) && !v.is_null());
            if !foldable_string {
                return Err(mismatch(
                    &display,
                    format!(
                        "NON_FOLDABLE_INPUT] the input `{input}` should be a foldable \"STRING\" expression; however, got \"{}\"",
                        shown[index]
                    ),
                ));
            }
        }
        for (index, field) in args.arg_fields.iter().enumerate().skip(2) {
            if !accepted(field.data_type()) {
                return Err(mismatch(
                    &display,
                    format!(
                        "UNEXPECTED_INPUT_TYPE] The {} parameter requires the (\"BOOLEAN\" or \"TINYINT\" or \"SMALLINT\" or \"INT\" or \"BIGINT\" or \"FLOAT\" or \"DOUBLE\" or \"STRING\") type, however \"{}\" has the type \"{}\"",
                        ordinal(index),
                        shown[index],
                        crate::spark_error_sql::type_sql(field.data_type())
                    ),
                ));
            }
        }
        if let Some(hook) = REFLECT_HOOK.get().filter(|_| self.jvm) {
            let scalar_value = |index: usize| match &args.args[index] {
                ColumnarValue::Scalar(v) => v.to_string(),
                ColumnarValue::Array(_) => String::new(),
            };
            let (class, method) = (scalar_value(0), scalar_value(1));
            let mut fields = Vec::new();
            let mut columns = Vec::new();
            for (index, arg) in args.args.iter().enumerate().skip(2) {
                let mut column = arg.to_array(args.number_rows)?;
                if matches!(column.data_type(), DataType::Utf8View | DataType::LargeUtf8 | DataType::Null) {
                    let target = if column.data_type() == &DataType::Null { DataType::Utf8 } else { DataType::Utf8 };
                    column = cast(&column, &target)?;
                }
                fields.push(datafusion::arrow::datatypes::Field::new(format!("_{index}"), column.data_type().clone(), true));
                columns.push(column);
            }
            let batch = datafusion::arrow::record_batch::RecordBatch::try_new_with_options(
                Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
                columns,
                &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(args.number_rows)),
            )?;
            match hook(&class, &method, self.try_mode, batch) {
                Ok(array) => {
                    let all_scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
                    return if all_scalar && array.len() == 1 {
                        ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
                    } else {
                        Ok(ColumnarValue::Array(array))
                    };
                }
                Err(error) if error == "class_missing" => {
                    return Err(mismatch(&display, format!("UNEXPECTED_CLASS_TYPE] class {class} not found")));
                }
                Err(error) if error == "method_missing" => {
                    return Err(mismatch(
                        &display,
                        format!(
                            "UNEXPECTED_STATIC_METHOD] cannot find a static method {method} that matches the argument types in {class}"
                        ),
                    ));
                }
                Err(error) if error == "unavailable" => {}
                Err(error) => return Err(DataFusionError::Execution(error)),
            }
        }
        let mut arrays: Vec<StringArray> = Vec::with_capacity(args.args.len());
        for argument in &args.args {
            let array = cast(&argument.to_array(args.number_rows)?, &DataType::Utf8)?;
            arrays.push(array.as_string::<i32>().clone());
        }
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let mut builder = StringBuilder::new();
        for row in 0..arrays[0].len() {
            if arrays[0].is_null(row) || arrays[1].is_null(row) {
                if self.try_mode {
                    builder.append_null();
                    continue;
                }
                return Err(DataFusionError::Execution(format!(
                    "{} class and method name must not be null",
                    self.name()
                )));
            }
            let call_args: Vec<Option<String>> = arrays[2..]
                .iter()
                .map(|array| {
                    if array.is_null(row) {
                        None
                    } else {
                        Some(array.value(row).to_owned())
                    }
                })
                .collect();
            let outcome = invoke_reflect(
                self.try_mode,
                arrays[0].value(row),
                arrays[1].value(row),
                &call_args,
            )?;
            match outcome {
                Some(value) => builder.append_value(value),
                None => builder.append_null(),
            }
        }
        let array: ArrayRef = Arc::new(builder.finish());
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

/// `java_method` is Spark's alias of `reflect`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkJavaMethodFunction {
    inner: SparkReflectFunction,
}

impl SparkJavaMethodFunction {
    pub(crate) fn new() -> Self {
        Self {
            inner: SparkReflectFunction::new("java_method", false),
        }
    }
}

impl ScalarUDFImpl for SparkJavaMethodFunction {
    fn name(&self) -> &str {
        "java_method"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}
