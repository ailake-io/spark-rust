//! Native Spark SQL `parse_url` and `try_parse_url` functions.
//!
//! Parsing is delegated to the Rust `url` crate's standards based URL parser.
//! Its WHATWG URL model is close to Spark's Java URL handling for common HTTP,
//! HTTPS, FTP, and file URLs, but it is not identical to `java.net.URL` for
//! malformed authorities, opaque/custom schemes, and normalization edge cases.

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use fancy_regex::Regex;
use std::sync::Arc;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Mode {
    Parse,
    TryParse,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ParseUrlFunction {
    mode: Mode,
    signature: Signature,
}

impl ParseUrlFunction {
    pub(crate) fn parse() -> Self {
        Self::new(Mode::Parse)
    }

    pub(crate) fn try_parse() -> Self {
        Self::new(Mode::TryParse)
    }

    fn new(mode: Mode) -> Self {
        Self {
            mode,
            signature: Signature::one_of(
                vec![TypeSignature::String(2), TypeSignature::String(3)],
                Volatility::Immutable,
            ),
        }
    }

    fn name(&self) -> &'static str {
        match self.mode {
            Mode::Parse => "parse_url",
            Mode::TryParse => "try_parse_url",
        }
    }
}

impl ScalarUDFImpl for ParseUrlFunction {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(2..=3).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "{} expects 2 or 3 arguments, got {}",
                self.name(),
                argument_types.len()
            )));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(DataFusionError::Plan(format!(
                "{} expects 2 or 3 arguments, got {}",
                self.name(),
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(2..=3).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "{} expects 2 or 3 arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }

        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        let should_fail = self.mode == Mode::Parse && ansi_enabled;
        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let mut strings = Vec::with_capacity(args.args.len());
        for argument in &args.args {
            let array = argument.to_array(rows)?;
            strings.push(cast(&array, &DataType::Utf8)?);
        }

        let url = strings[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("parse_url URL cast was not UTF8".into()))?;
        let part = strings[1]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("parse_url part cast was not UTF8".into()))?;
        let key = strings
            .get(2)
            .map(|array| {
                array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Internal("parse_url key cast was not UTF8".into())
                })
            })
            .transpose()?;

        let mut output = StringBuilder::new();
        for row in 0..rows {
            if url.is_null(row) || part.is_null(row) || key.is_some_and(|keys| keys.is_null(row)) {
                output.append_null();
                continue;
            }
            let key_value = key.map(|keys| keys.value(row));
            match extract(url.value(row), part.value(row), key_value) {
                Ok(Some(value)) => output.append_value(value),
                Ok(None) => output.append_null(),
                Err(error) if should_fail => {
                    return Err(DataFusionError::Execution(format!(
                        "[INVALID_URL] Invalid URL '{}': {error}. Use `try_parse_url` to tolerate invalid URL and return NULL instead. SQLSTATE: 22P02",
                        url.value(row)
                    )));
                }
                Err(_) => output.append_null(),
            }
        }

        let result: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn extract(
    value: &str,
    part: &str,
    key: Option<&str>,
) -> std::result::Result<Option<String>, String> {
    // Spark's three-argument evaluator only extracts a value for QUERY; for
    // any other part it returns NULL before evaluating the URL components.
    if key.is_some() && !part.eq_ignore_ascii_case("QUERY") {
        return Ok(None);
    }
    // Spark delegates to its URL evaluator, which parses an absolute URL.
    // Do not resolve relative references against a synthetic base: that would
    // accept inputs rejected by Spark's URL constructor.
    let parsed = Url::parse(value).map_err(|error| error.to_string())?;
    let component = match part.to_ascii_uppercase().as_str() {
        "AUTHORITY" => {
            let authority = parsed.authority();
            if authority.is_empty() {
                return Ok(None);
            }
            authority.to_owned()
        }
        "FILE" => file_part(value, &parsed),
        "HOST" => return Ok(parsed.host_str().map(str::to_owned)),
        "PATH" => return Ok(Some(path_part(value, &parsed))),
        "PROTOCOL" => parsed.scheme().to_owned(),
        "QUERY" => {
            return match key {
                Some(key) => query_value(parsed.query(), key),
                None => Ok(parsed.query().map(str::to_owned)),
            };
        }
        "REF" => return Ok(parsed.fragment().map(str::to_owned)),
        "USERINFO" => {
            if parsed.username().is_empty() {
                return Ok(None);
            }
            match parsed.password() {
                Some(password) => format!("{}:{password}", parsed.username()),
                None => parsed.username().to_owned(),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(component))
}

fn query_value(query: Option<&str>, key: &str) -> std::result::Result<Option<String>, String> {
    let Some(query) = query else {
        return Ok(None);
    };
    // Spark 4.3 compiles the supplied key directly into `(&|^){key}=([^&]*)`
    // and extracts capture group 2. Preserve that regex behavior: callers may
    // intentionally use a pattern such as `a.` to match several query keys.
    let pattern = Regex::new(&format!(r"(&|^){key}=([^&]*)"))
        .map_err(|error| format!("invalid parse_url query key pattern: {error}"))?;
    let captures = pattern
        .captures(query)
        .map_err(|error| format!("parse_url query key matching failed: {error}"))?;
    Ok(captures.and_then(|captures| captures.get(2).map(|value| value.as_str().to_owned())))
}

fn path_part(value: &str, parsed: &Url) -> String {
    // `url::Url` canonicalizes an authority URL with no path to `/`; Java's
    // URL#getPath returns the empty string in that case.
    if parsed.path() == "/" && absolute_url_has_empty_path(value) {
        String::new()
    } else {
        parsed.path().to_owned()
    }
}

fn file_part(value: &str, parsed: &Url) -> String {
    let mut file = path_part(value, parsed);
    if let Some(query) = parsed.query() {
        file.push('?');
        file.push_str(query);
    }
    file
}

fn absolute_url_has_empty_path(value: &str) -> bool {
    let Some(authority_start) = value.find("://").map(|index| index + 3) else {
        return false;
    };
    let after_authority = &value[authority_start..];
    match after_authority.find(['/', '?', '#']) {
        None => true,
        Some(index) => matches!(after_authority.as_bytes()[index], b'?' | b'#'),
    }
}
