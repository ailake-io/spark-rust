//! Spark's `initcap`: unlike DataFusion's, words start only after a space
//! and letters get Unicode title case.

use datafusion::arrow::array::{Array, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct InitcapFunction {
    signature: Signature,
}

impl InitcapFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::string(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for InitcapFunction {
    fn name(&self) -> &str {
        "initcap"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "initcap expects one argument".into(),
            ));
        };
        let scalar = matches!(input, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let mut output = StringBuilder::new();
        let input = input.clone().cast_to(&DataType::Utf8, None)?.into_array(rows)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("initcap input is not STRING".into()))?;
        for value in input.iter() {
            output.append_option(value.map(initcap));
        }
        let output = output.finish();
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}

/// Spark's `initcap`: each space-separated word gets its first character
/// in title case and the rest in lower case (String.toLowerCase, so a
/// word-final sigma is `ς`).
fn initcap(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for (index, word) in text.split(' ').enumerate() {
        if index > 0 {
            out.push(' ');
        }
        let Some(first) = word.chars().next() else {
            continue;
        };
        title_case(first, &mut out);
        // Only sigma lowercases by context, and both of its forms have
        // the same length, so the first character's lowercase length holds.
        let skip = first.to_lowercase().map(char::len_utf8).sum::<usize>();
        out.push_str(&word.to_lowercase()[skip..]);
    }
    out
}

/// Unicode title case: the upper case with its expansion lowercased
/// (`ß` -> `Ss`, `ﬁ` -> `Fi`), except for the characters with a title form
/// of their own.
// ponytail: Greek iota-subscript letters with accents (U+1FB2, U+1FB4…)
// still follow the upper-case rule; add them to the table if they matter.
fn title_case(ch: char, out: &mut String) {
    let code = u32::from(ch);
    let own = match code {
        0x01C4..=0x01C6 => Some(0x01C5),
        0x01C7..=0x01C9 => Some(0x01C8),
        0x01CA..=0x01CC => Some(0x01CB),
        0x01F1..=0x01F3 => Some(0x01F2),
        0x1F80..=0x1FAF => Some(code | 0x8),
        0x1FB3 | 0x1FBC => Some(0x1FBC),
        0x1FC3 | 0x1FCC => Some(0x1FCC),
        0x1FF3 | 0x1FFC => Some(0x1FFC),
        _ => None,
    };
    if let Some(title) = own.and_then(char::from_u32) {
        out.push(title);
        return;
    }
    if ch == 'ŉ' {
        out.push_str("ʼN");
        return;
    }
    let mut upper = ch.to_uppercase();
    if let Some(first) = upper.next() {
        out.push(first);
        out.extend(upper.flat_map(char::to_lowercase));
    }
}

#[cfg(test)]
mod tests {
    use super::initcap;

    #[test]
    fn initcap_matches_spark() {
        for (input, expected) in [
            ("hello WORLD foo-bar", "Hello World Foo-bar"),
            ("o'neil a\tb", "O'neil A\tb"),
            ("  x", "  X"),
            ("ßa ǆa ﬀa", "Ssa ǅa Ffa"),
            ("aİ İa", "Ai̇ İa"),
            ("ΑΣ ΑΣΑ", "Ας Ασα"),
            ("ᾳa ŉa", "ᾼa ʼNa"),
            ("", ""),
        ] {
            assert_eq!(initcap(input), expected, "{input}");
        }
    }
}
