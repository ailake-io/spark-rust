//! Spark's `sentences(str[, lang[, country]])`: splits text into sentences
//! and each sentence into words, returning `array<array<string>>`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListBuilder, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkSentences {
    signature: Signature,
}

impl SparkSentences {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// Spark's `ArrayType(ArrayType(StringType, false), false)`: no NULL words
/// or sentences.
fn inner_list() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, false)))
}

fn outer_field() -> Arc<Field> {
    Arc::new(Field::new_list_field(inner_list(), false))
}

/// ponytail: approximates Java's BreakIterator (sentence ends at . ! ?,
/// words are runs of letters/digits/apostrophes); locale is ignored.
fn split_sentences(text: &str) -> Vec<Vec<String>> {
    let mut sentences = Vec::new();
    let mut words = Vec::new();
    let mut word = String::new();
    for character in text.chars() {
        if character.is_alphanumeric() || character == '\'' {
            word.push(character);
            continue;
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        if matches!(character, '.' | '!' | '?') && !words.is_empty() {
            sentences.push(std::mem::take(&mut words));
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    if !words.is_empty() {
        sentences.push(words);
    }
    sentences
}

impl ScalarUDFImpl for SparkSentences {
    fn name(&self) -> &str {
        "sentences"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(1..=3).contains(&arg_types.len()) {
            return plan_err!("sentences expects 1 to 3 arguments");
        }
        Ok(vec![DataType::Utf8; arg_types.len()])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(outer_field()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let text = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let words = Arc::new(Field::new_list_field(DataType::Utf8, false));
        let mut builder =
            ListBuilder::new(ListBuilder::new(StringBuilder::new()).with_field(words))
                .with_field(outer_field());
        for row in 0..text.len() {
            if text.is_null(row) {
                builder.append_null();
                continue;
            }
            for sentence in split_sentences(text.value(row)) {
                for word in sentence {
                    builder.values().values().append_value(word);
                }
                builder.values().append(true);
            }
            builder.append(true);
        }
        let array: ArrayRef = Arc::new(builder.finish());
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}
