//! Native Spark SQL trim family with Spark's trim-character-set semantics.

use datafusion::arrow::array::{
    Array, BinaryArray, BinaryBuilder, LargeBinaryArray, LargeBinaryBuilder, LargeStringArray,
    LargeStringBuilder, StringArray, StringBuilder, StringViewArray, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TrimFunction {
    name: &'static str,
    direction: TrimDirection,
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) enum TrimDirection {
    Both,
    Leading,
    Trailing,
}

impl TrimFunction {
    pub(crate) fn new(name: &'static str, direction: TrimDirection) -> Self {
        Self {
            name,
            direction,
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for TrimFunction {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [set, source] if self.trim_set_first() => {
                self.output_type(&[source.clone(), set.clone()])
            }
            _ => self.output_type(types),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let source = args.arg_fields.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} expects one or two strings", self.name))
        })?;
        Ok(Arc::new(Field::new(
            self.name,
            self.return_type(&types)?,
            source.is_nullable()
                || source.data_type() == &DataType::Null
                || args.arg_fields.get(1).is_some_and(|field| {
                    field.is_nullable() || field.data_type() == &DataType::Null
                }),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.as_slice() {
            [source] => self.invoke_values(source, None, args.number_rows),
            [trim_set, source] if self.trim_set_first() => {
                self.invoke_values(source, Some(trim_set), args.number_rows)
            }
            [source, trim_set] => self.invoke_values(source, Some(trim_set), args.number_rows),
            _ => Err(DataFusionError::Execution(format!(
                "{} expects one or two strings",
                self.name
            ))),
        }
    }
}

impl TrimFunction {
    /// Spark's `trim`/`ltrim`/`rtrim` take `(trimStr, srcStr)` (as the
    /// `TRIM(... FROM ...)` syntax and PySpark pass them); `btrim` takes
    /// `(str, trimStr)`.
    fn trim_set_first(&self) -> bool {
        self.name != "btrim"
    }

    /// The output type for `types` in (source, optional trim set) order.
    fn output_type(&self, types: &[DataType]) -> Result<DataType> {
        if !(types.len() == 1 || types.len() == 2) {
            return Err(DataFusionError::Plan(format!(
                "{} expects one or two strings",
                self.name
            )));
        }
        let source = &types[0];
        if types.len() == 2
            && !matches!(
                types[1],
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            )
            && !(self.name == "btrim"
                && matches!(types[1], DataType::Binary | DataType::LargeBinary))
        {
            return Err(DataFusionError::Plan(format!(
                "{} trim set must be STRING, got {}",
                self.name, types[1]
            )));
        }
        match source {
            DataType::Utf8 | DataType::Null => Ok(DataType::Utf8),
            DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
            DataType::Utf8View => Ok(DataType::Utf8View),
            // Spark trims the bytes but returns STRING.
            DataType::Binary if self.name == "btrim" => Ok(DataType::Utf8),
            DataType::LargeBinary if self.name == "btrim" => Ok(DataType::LargeUtf8),
            other => Err(DataFusionError::Plan(format!(
                "{} expects STRING, got {other}",
                self.name
            ))),
        }
    }

    fn invoke_values(
        &self,
        a: &ColumnarValue,
        b: Option<&ColumnarValue>,
        rows: usize,
    ) -> Result<ColumnarValue> {
        let (source, set) = (a, b);
        let source_type = source.data_type();
        let set_type = set.map(ColumnarValue::data_type);
        let types = match &set_type {
            Some(data_type) => vec![source_type.clone(), data_type.clone()],
            None => vec![source_type.clone()],
        };
        let output_type = self.output_type(&types)?;
        let src = source.clone().into_array(rows)?;
        let mut set_array = set.map(|v| v.clone().into_array(rows)).transpose()?;
        if source_type == DataType::Null || set_type == Some(DataType::Null) {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, rows),
            ));
        }
        if let Some(array) = set_array.take() {
            set_array = Some(if array.data_type() == &source_type {
                array
            } else {
                datafusion::arrow::compute::cast(&array, &source_type)?
            });
        }
        let default = " ";
        let output: datafusion::arrow::array::ArrayRef = match source_type {
            DataType::Binary => {
                let src = src.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
                    DataFusionError::Internal("btrim received invalid Binary array".into())
                })?;
                let set = set_array
                    .as_ref()
                    .map(|a| {
                        a.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
                            DataFusionError::Internal(
                                "btrim received invalid Binary trim set".into(),
                            )
                        })
                    })
                    .transpose()?;
                let mut out = BinaryBuilder::new();
                for i in 0..src.len() {
                    if src.is_null(i) || set.is_some_and(|s| s.is_null(i)) {
                        out.append_null();
                    } else {
                        out.append_value(trim_bytes(
                            src.value(i),
                            set.map_or(&b" "[..], |s| s.value(i)),
                            &self.direction,
                        ));
                    }
                }
                Arc::new(out.finish()) as _
            }
            DataType::LargeBinary => {
                let src = src
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("btrim received invalid LargeBinary array".into())
                    })?;
                let set = set_array
                    .as_ref()
                    .map(|a| {
                        a.as_any()
                            .downcast_ref::<LargeBinaryArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "btrim received invalid LargeBinary trim set".into(),
                                )
                            })
                    })
                    .transpose()?;
                let mut out = LargeBinaryBuilder::new();
                for i in 0..src.len() {
                    if src.is_null(i) || set.is_some_and(|s| s.is_null(i)) {
                        out.append_null();
                    } else {
                        out.append_value(trim_bytes(
                            src.value(i),
                            set.map_or(&b" "[..], |s| s.value(i)),
                            &self.direction,
                        ));
                    }
                }
                Arc::new(out.finish()) as _
            }
            DataType::Utf8 => {
                let src = src.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Internal("trim received invalid Utf8 array".into())
                })?;
                let set = set_array
                    .as_ref()
                    .map(|a| {
                        a.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                            DataFusionError::Internal("trim received invalid Utf8 trim set".into())
                        })
                    })
                    .transpose()?;
                let mut out = StringBuilder::new();
                for i in 0..src.len() {
                    if src.is_null(i) || set.is_some_and(|s| s.is_null(i)) {
                        out.append_null();
                    } else {
                        out.append_value(trim_value(
                            src.value(i),
                            set.map_or(default, |s| s.value(i)),
                            &self.direction,
                        ));
                    }
                }
                Arc::new(out.finish()) as _
            }
            DataType::LargeUtf8 => {
                let src = src
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("trim received invalid LargeUtf8 array".into())
                    })?;
                let set = set_array
                    .as_ref()
                    .map(|a| {
                        a.as_any()
                            .downcast_ref::<LargeStringArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "trim received invalid LargeUtf8 trim set".into(),
                                )
                            })
                    })
                    .transpose()?;
                let mut out = LargeStringBuilder::new();
                for i in 0..src.len() {
                    if src.is_null(i) || set.is_some_and(|s| s.is_null(i)) {
                        out.append_null();
                    } else {
                        out.append_value(trim_value(
                            src.value(i),
                            set.map_or(default, |s| s.value(i)),
                            &self.direction,
                        ));
                    }
                }
                Arc::new(out.finish()) as _
            }
            DataType::Utf8View => {
                let src = src
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("trim received invalid Utf8View array".into())
                    })?;
                let set = set_array
                    .as_ref()
                    .map(|a| {
                        a.as_any().downcast_ref::<StringViewArray>().ok_or_else(|| {
                            DataFusionError::Internal(
                                "trim received invalid Utf8View trim set".into(),
                            )
                        })
                    })
                    .transpose()?;
                let mut out = StringViewBuilder::new();
                for i in 0..src.len() {
                    if src.is_null(i) || set.is_some_and(|s| s.is_null(i)) {
                        out.append_null();
                    } else {
                        out.append_value(trim_value(
                            src.value(i),
                            set.map_or(default, |s| s.value(i)),
                            &self.direction,
                        ));
                    }
                }
                Arc::new(out.finish()) as _
            }
            _ => unreachable!("return_type checked trim source"),
        };
        let output: datafusion::arrow::array::ArrayRef = if output.data_type() == &output_type {
            output
        } else {
            datafusion::arrow::compute::cast(&output, &output_type)?
        };
        Ok(ColumnarValue::Array(output))
    }
}

fn trim_value<'a>(value: &'a str, set: &str, direction: &TrimDirection) -> &'a str {
    let contains = |c: char| set.chars().any(|candidate| candidate == c);
    match direction {
        TrimDirection::Both => value.trim_matches(contains),
        TrimDirection::Leading => value.trim_start_matches(contains),
        TrimDirection::Trailing => value.trim_end_matches(contains),
    }
}

fn trim_bytes<'a>(value: &'a [u8], set: &[u8], direction: &TrimDirection) -> &'a [u8] {
    let mut start = 0;
    let mut end = value.len();
    if matches!(direction, TrimDirection::Both | TrimDirection::Leading) {
        while start < end && set.contains(&value[start]) {
            start += 1;
        }
    }
    if matches!(direction, TrimDirection::Both | TrimDirection::Trailing) {
        while end > start && set.contains(&value[end - 1]) {
            end -= 1;
        }
    }
    &value[start..end]
}
