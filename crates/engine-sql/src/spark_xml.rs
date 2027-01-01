//! Spark's XML functions: the `xpath*` family (XPath 1.0 via sxd-xpath),
//! `from_xml`, `schema_of_xml` and `to_xml`.
//!
//! XML rows follow Spark's defaults: attributes are fields prefixed with
//! `attributePrefix` (default `_`), an element's text next to attributes or
//! children is `valueTag` (default `_VALUE`), repeated child elements are
//! arrays, and `to_xml` writes a `rowTag` (default `ROW`) element indented by
//! four spaces.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, ListBuilder, MapArray, StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sxd_document::dom::{ChildOfElement, ChildOfRoot, Element};
use sxd_xpath::nodeset::Node;
use sxd_xpath::{Context, Factory, Value};

use crate::from_json_schema::{JsonSchema, arrow_data_type, parse_spark_json_schema};
use crate::spark_csv::{CsvOptions, format_atomic, parse_field};
use crate::to_json::ToJsonFunction;

fn xml_error(function: &str) -> DataFusionError {
    DataFusionError::Execution(format!("{function}: invalid XML document"))
}

/// Deepest element nesting accepted; parsing, inference and XPath recurse
/// per level, so deeper documents are rejected before parsing.
const MAX_XML_DEPTH: usize = 256;

fn nesting_depth(xml: &str) -> usize {
    let bytes = xml.as_bytes();
    let (mut depth, mut deepest) = (0usize, 0usize);
    for index in 0..bytes.len() {
        match (bytes[index], bytes.get(index + 1)) {
            (b'<', Some(b'/')) => depth = depth.saturating_sub(1),
            (b'<', Some(next)) if next.is_ascii_alphabetic() || *next == b'_' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            (b'/', Some(b'>')) => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn parse_xml(xml: &str, function: &str) -> Result<sxd_document::Package> {
    if nesting_depth(xml) > MAX_XML_DEPTH {
        return exec_err!("{function}: XML nesting deeper than {MAX_XML_DEPTH} levels");
    }
    sxd_document::parser::parse(xml).map_err(|_| xml_error(function))
}

fn first_root_element<'d>(document: &sxd_document::dom::Document<'d>) -> Option<Element<'d>> {
    document
        .root()
        .children()
        .into_iter()
        .find_map(|child| match child {
            ChildOfRoot::Element(element) => Some(element),
            _ => None,
        })
}

#[derive(Debug)]
struct XmlOptions {
    values: CsvOptions,
    exclude_attributes: bool,
    attribute_prefix: String,
    value_tag: String,
    row_tag: String,
    null_value: Option<String>,
    ignore_surrounding_spaces: bool,
    fail_fast: bool,
    corrupt_record_col: String,
    treat_empty_as_null: bool,
}

impl Default for XmlOptions {
    fn default() -> Self {
        Self {
            values: CsvOptions::default(),
            exclude_attributes: false,
            attribute_prefix: "_".to_owned(),
            value_tag: "_VALUE".to_owned(),
            row_tag: "ROW".to_owned(),
            null_value: None,
            ignore_surrounding_spaces: true,
            fail_fast: false,
            corrupt_record_col: "_corrupt_record".to_owned(),
            treat_empty_as_null: false,
        }
    }
}

impl XmlOptions {
    fn from_map(value: Option<&ColumnarValue>, function: &str) -> Result<Self> {
        let mut options = Self::default();
        let Some(value) = value else {
            return Ok(options);
        };
        let array = value.to_array(1)?;
        let Some(map) = array.as_any().downcast_ref::<MapArray>() else {
            return plan_err!("{function} options must be a MAP<STRING, STRING>");
        };
        if map.is_empty() || map.is_null(0) {
            return Ok(options);
        }
        let entries = map.value(0);
        let keys = cast(entries.column(0), &DataType::Utf8)?;
        let values = cast(entries.column(1), &DataType::Utf8)?;
        let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
        for index in 0..keys.len() {
            if keys.is_null(index) || values.is_null(index) {
                continue;
            }
            let (key, value) = (keys.value(index), values.value(index));
            match key.to_ascii_lowercase().as_str() {
                "dateformat" => {
                    options.values.date_format = Some(ToJsonFunction::date_format_to_chrono(value)?)
                }
                "timestampformat" | "timestampntzformat" => {
                    options.values.timestamp_format =
                        Some(ToJsonFunction::timestamp_format_to_chrono(value)?)
                }
                "excludeattribute" => {
                    options.exclude_attributes = value.eq_ignore_ascii_case("true")
                }
                "attributeprefix" => options.attribute_prefix = value.to_owned(),
                "valuetag" => options.value_tag = value.to_owned(),
                "rowtag" => options.row_tag = value.to_owned(),
                "nullvalue" => options.null_value = Some(value.to_owned()),
                "ignoresurroundingspaces" => {
                    options.ignore_surrounding_spaces = value.eq_ignore_ascii_case("true")
                }
                "mode" => {
                    options.fail_fast = value.eq_ignore_ascii_case("FAILFAST");
                }
                "columnnameofcorruptrecord" => options.corrupt_record_col = value.to_owned(),
                "treatemptyvaluesasnulls" => {
                    options.treat_empty_as_null = value.eq_ignore_ascii_case("true")
                }
                "timezone" => options.values.session_timezone = Some(value.to_owned()),
                // Spark ignores options that do not apply to single-row XML functions.
                _ => {}
            }
        }
        Ok(options)
    }
}

// ---------------------------------------------------------------- xpath

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum XPathKind {
    List,
    String,
    Boolean,
    Double,
    Float,
    Long,
    Int,
    Short,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkXPath {
    name: &'static str,
    kind: XPathKind,
    signature: Signature,
}

pub(crate) fn xpath_functions() -> Vec<SparkXPath> {
    [
        ("xpath", XPathKind::List),
        ("xpath_string", XPathKind::String),
        ("xpath_boolean", XPathKind::Boolean),
        ("xpath_double", XPathKind::Double),
        ("xpath_number", XPathKind::Double),
        ("xpath_float", XPathKind::Float),
        ("xpath_long", XPathKind::Long),
        ("xpath_int", XPathKind::Int),
        ("xpath_short", XPathKind::Short),
    ]
    .into_iter()
    .map(|(name, kind)| SparkXPath {
        name,
        kind,
        signature: Signature::user_defined(Volatility::Immutable),
    })
    .collect()
}

/// Evaluates `path` against `xml`; `Ok(None)` for NULL input.
fn evaluate_xpath<T>(
    xml: &str,
    path: &str,
    function: &str,
    read: impl FnOnce(Value<'_>) -> T,
) -> Result<T> {
    let package = parse_xml(xml, function)?;
    let document = package.as_document();
    let xpath = Factory::new()
        .build(path)
        .map_err(|error| DataFusionError::Execution(format!("{function}: invalid XPath: {error}")))?
        .ok_or_else(|| DataFusionError::Execution(format!("{function}: empty XPath")))?;
    let value = xpath
        .evaluate(&Context::new(), document.root())
        .map_err(|error| DataFusionError::Execution(format!("{function}: {error}")))?;
    Ok(read(value))
}

/// Java's `Node.getNodeValue()`: text for text-like nodes, NULL for elements.
fn node_value(node: Node<'_>) -> Option<String> {
    match node {
        Node::Text(text) => Some(text.text().to_owned()),
        Node::Attribute(attribute) => Some(attribute.value().to_owned()),
        Node::Comment(comment) => Some(comment.text().to_owned()),
        Node::ProcessingInstruction(instruction) => instruction.value().map(str::to_owned),
        _ => None,
    }
}

impl ScalarUDFImpl for SparkXPath {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return plan_err!("{} expects 2 arguments", self.name);
        }
        Ok(vec![DataType::Utf8, DataType::Utf8])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            XPathKind::List => {
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
            }
            XPathKind::String => DataType::Utf8,
            XPathKind::Boolean => DataType::Boolean,
            XPathKind::Double => DataType::Float64,
            XPathKind::Float => DataType::Float32,
            XPathKind::Long => DataType::Int64,
            XPathKind::Int => DataType::Int32,
            XPathKind::Short => DataType::Int16,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let xmls = args.args[0].to_array(rows)?;
        let paths = args.args[1].to_array(rows)?;
        let (xmls, paths) = (xmls.as_string::<i32>(), paths.as_string::<i32>());
        let row_input = |row: usize| {
            (!xmls.is_null(row) && !paths.is_null(row)).then(|| (xmls.value(row), paths.value(row)))
        };
        let name = self.name;
        let number = |row: usize| -> Result<Option<f64>> {
            row_input(row)
                .map(|(xml, path)| evaluate_xpath(xml, path, name, |value| value.number()))
                .transpose()
        };
        let array: ArrayRef = match self.kind {
            XPathKind::List => {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for row in 0..rows {
                    match row_input(row) {
                        None => builder.append_null(),
                        Some((xml, path)) => {
                            let values = evaluate_xpath(xml, path, name, |value| match value {
                                Value::Nodeset(nodes) => Some(
                                    nodes
                                        .document_order()
                                        .into_iter()
                                        .map(node_value)
                                        .collect::<Vec<_>>(),
                                ),
                                _ => None,
                            })?
                            .ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "{name}: XPath did not select a node set"
                                ))
                            })?;
                            for value in values {
                                builder.values().append_option(value);
                            }
                            builder.append(true);
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            XPathKind::String => Arc::new(
                (0..rows)
                    .map(|row| {
                        row_input(row)
                            .map(|(xml, path)| evaluate_xpath(xml, path, name, |v| v.string()))
                            .transpose()
                    })
                    .collect::<Result<StringArray>>()?,
            ),
            XPathKind::Boolean => Arc::new(
                (0..rows)
                    .map(|row| {
                        row_input(row)
                            .map(|(xml, path)| evaluate_xpath(xml, path, name, |v| v.boolean()))
                            .transpose()
                    })
                    .collect::<Result<BooleanArray>>()?,
            ),
            XPathKind::Double => Arc::new((0..rows).map(number).collect::<Result<Float64Array>>()?),
            XPathKind::Float => Arc::new(
                (0..rows)
                    .map(|row| number(row).map(|v| v.map(|v| v as f32)))
                    .collect::<Result<Float32Array>>()?,
            ),
            // Java's Double.longValue/intValue/shortValue: NaN is 0, out of
            // range saturates (Rust `as` matches for long/int).
            XPathKind::Long => Arc::new(
                (0..rows)
                    .map(|row| number(row).map(|v| v.map(|v| v as i64)))
                    .collect::<Result<Int64Array>>()?,
            ),
            XPathKind::Int => Arc::new(
                (0..rows)
                    .map(|row| number(row).map(|v| v.map(|v| v as i32)))
                    .collect::<Result<Int32Array>>()?,
            ),
            XPathKind::Short => Arc::new(
                (0..rows)
                    .map(|row| number(row).map(|v| v.map(|v| (v as i32) as i16)))
                    .collect::<Result<Int16Array>>()?,
            ),
        };
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

// ---------------------------------------------------------------- from_xml

fn element_text(element: Element<'_>) -> String {
    element
        .children()
        .into_iter()
        .filter_map(|child| match child {
            ChildOfElement::Text(text) => Some(text.text().to_owned()),
            _ => None,
        })
        .collect()
}

fn child_elements<'d>(element: Element<'d>, name: &str) -> Vec<Element<'d>> {
    element
        .children()
        .into_iter()
        .filter_map(|child| match child {
            ChildOfElement::Element(child) if child.name().local_part() == name => Some(child),
            _ => None,
        })
        .collect()
}

fn single_row_struct(fields: &Fields, values: Vec<ScalarValue>) -> Result<ScalarValue> {
    // Cast so nested list fields carry the schema's child field names.
    let arrays = values
        .iter()
        .zip(fields.iter())
        .map(|(value, field)| Ok(cast(&value.to_array()?, field.data_type())?))
        .collect::<Result<Vec<_>>>()?;
    Ok(ScalarValue::Struct(Arc::new(StructArray::try_new(
        fields.clone(),
        arrays,
        None,
    )?)))
}

fn convert_text(text: &str, schema: &JsonSchema, options: &XmlOptions) -> Result<ScalarValue> {
    let normalized = if options.ignore_surrounding_spaces {
        text.trim()
    } else {
        text
    };
    if options
        .null_value
        .as_deref()
        .is_some_and(|nv| normalized == nv)
        || (options.treat_empty_as_null && normalized.is_empty())
    {
        return ScalarValue::try_from(&arrow_data_type(schema));
    }
    parse_field(normalized, schema, &options.values)
}

fn convert_element(
    element: Element<'_>,
    schema: &JsonSchema,
    options: &XmlOptions,
) -> Result<ScalarValue> {
    let JsonSchema::Struct(fields) = schema else {
        return convert_text(&element_text(element), schema, options);
    };
    let DataType::Struct(arrow_fields) = arrow_data_type(schema) else {
        unreachable!()
    };
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let data_type = arrow_data_type(&field.schema);
        let value = if field.name == options.value_tag {
            convert_text(&element_text(element), &field.schema, options)?
        } else if !options.exclude_attributes
            && field
                .name
                .strip_prefix(options.attribute_prefix.as_str())
                .and_then(|name| element.attribute(name))
                .is_some()
        {
            let attribute = field
                .name
                .strip_prefix(options.attribute_prefix.as_str())
                .and_then(|name| element.attribute(name))
                .unwrap();
            convert_text(attribute.value(), &field.schema, options)?
        } else {
            let children = child_elements(element, &field.name);
            match &field.schema {
                JsonSchema::Array(inner) if !children.is_empty() => {
                    let items = children
                        .into_iter()
                        .map(|child| convert_element(child, inner, options))
                        .collect::<Result<Vec<_>>>()?;
                    ScalarValue::List(ScalarValue::new_list_nullable(
                        &items,
                        &arrow_data_type(inner),
                    ))
                }
                _ => match children.last() {
                    Some(child) => convert_element(*child, &field.schema, options)?,
                    None => ScalarValue::try_from(&data_type)?,
                },
            }
        };
        values.push(value);
    }
    single_row_struct(&arrow_fields, values)
}

fn xml_schema(value: Option<&ScalarValue>) -> Result<JsonSchema> {
    let text = match value {
        Some(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::LargeUtf8(Some(text))
            | ScalarValue::Utf8View(Some(text)),
        ) => text,
        _ => return plan_err!("from_xml schema must be a constant STRING"),
    };
    let schema = parse_spark_json_schema(text)
        .map_err(|error| DataFusionError::Plan(format!("from_xml: {error}")))?;
    if !matches!(schema, JsonSchema::Struct(_)) {
        return plan_err!("from_xml schema must be a struct or field list");
    }
    Ok(schema)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FromXml {
    signature: Signature,
}

impl FromXml {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for FromXml {
    fn name(&self) -> &str {
        "from_xml"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            2 => Ok(vec![DataType::Utf8, DataType::Utf8]),
            3 => Ok(vec![DataType::Utf8, DataType::Utf8, arg_types[2].clone()]),
            count => plan_err!("from_xml expects 2 or 3 arguments, got {count}"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        plan_err!("from_xml derives its type from the schema argument")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let schema = xml_schema(args.scalar_arguments.get(1).copied().flatten())?;
        Ok(Arc::new(Field::new(
            self.name(),
            arrow_data_type(&schema),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let schema = match &args.args[1] {
            ColumnarValue::Scalar(value) => xml_schema(Some(value))?,
            _ => return exec_err!("from_xml schema must be a constant STRING"),
        };
        let data_type = arrow_data_type(&schema);
        let mut options = XmlOptions::from_map(args.args.get(2), "from_xml")?;
        if options.values.session_timezone.is_none() {
            options.values.session_timezone = args
                .config_options
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.to_string())
                .or_else(|| Some("UTC".to_owned()));
        }
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let input = input.as_string::<i32>();
        let mut values = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if input.is_null(row) {
                values.push(ScalarValue::try_from(&data_type)?);
                continue;
            }
            // Spark's default PERMISSIVE mode: malformed XML is a NULL row.
            let text = input.value(row);
            if nesting_depth(text) > MAX_XML_DEPTH {
                return exec_err!("from_xml: XML nesting deeper than {MAX_XML_DEPTH} levels");
            }
            let value = match sxd_document::parser::parse(text) {
                Ok(package) => match first_root_element(&package.as_document()) {
                    Some(root) => convert_element(root, &schema, &options)?,
                    None if options.fail_fast => return Err(xml_error("from_xml")),
                    None => ScalarValue::try_from(&data_type)?,
                },
                Err(_) if options.fail_fast => return Err(xml_error("from_xml")),
                Err(_) => ScalarValue::try_from(&data_type)?,
            };
            values.push(value);
        }
        let array = if values.is_empty() {
            datafusion::arrow::array::new_empty_array(&data_type)
        } else {
            ScalarValue::iter_to_array(values)?
        };
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

// ---------------------------------------------------------------- schema_of_xml

#[derive(Debug, Clone, PartialEq)]
enum Inferred {
    Null,
    Long,
    Double,
    Boolean,
    String,
    Array(Box<Inferred>),
    Struct(BTreeMap<String, Inferred>),
}

fn merge(left: Inferred, right: Inferred) -> Inferred {
    use Inferred::*;
    match (left, right) {
        (Null, other) | (other, Null) => other,
        (a, b) if a == b => a,
        (Long, Double) | (Double, Long) => Double,
        (Array(a), Array(b)) => Array(Box::new(merge(*a, *b))),
        (Array(a), b) | (b, Array(a)) => Array(Box::new(merge(*a, b))),
        (Struct(mut a), Struct(b)) => {
            for (name, value) in b {
                let merged = match a.remove(&name) {
                    Some(existing) => merge(existing, value),
                    None => value,
                };
                a.insert(name, merged);
            }
            Struct(a)
        }
        _ => String,
    }
}

fn infer_text(text: &str) -> Inferred {
    let text = text.trim();
    if text.is_empty() {
        Inferred::Null
    } else if text.parse::<i64>().is_ok() {
        Inferred::Long
    } else if text.parse::<f64>().is_ok() {
        Inferred::Double
    } else if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        Inferred::Boolean
    } else {
        Inferred::String
    }
}

fn infer_element(element: Element<'_>, options: &XmlOptions) -> Inferred {
    let mut fields: BTreeMap<String, Inferred> = BTreeMap::new();
    if !options.exclude_attributes {
        for attribute in element.attributes() {
            fields.insert(
                format!("{}{}", options.attribute_prefix, attribute.name().local_part()),
                infer_text(attribute.value()),
            );
        }
    }
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for child in element.children() {
        if let ChildOfElement::Element(child) = child {
            let name = child.name().local_part().to_owned();
            let inferred = infer_element(child, options);
            *counts.entry(name.clone()).or_default() += 1;
            let merged = match fields.remove(&name) {
                Some(existing) => merge(existing, inferred),
                None => inferred,
            };
            fields.insert(name, merged);
        }
    }
    for (name, count) in counts {
        if count > 1 {
            if let Some(value) = fields.remove(&name) {
                let value = match value {
                    Inferred::Array(inner) => Inferred::Array(inner),
                    other => Inferred::Array(Box::new(other)),
                };
                fields.insert(name, value);
            }
        }
    }
    let text = element_text(element);
    if fields.is_empty() {
        return infer_text(&text);
    }
    if !text.trim().is_empty() {
        fields.insert(options.value_tag.clone(), infer_text(&text));
    }
    Inferred::Struct(fields)
}

fn format_inferred(value: &Inferred) -> String {
    match value {
        Inferred::Null | Inferred::String => "STRING".into(),
        Inferred::Long => "BIGINT".into(),
        Inferred::Double => "DOUBLE".into(),
        Inferred::Boolean => "BOOLEAN".into(),
        Inferred::Array(inner) => format!("ARRAY<{}>", format_inferred(inner)),
        Inferred::Struct(fields) => format!(
            "STRUCT<{}>",
            fields
                .iter()
                .map(|(name, value)| format!("{name}: {}", format_inferred(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaOfXml {
    signature: Signature,
}

impl SchemaOfXml {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SchemaOfXml {
    fn name(&self) -> &str {
        "schema_of_xml"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            1 => Ok(vec![DataType::Utf8]),
            2 => Ok(vec![DataType::Utf8, arg_types[1].clone()]),
            count => plan_err!("schema_of_xml expects 1 or 2 arguments, got {count}"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(xml))) = &args.args[0] else {
            return exec_err!("schema_of_xml input must be a non-null constant STRING");
        };
        let options = XmlOptions::from_map(args.args.get(1), "schema_of_xml")?;
        // Spark's default PERMISSIVE mode infers a malformed document as the
        // corrupt-record column.
        let corrupt = || {
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(format!(
                "STRUCT<{}: STRING>",
                options.corrupt_record_col
            )))))
        };
        // Over-deep documents stay an error (stack protection), not corrupt.
        if nesting_depth(xml) > MAX_XML_DEPTH {
            parse_xml(xml, "schema_of_xml")?;
        }
        let Ok(package) = parse_xml(xml, "schema_of_xml") else {
            return corrupt();
        };
        let Some(root) = first_root_element(&package.as_document()) else {
            return corrupt();
        };
        let inferred = match infer_element(root, &options) {
            Inferred::Struct(fields) => Inferred::Struct(fields),
            other => Inferred::Struct(BTreeMap::from([(options.value_tag.clone(), other)])),
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            format_inferred(&inferred),
        ))))
    }
}

// ---------------------------------------------------------------- to_xml

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToXml {
    signature: Signature,
}

impl ToXml {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Normalizes timestamps to microseconds, recursively, so `format_atomic` applies.
fn micros(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Timestamp(unit, tz) if *unit != TimeUnit::Microsecond => cast(
            array,
            &DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        )?,
        _ => array.clone(),
    })
}

fn write_element(
    output: &mut String,
    name: &str,
    array: &ArrayRef,
    row: usize,
    depth: usize,
    options: &XmlOptions,
) -> Result<()> {
    if array.is_null(row) {
        return Ok(());
    }
    let indent = "    ".repeat(depth);
    match array.data_type() {
        DataType::Struct(_) => {
            let row_struct = array.as_struct();
            let mut attributes = String::new();
            let mut value = None;
            let mut children = String::new();
            for (field, column) in row_struct.fields().iter().zip(row_struct.columns()) {
                let column = micros(column)?;
                if column.is_null(row) {
                    continue;
                }
                if field.name().as_str() == options.value_tag.as_str() {
                    value = Some(escape_xml(&format_atomic(&column, row, &options.values)?));
                } else if !options.exclude_attributes
                    && !options.attribute_prefix.is_empty()
                    && field.name().starts_with(options.attribute_prefix.as_str())
                {
                    let attribute = &field.name()[options.attribute_prefix.len()..];
                    attributes.push_str(&format!(
                        " {attribute}=\"{}\"",
                        escape_xml(&format_atomic(&column, row, &options.values)?)
                    ));
                } else {
                    write_element(
                        &mut children,
                        field.name(),
                        &column,
                        row,
                        depth + 1,
                        options,
                    )?;
                }
            }
            match (value, children.is_empty()) {
                (Some(value), true) => {
                    output.push_str(&format!("{indent}<{name}{attributes}>{value}</{name}>\n"))
                }
                (None, true) => output.push_str(&format!("{indent}<{name}{attributes}/>\n")),
                (value, false) => {
                    output.push_str(&format!("{indent}<{name}{attributes}>\n"));
                    if let Some(value) = value {
                        output.push_str(&format!("{indent}    {value}\n"));
                    }
                    output.push_str(&children);
                    output.push_str(&format!("{indent}</{name}>\n"));
                }
            }
        }
        DataType::List(_) | DataType::LargeList(_) => {
            let items = match array.data_type() {
                DataType::List(_) => array.as_list::<i32>().value(row),
                _ => array.as_list::<i64>().value(row),
            };
            let items = micros(&items)?;
            for index in 0..items.len() {
                write_element(output, name, &items, index, depth, options)?;
            }
        }
        _ => output.push_str(&format!(
            "{indent}<{name}>{}</{name}>\n",
            escape_xml(&format_atomic(array, row, &options.values)?)
        )),
    }
    Ok(())
}

impl ScalarUDFImpl for ToXml {
    fn name(&self) -> &str {
        "to_xml"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.first() {
            Some(DataType::Struct(_)) if arg_types.len() <= 2 => Ok(arg_types.to_vec()),
            // Spark returns NULL for an untyped NULL input.
            Some(DataType::Null) if arg_types.len() <= 2 => {
                let mut types = arg_types.to_vec();
                types[0] = DataType::Struct(Default::default());
                Ok(types)
            }
            _ => plan_err!("to_xml expects a STRUCT and optional options MAP"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let options = XmlOptions::from_map(args.args.get(1), "to_xml")?;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let mut output = StringBuilder::new();
        for row in 0..input.len() {
            if input.is_null(row) {
                output.append_null();
                continue;
            }
            let mut text = String::new();
            write_element(&mut text, &options.row_tag, &input, row, 0, &options)?;
            output.append_value(text.trim_end_matches('\n'));
        }
        let array: ArrayRef = Arc::new(output.finish());
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}
