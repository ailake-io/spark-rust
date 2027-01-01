//! Spark's built-in XML data source: rows are the `rowTag` elements at any
//! depth, attributes become `<attributePrefix>name` fields, element text next
//! to attributes or children is `<valueTag>`, repeated children are arrays,
//! and inferred struct fields are sorted by name.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use quick_xml::events::Event;
use serde_json::Value;

pub(crate) struct XmlOptions {
    pub row_tag: String,
    pub root_tag: String,
    pub attribute_prefix: String,
    pub value_tag: String,
    pub exclude_attribute: bool,
    pub infer_schema: bool,
    pub trim: bool,
    pub null_value: Option<String>,
}

impl XmlOptions {
    /// `options` keys are lowercase.
    pub fn parse(options: &HashMap<String, &str>, writing: bool) -> Result<Self, String> {
        let flag = |key: &str, default: bool| match options.get(key) {
            None => Ok(default),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            Some(value) => Err(format!("{key} should be a boolean, got {value:?}")),
        };
        let row_tag = match options.get("rowtag") {
            Some(tag) if !tag.trim().is_empty() => tag.trim().to_string(),
            _ if writing => "ROW".to_string(),
            _ => {
                return Err(
                    "[XML_ROW_TAG_MISSING] `rowTag` option is required for reading/writing files in XML format. SQLSTATE: 42KDF"
                        .into(),
                )
            }
        };
        if writing {
            require_xml_name(&row_tag)?;
            if let Some(root) = options.get("roottag") {
                require_xml_name(root)?;
            }
        }
        Ok(Self {
            row_tag,
            root_tag: options.get("roottag").map_or("ROWS", |v| v).to_string(),
            attribute_prefix: options
                .get("attributeprefix")
                .map_or("_", |v| v)
                .to_string(),
            value_tag: options.get("valuetag").map_or("_VALUE", |v| v).to_string(),
            exclude_attribute: flag("excludeattribute", false)?,
            infer_schema: flag("inferschema", true)?,
            trim: flag("ignoresurroundingspaces", true)?,
            null_value: options.get("nullvalue").map(|v| v.to_string()),
        })
    }
}

/// One parsed value before typing.
#[derive(Clone, Debug)]
enum XVal {
    Null,
    Str(String),
    Obj(Vec<(String, XVal)>),
    Arr(Vec<XVal>),
}

/// Raw element: attributes, children in order, text.
#[derive(Default)]
struct Element {
    attributes: Vec<(String, String)>,
    children: Vec<(String, Element)>,
    text: String,
}

const MAX_XML_DEPTH: usize = 1000;

/// XML `Name` production (ASCII subset plus any non-ASCII letter): names
/// written as tags or attributes must not break the document.
pub(crate) fn is_xml_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_alphabetic() || first == '_' || first == ':')
        && chars.all(|ch| ch.is_alphanumeric() || matches!(ch, '_' | ':' | '-' | '.'))
}

fn require_xml_name(name: &str) -> Result<(), String> {
    if is_xml_name(name) {
        Ok(())
    } else {
        Err(format!(
            "{name:?} is not a valid XML element or attribute name"
        ))
    }
}

fn parse_rows(text: &str, row_tag: &str) -> Result<Vec<Element>, String> {
    let mut reader = quick_xml::Reader::from_str(text);
    let mut stack: Vec<(String, Element)> = Vec::new();
    let mut rows = Vec::new();
    // Depth of the open row element in `stack`, when inside one.
    let mut row_depth: Option<usize> = None;
    let attributes =
        |start: &quick_xml::events::BytesStart| -> Result<Vec<(String, String)>, String> {
            start
                .attributes()
                .map(|attribute| {
                    let attribute = attribute.map_err(|error| error.to_string())?;
                    let key =
                        String::from_utf8_lossy(attribute.key.local_name().as_ref()).into_owned();
                    #[allow(deprecated)]
                    let value = attribute
                        .unescape_value()
                        .map_err(|error| error.to_string())?
                        .into_owned();
                    Ok((key, value))
                })
                .collect()
        };
    loop {
        match reader.read_event().map_err(|error| error.to_string())? {
            Event::Start(start) => {
                // Conversion and inference recurse per level.
                if stack.len() >= MAX_XML_DEPTH {
                    return Err(format!(
                        "XML nesting deeper than {MAX_XML_DEPTH} levels is not supported"
                    ));
                }
                let name = String::from_utf8_lossy(start.local_name().as_ref()).into_owned();
                if row_depth.is_none() && name == row_tag {
                    row_depth = Some(stack.len());
                }
                let element = Element {
                    attributes: if row_depth.is_some() {
                        attributes(&start)?
                    } else {
                        Vec::new()
                    },
                    ..Element::default()
                };
                stack.push((name, element));
            }
            Event::Empty(start) => {
                let name = String::from_utf8_lossy(start.local_name().as_ref()).into_owned();
                let element = Element {
                    attributes: attributes(&start)?,
                    ..Element::default()
                };
                if row_depth.is_none() && name == row_tag {
                    rows.push(element);
                } else if row_depth.is_some() {
                    if let Some((_, parent)) = stack.last_mut() {
                        parent.children.push((name, element));
                    }
                }
            }
            Event::End(_) => {
                let Some((name, element)) = stack.pop() else {
                    continue;
                };
                match row_depth {
                    Some(depth) if depth == stack.len() => {
                        rows.push(element);
                        row_depth = None;
                    }
                    Some(_) => {
                        if let Some((_, parent)) = stack.last_mut() {
                            parent.children.push((name, element));
                        }
                    }
                    None => {}
                }
            }
            Event::Text(text) if row_depth.is_some() => {
                let text = text.decode().map_err(|error| error.to_string())?;
                if let Some((_, element)) = stack.last_mut() {
                    element.text.push_str(&text);
                }
            }
            Event::CData(data) if row_depth.is_some() => {
                if let Some((_, element)) = stack.last_mut() {
                    element.text.push_str(&String::from_utf8_lossy(&data));
                }
            }
            Event::GeneralRef(reference) if row_depth.is_some() => {
                // `&amp;` and friends arrive as references in quick-xml 0.37+.
                let name = String::from_utf8_lossy(&reference).into_owned();
                let resolved = match name.as_str() {
                    "amp" => "&".to_string(),
                    "lt" => "<".to_string(),
                    "gt" => ">".to_string(),
                    "quot" => "\"".to_string(),
                    "apos" => "'".to_string(),
                    other => match other
                        .strip_prefix("#x")
                        .and_then(|hex| u32::from_str_radix(hex, 16).ok())
                        .or_else(|| other.strip_prefix('#').and_then(|dec| dec.parse().ok()))
                        .and_then(char::from_u32)
                    {
                        Some(ch) => ch.to_string(),
                        None => format!("&{other};"),
                    },
                };
                if let Some((_, element)) = stack.last_mut() {
                    element.text.push_str(&resolved);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(rows)
}

impl XmlOptions {
    fn leaf(&self, text: &str) -> XVal {
        let text = if self.trim { text.trim() } else { text };
        if self.null_value.as_deref() == Some(text) {
            return XVal::Null;
        }
        XVal::Str(text.to_string())
    }

    fn fields(&self, element: &Element) -> Vec<(String, XVal)> {
        let mut fields: Vec<(String, XVal)> = Vec::new();
        if !self.exclude_attribute {
            for (key, value) in &element.attributes {
                fields.push((format!("{}{key}", self.attribute_prefix), self.leaf(value)));
            }
        }
        for (name, child) in &element.children {
            let value = self.value(child);
            match fields
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
            {
                Some((_, XVal::Arr(items))) => items.push(value),
                Some((_, existing)) => {
                    let first = std::mem::replace(existing, XVal::Null);
                    *existing = XVal::Arr(vec![first, value]);
                }
                None => fields.push((name.clone(), value)),
            }
        }
        if !element.text.trim().is_empty() {
            let value = self.leaf(&element.text);
            // Field names match case-insensitively (spark.sql.caseSensitive
            // is false), so a value tag can join a same-named child.
            match fields
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case(&self.value_tag))
            {
                Some((_, XVal::Arr(items))) => items.push(value),
                Some((_, existing)) => {
                    let first = std::mem::replace(existing, XVal::Null);
                    *existing = XVal::Arr(vec![first, value]);
                }
                None => fields.push((self.value_tag.clone(), value)),
            }
        }
        fields
    }

    fn value(&self, element: &Element) -> XVal {
        if element.children.is_empty() && (self.exclude_attribute || element.attributes.is_empty())
        {
            return self.leaf(&element.text);
        }
        XVal::Obj(self.fields(element))
    }

    fn row(&self, element: &Element) -> XVal {
        XVal::Obj(self.fields(element))
    }
}

/// Inferred type lattice.
#[derive(Clone, Debug, PartialEq)]
enum T {
    Null,
    Long,
    Double,
    Bool,
    Date,
    Timestamp,
    Str,
    Struct(BTreeMap<String, T>),
    Array(Box<T>),
}

fn is_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
}

pub(crate) fn is_timestamp(text: &str) -> bool {
    let Some((date, time)) = text.split_once(['T', ' ']) else {
        return false;
    };
    let time = time.split('.').next().unwrap_or(time);
    let bytes = time.as_bytes();
    is_date(date)
        && bytes.len() == 8
        && bytes[2] == b':'
        && bytes[5] == b':'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 2 || i == 5 || b.is_ascii_digit())
}

fn infer_leaf(text: &str) -> T {
    if text.is_empty() {
        T::Null
    } else if text.parse::<i64>().is_ok() {
        T::Long
    } else if text.parse::<f64>().is_ok()
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b))
    {
        T::Double
    } else if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        T::Bool
    } else if is_date(text) {
        T::Date
    } else if is_timestamp(text) {
        T::Timestamp
    } else {
        T::Str
    }
}

fn infer(value: &XVal, typed: bool) -> T {
    match value {
        XVal::Null => T::Null,
        XVal::Str(text) if typed => infer_leaf(text),
        XVal::Str(_) => T::Str,
        XVal::Arr(items) => T::Array(Box::new(
            items
                .iter()
                .map(|item| infer(item, typed))
                .fold(T::Null, |a, b| merge(a, b, "_VALUE")),
        )),
        XVal::Obj(fields) => {
            let mut out: BTreeMap<String, T> = BTreeMap::new();
            for (key, value) in fields {
                let inferred = infer(value, typed);
                let merged = match out.remove(key) {
                    Some(existing) => merge(existing, inferred, "_VALUE"),
                    None => inferred,
                };
                out.insert(key.clone(), merged);
            }
            T::Struct(out)
        }
    }
}

fn merge(a: T, b: T, value_tag: &str) -> T {
    match (a, b) {
        (a, b) if a == b => a,
        (T::Null, other) | (other, T::Null) => other,
        (T::Long, T::Double) | (T::Double, T::Long) => T::Double,
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => T::Timestamp,
        (T::Struct(mut left), T::Struct(right)) => {
            for (key, value) in right {
                let merged = match left.remove(&key) {
                    Some(existing) => merge(existing, value, value_tag),
                    None => value,
                };
                left.insert(key, merged);
            }
            T::Struct(left)
        }
        (T::Array(left), T::Array(right)) => T::Array(Box::new(merge(*left, *right, value_tag))),
        (T::Array(element), other) | (other, T::Array(element)) => {
            T::Array(Box::new(merge(*element, other, value_tag)))
        }
        (T::Struct(mut fields), primitive) | (primitive, T::Struct(mut fields)) => {
            let merged = match fields.remove(value_tag) {
                Some(existing) => merge(existing, primitive, value_tag),
                None => primitive,
            };
            fields.insert(value_tag.to_string(), merged);
            T::Struct(fields)
        }
        _ => T::Str,
    }
}

fn arrow_type(t: &T) -> DataType {
    match t {
        T::Null | T::Str => DataType::Utf8,
        T::Long => DataType::Int64,
        T::Double => DataType::Float64,
        T::Bool => DataType::Boolean,
        T::Date => DataType::Date32,
        T::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        T::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|(name, t)| Field::new(name, arrow_type(t), true))
                .collect(),
        ),
        T::Array(element) => {
            DataType::List(Arc::new(Field::new("element", arrow_type(element), true)))
        }
    }
}

/// The parsed value as JSON shaped for `data_type`; None when it does not
/// convert (a malformed field).
fn to_json(value: &XVal, data_type: &DataType, value_tag: &str) -> Option<Value> {
    match (value, data_type) {
        (XVal::Null, _) => Some(Value::Null),
        (XVal::Arr(items), DataType::List(field)) => items
            .iter()
            .map(|item| to_json(item, field.data_type(), value_tag))
            .collect::<Option<Vec<_>>>()
            .map(Value::Array),
        (single, DataType::List(field)) => {
            to_json(single, field.data_type(), value_tag).map(|v| Value::Array(vec![v]))
        }
        (XVal::Obj(values), DataType::Struct(fields)) => {
            let mut object = serde_json::Map::new();
            for field in fields {
                let value = values
                    .iter()
                    .find(|(key, _)| key == field.name())
                    .map(|(_, value)| value);
                let json = match value {
                    Some(value) => to_json(value, field.data_type(), value_tag)?,
                    None => Value::Null,
                };
                object.insert(field.name().clone(), json);
            }
            Some(Value::Object(object))
        }
        (XVal::Str(_), DataType::Struct(fields)) => {
            let mut object = serde_json::Map::new();
            for field in fields {
                let json = if field.name() == value_tag {
                    to_json(value, field.data_type(), value_tag)?
                } else {
                    Value::Null
                };
                object.insert(field.name().clone(), json);
            }
            Some(Value::Object(object))
        }
        (XVal::Str(text), data_type) => {
            if text.is_empty() && !matches!(data_type, DataType::Utf8 | DataType::LargeUtf8) {
                return Some(Value::Null);
            }
            match data_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    Some(Value::String(text.clone()))
                }
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    text.parse::<i64>().ok().map(Value::from)
                }
                DataType::Float32 | DataType::Float64 => text
                    .parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number),
                DataType::Boolean => match text.to_ascii_lowercase().as_str() {
                    "true" => Some(Value::Bool(true)),
                    "false" => Some(Value::Bool(false)),
                    _ => None,
                },
                DataType::Date32 => is_date(text).then(|| Value::String(text.clone())),
                DataType::Timestamp(..) => (is_timestamp(text) || is_date(text))
                    .then(|| Value::String(text.replace(' ', "T"))),
                DataType::Decimal128(..) => Some(Value::String(text.clone())),
                _ => None,
            }
        }
        _ => None,
    }
}

pub(crate) fn in_zone(data_type: &DataType, time_zone: &str) -> DataType {
    match data_type {
        DataType::Timestamp(unit, Some(_)) => DataType::Timestamp(*unit, Some(time_zone.into())),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(in_zone(field.data_type(), time_zone))
                })
                .collect(),
        ),
        DataType::List(field) => DataType::List(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(in_zone(field.data_type(), time_zone)),
        )),
        other => other.clone(),
    }
}

/// Read the files at `files` into one batch.
/// `time_zone` reads zone-less timestamps, as Spark's session time zone.
pub(crate) fn read_xml(
    files: &[String],
    options: &XmlOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
) -> Result<(SchemaRef, RecordBatch), String> {
    let mut rows: Vec<(usize, XVal)> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        let text = std::fs::read_to_string(file).map_err(|error| format!("{file}: {error}"))?;
        for element in parse_rows(&text, &options.row_tag)
            .map_err(|error| format!("malformed XML in {file}: {error}"))?
        {
            rows.push((index, options.row(&element)));
        }
    }
    let user_schema = schema.is_some();
    let schema = match schema {
        Some(schema) => schema,
        None => {
            let inferred = rows
                .iter()
                .map(|(_, row)| infer(row, options.infer_schema))
                .fold(T::Struct(BTreeMap::new()), |a, b| {
                    merge(a, b, &options.value_tag)
                });
            let DataType::Struct(fields) = arrow_type(&inferred) else {
                unreachable!("rows infer as structs")
            };
            Arc::new(Schema::new(fields))
        }
    };
    let row_type = DataType::Struct(schema.fields().clone());
    let mut json_rows = Vec::with_capacity(rows.len());
    for (file, row) in &rows {
        match to_json(row, &row_type, &options.value_tag) {
            Some(json) => json_rows.push(json),
            None if user_schema => {
                return Err(format!(
                    "[FAILED_READ_FILE.NO_HINT] Encountered error while reading file file://{}.  SQLSTATE: KD001",
                    files[*file]
                ));
            }
            None => json_rows.push(Value::Null),
        }
    }
    let batch = decode_rows(&json_rows, &schema, time_zone)?;
    Ok((schema, batch))
}

fn escape(text: &str, attribute: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' if attribute => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// One element (`name`) for `value`, indented `depth` levels of four spaces.
fn write_element(
    out: &mut String,
    name: &str,
    value: &Value,
    depth: usize,
    options: &XmlOptions,
) -> Result<(), String> {
    require_xml_name(name)?;
    let indent = "    ".repeat(depth);
    match value {
        Value::Null => {}
        Value::Array(items) => {
            for item in items {
                write_element(out, name, item, depth, options)?;
            }
        }
        Value::Object(fields) => {
            let mut attributes = String::new();
            let mut text = None;
            let mut children = Vec::new();
            for (key, value) in fields {
                if value.is_null() {
                    continue;
                }
                if key == &options.value_tag {
                    text = Some(scalar_text(value));
                } else if !options.attribute_prefix.is_empty()
                    && key.starts_with(&options.attribute_prefix)
                {
                    let attribute = &key[options.attribute_prefix.len()..];
                    require_xml_name(attribute)?;
                    attributes.push_str(&format!(
                        " {}=\"{}\"",
                        attribute,
                        escape(&scalar_text(value), true)
                    ));
                } else {
                    children.push((key, value));
                }
            }
            if children.is_empty() {
                let text = text.map(|t| escape(&t, false)).unwrap_or_default();
                out.push_str(&format!("{indent}<{name}{attributes}>{text}</{name}>\n"));
                return Ok(());
            }
            out.push_str(&format!("{indent}<{name}{attributes}>\n"));
            if let Some(text) = text {
                out.push_str(&format!("{indent}    {}\n", escape(&text, false)));
            }
            for (key, value) in children {
                write_element(out, key, value, depth + 1, options)?;
            }
            out.push_str(&format!("{indent}</{name}>\n"));
        }
        scalar => {
            out.push_str(&format!(
                "{indent}<{name}>{}</{name}>\n",
                escape(&scalar_text(scalar), false)
            ));
        }
    }
    Ok(())
}

/// The whole file text Spark writes for `batches`.
pub(crate) fn write_xml(batches: &[RecordBatch], options: &XmlOptions) -> Result<String, String> {
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    let refs = batches.iter().collect::<Vec<_>>();
    writer
        .write_batches(&refs)
        .map_err(|error| error.to_string())?;
    writer.finish().map_err(|error| error.to_string())?;
    let bytes = writer.into_inner();
    let rows: Vec<serde_json::Map<String, Value>> = if bytes.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())?
    };
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n");
    out.push_str(&format!("<{}>\n", options.root_tag));
    // arrow-json drops null fields; keep the schema order for the rest.
    let order = batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    for row in rows {
        let mut ordered = serde_json::Map::new();
        for name in &order {
            if let Some(value) = row.get(name) {
                ordered.insert(name.clone(), value.clone());
            }
        }
        write_element(
            &mut out,
            &options.row_tag,
            &Value::Object(ordered),
            1,
            options,
        )?;
    }
    out.push_str(&format!("</{}>", options.root_tag));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> XmlOptions {
        let mut map = HashMap::new();
        map.insert("rowtag".to_string(), "row");
        XmlOptions::parse(&map, false).unwrap()
    }

    #[test]
    fn rejects_bad_names_and_deep_nesting() {
        assert!(is_xml_name("a_b-1.c"));
        assert!(!is_xml_name("a b"));
        assert!(!is_xml_name("x><evil"));
        assert!(!is_xml_name("1a"));
        let deep = format!("<row>{}{}</row>", "<a>".repeat(2000), "</a>".repeat(2000));
        assert!(parse_rows(&deep, "row").is_err());
    }

    #[test]
    fn infers_and_reads_rows() {
        let dir = std::env::temp_dir().join(format!("xml-src-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("a.xml");
        std::fs::write(
            &file,
            r#"<r><row id="1"><n>a &amp; b</n><v>1</v><t>x</t><t>y</t></row><x><row id="2"><v>2.5</v><p u="k">3</p></row></x></r>"#,
        )
        .unwrap();
        let (schema, batch) = read_xml(
            &[file.to_string_lossy().into_owned()],
            &options(),
            None,
            "UTC",
        )
        .unwrap();
        let names = schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["_id", "n", "p", "t", "v"]);
        assert_eq!(schema.field(4).data_type(), &DataType::Float64);
        assert_eq!(batch.num_rows(), 2);
        let written = write_xml(&[batch], &options()).unwrap();
        assert!(
            written.contains("<row id=\"1\">\n        <n>a &amp; b</n>"),
            "{written}"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Decode JSON values shaped like `schema` into one batch; zone-less
/// timestamp text is read in `time_zone`.
pub(crate) fn decode_rows(
    json_rows: &[Value],
    schema: &SchemaRef,
    time_zone: &str,
) -> Result<RecordBatch, String> {
    // JSON Lines text: serde_json's arbitrary-precision numbers do not go
    // through arrow-json's `serialize`.
    let mut lines = String::new();
    for row in json_rows {
        lines.push_str(&row.to_string());
        lines.push('\n');
    }
    decode_lines(lines.as_bytes(), json_rows.len(), schema, time_zone)
}

/// Decodes `rows` JSON Lines objects into a batch of `schema`.
pub(crate) fn decode_lines(
    lines: &[u8],
    rows: usize,
    schema: &SchemaRef,
    time_zone: &str,
) -> Result<RecordBatch, String> {
    let decode_schema = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(in_zone(field.data_type(), time_zone))
            })
            .collect::<Vec<_>>(),
    ));
    let mut decoder = arrow_json::ReaderBuilder::new(Arc::clone(&decode_schema))
        .with_batch_size(rows.max(1))
        .build_decoder()
        .map_err(|error| error.to_string())?;
    let mut remaining = lines;
    while !remaining.is_empty() {
        let consumed = decoder
            .decode(remaining)
            .map_err(|error| error.to_string())?;
        if consumed == 0 {
            break;
        }
        remaining = &remaining[consumed..];
    }
    let decoded = decoder
        .flush()
        .map_err(|error| error.to_string())?
        .unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&decode_schema)));
    // Same instants, labelled with the schema's zone again.
    let columns = decoded
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| datafusion::arrow::compute::cast(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let batch =
        RecordBatch::try_new(Arc::clone(schema), columns).map_err(|error| error.to_string())?;
    Ok(batch)
}
