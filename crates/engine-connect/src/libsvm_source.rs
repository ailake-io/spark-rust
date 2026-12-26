//! Spark ML's `libsvm` data source: `label index:value ...` lines (1-based,
//! ascending indices) read as `label DOUBLE, features VECTOR`, as Spark's
//! `LibSVMFileFormat` / `MLUtils.parseLibSVMRecord` read them. Files are
//! listed as the binaryFile source lists them (partition directories
//! included). Options: `numFeatures` (else the largest index seen) and
//! `vectorType` (`sparse`, the default, or `dense`).

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, Float64Builder, Int8Builder, Int32Builder, ListBuilder, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use crate::ConnectError;

/// VectorUDT storage: type (0 sparse, 1 dense), size, indices, values.
fn vector_fields() -> Fields {
    Fields::from(vec![
        Field::new("type", DataType::Int8, false),
        Field::new("size", DataType::Int32, true),
        Field::new("indices", DataType::List(Arc::new(Field::new("element", DataType::Int32, false))), true),
        Field::new("values", DataType::List(Arc::new(Field::new("element", DataType::Float64, false))), true),
    ])
}

fn error(message: String) -> ConnectError {
    ConnectError::UnsupportedPlan(message)
}

/// One record: label and the 0-based indices with their values.
fn parse_line(line: &str) -> Result<(f64, Vec<i32>, Vec<f64>), ConnectError> {
    let mut items = line.split(' ');
    let label_text = items.next().unwrap_or_default();
    let label: f64 = label_text
        .parse()
        .map_err(|_| error(format!("[_JVM_EXCEPTION:java.lang.NumberFormatException,java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] For input string: \"{label_text}\"")))?;
    let mut indices = Vec::new();
    let mut values = Vec::new();
    let mut previous = -1i32;
    for item in items.filter(|item| !item.is_empty()) {
        let (index, value) = item.split_once(':').ok_or_else(|| {
            error(format!("[_JVM_EXCEPTION:java.lang.ArrayIndexOutOfBoundsException,java.lang.IndexOutOfBoundsException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] Index 1 out of bounds for length 1"))
        })?;
        let index: i32 = index
            .parse::<i32>()
            .map_err(|_| {
                error(format!("[_JVM_EXCEPTION:java.lang.NumberFormatException,java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] For input string: \"{index}\""))
            })?
            .wrapping_sub(1);
        let value: f64 = value.parse().map_err(|_| {
            error(format!("[_JVM_EXCEPTION:java.lang.NumberFormatException,java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] For input string: \"{value}\""))
        })?;
        if index <= previous {
            return Err(error(format!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] requirement failed: indices should be one-based and in ascending order; found current={}, previous={}; line=\"{line}\"",
                index + 1,
                previous + 1
            )));
        }
        previous = index;
        indices.push(index);
        values.push(value);
    }
    Ok((label, indices, values))
}

/// The libsvm source's partitions over `path`.
pub(crate) fn read(
    path: &str,
    options: &HashMap<String, &str>,
) -> Result<(SchemaRef, Vec<Vec<RecordBatch>>), ConnectError> {
    let num_features: Option<i32> = match options.get("numfeatures") {
        Some(text) => Some(text.trim().parse().map_err(|_| error(format!("Invalid numFeatures: {text}")))?),
        None => None,
    };
    let dense = match options.get("vectortype").map(|v| v.to_ascii_lowercase()) {
        None => false,
        Some(kind) if kind == "sparse" => false,
        Some(kind) if kind == "dense" => true,
        Some(kind) => {
            return Err(error(format!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] requirement failed: Invalid value for option vectorType: {kind}. Expected types are sparse and dense."
            )));
        }
    };
    let listing: HashMap<String, &str> = options
        .iter()
        .filter(|(k, _)| !matches!(k.as_str(), "numfeatures" | "vectortype"))
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    let (files_schema, partitions) = crate::binary_file::read(path, &listing)?;
    const FILE_COLUMNS: [&str; 4] = ["path", "modificationTime", "length", "content"];
    let partition_fields: Vec<_> =
        files_schema.fields().iter().filter(|f| !FILE_COLUMNS.contains(&f.name().as_str())).cloned().collect();
    // Parse everything first: without numFeatures the size is the largest index seen.
    let mut parsed = Vec::with_capacity(partitions.len());
    let mut largest = 0i32;
    for partition in &partitions {
        let mut batches = Vec::new();
        for batch in partition {
            let contents = batch
                .column_by_name("content")
                .map(|c| c.as_binary::<i32>().clone())
                .ok_or_else(|| error("libsvm source: file listing without content".into()))?;
            let mut rows = Vec::new();
            for file in 0..batch.num_rows() {
                let text = String::from_utf8_lossy(contents.value(file)).into_owned();
                for line in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
                    let record = parse_line(line)?;
                    if let Some(&last) = record.1.last() {
                        largest = largest.max(last + 1);
                    }
                    rows.push((file, record));
                }
            }
            batches.push((batch, rows));
        }
        parsed.push(batches);
    }
    let size = num_features.filter(|n| *n > 0).unwrap_or(largest);
    let rows: u64 = parsed.iter().flatten().map(|(_, rows)| rows.len() as u64).sum();
    // Dense rows hold `size` doubles each: stay within one Arrow buffer.
    if dense && rows.saturating_mul(size.max(0) as u64) > (i32::MAX as u64) / 8 {
        return Err(error(format!(
            "libsvm source: {rows} dense rows of {size} features exceed the memory a column can hold"
        )));
    }
    // Spark's SparseVector requires every index below the size.
    for (_, (_, indices, _)) in parsed.iter().flatten().flat_map(|(_, rows)| rows) {
        if let Some(&index) = indices.iter().find(|&&i| i < 0 || i >= size) {
            return Err(error(format!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException,java.lang.RuntimeException,java.lang.Exception,java.lang.Throwable] requirement failed: Index {index} out of bounds for vector of size {size}"
            )));
        }
    }
    let mut fields = vec![
        Arc::new(Field::new("label", DataType::Float64, true)),
        Arc::new(Field::new("features", DataType::Struct(vector_fields()), true)),
    ];
    fields.extend(partition_fields.iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))));
    let schema = Arc::new(Schema::new(fields));
    let mut out = Vec::with_capacity(parsed.len());
    for batches in parsed {
        let mut partition = Vec::with_capacity(batches.len());
        for (batch, rows) in batches {
            let mut labels = Float64Builder::new();
            let mut kinds = Int8Builder::new();
            let mut sizes = Int32Builder::new();
            let mut indices = ListBuilder::new(Int32Builder::new())
                .with_field(Arc::new(Field::new("element", DataType::Int32, false)));
            let mut values = ListBuilder::new(Float64Builder::new())
                .with_field(Arc::new(Field::new("element", DataType::Float64, false)));
            let mut files = Vec::with_capacity(rows.len());
            for (file, (label, idx, vals)) in &rows {
                files.push(*file as u32);
                labels.append_value(*label);
                if dense {
                    kinds.append_value(1);
                    sizes.append_null();
                    indices.append_null();
                    let mut row = vec![0.0; size.max(0) as usize];
                    for (i, v) in idx.iter().zip(vals) {
                        if let Some(slot) = row.get_mut(*i as usize) {
                            *slot = *v;
                        }
                    }
                    values.values().append_slice(&row);
                    values.append(true);
                } else {
                    kinds.append_value(0);
                    sizes.append_value(size);
                    indices.values().append_slice(idx);
                    indices.append(true);
                    values.values().append_slice(vals);
                    values.append(true);
                }
            }
            let features = StructArray::new(
                vector_fields(),
                vec![
                    Arc::new(kinds.finish()) as ArrayRef,
                    Arc::new(sizes.finish()),
                    Arc::new(indices.finish()),
                    Arc::new(values.finish()),
                ],
                None,
            );
            let mut columns: Vec<ArrayRef> = vec![Arc::new(labels.finish()), Arc::new(features)];
            let take = datafusion::arrow::array::UInt32Array::from(files);
            for field in &partition_fields {
                let column = batch
                    .column_by_name(field.name())
                    .cloned()
                    .ok_or_else(|| error(format!("libsvm source: missing partition column {}", field.name())))?;
                columns.push(datafusion::arrow::compute::take(&column, &take, None)?);
            }
            partition.push(RecordBatch::try_new(schema.clone(), columns)?);
        }
        out.push(partition);
    }
    Ok((schema, out))
}

#[cfg(test)]
mod tests {
    #[test]
    fn parses_records_as_spark() {
        let (label, indices, values) = super::parse_line("1 1:0.5 3:2.0").unwrap();
        assert_eq!((label, indices, values), (1.0, vec![0, 2], vec![0.5, 2.0]));
        assert!(super::parse_line("1 3:1 2:1").unwrap_err().to_string().contains("ascending order"));
    }
}
