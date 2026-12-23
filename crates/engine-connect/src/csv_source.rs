//! Spark's CSV data source for local files: positional columns (`_c0..`
//! without a header), Spark's type inference, ragged rows padded or cut and
//! treated as malformed, corrupt records per `mode`, and partition columns.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;

use crate::file_selection::SelectedFile;
use crate::json_source::append_partitions;
use crate::xml_source::{decode_lines, is_timestamp};

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Mode {
    Permissive,
    DropMalformed,
    FailFast,
}

#[derive(Clone, Debug)]
pub(crate) struct CsvOptions {
    pub header: bool,
    pub infer_schema: bool,
    pub delimiter: u8,
    /// 0 disables quoting.
    pub quote: u8,
    pub escape: Option<u8>,
    pub comment: Option<u8>,
    pub terminator: Option<u8>,
    pub null_value: String,
    pub prefers_decimal: bool,
    pub mode: Mode,
    pub corrupt_column: String,
    /// `multiLine`: records may span lines, so files are not split.
    pub multi_line: bool,
}

impl Mode {
    pub(crate) fn parse(value: Option<&str>) -> Mode {
        match value.map(str::to_ascii_uppercase).as_deref() {
            Some("DROPMALFORMED") => Mode::DropMalformed,
            Some("FAILFAST") => Mode::FailFast,
            _ => Mode::Permissive,
        }
    }
}

/// One record: its fields (None = null) and its byte span in the file.
struct Record {
    fields: Vec<Option<String>>,
    span: (u64, u64),
}

/// Stream the records of `path` to `visit` (blank lines skipped, as Spark).
/// Only one record is held at a time, whatever the file size.
fn for_each_record(
    path: &str,
    (range_start, range_end): (u64, u64),
    options: &CsvOptions,
    mut visit: impl FnMut(Record) -> Result<(), String>,
) -> Result<(), String> {
    let mut builder = csv::ReaderBuilder::new();
    builder
        .has_headers(false)
        .flexible(true)
        .delimiter(options.delimiter)
        .comment(options.comment)
        .escape(options.escape)
        .double_quote(true);
    if options.quote == 0 {
        builder.quoting(false);
    } else {
        builder.quote(options.quote);
    }
    if let Some(terminator) = options.terminator {
        builder.terminator(csv::Terminator::Any(terminator));
    }
    let mut file = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
    std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(range_start))
        .map_err(|e| format!("{path}: {e}"))?;
    let file = std::io::Read::take(file, range_end - range_start);
    let mut reader = builder.from_reader(std::io::BufReader::with_capacity(1 << 20, file));
    let mut record = csv::StringRecord::new();
    loop {
        let start = reader.position().byte();
        match reader.read_record(&mut record) {
            Ok(false) => return Ok(()),
            Ok(true) => {
                if record.len() == 1 && record[0].is_empty() {
                    continue;
                }
                let fields = record
                    .iter()
                    .map(|field| {
                        (!field.is_empty() && field != options.null_value)
                            .then(|| field.to_string())
                    })
                    .collect();
                visit(Record {
                    fields,
                    span: (range_start + start, range_start + reader.position().byte()),
                })?;
            }
            Err(error) => return Err(format!("malformed CSV in {path}: {error}")),
        }
    }
}

/// Byte ranges of `path` that start at line starts, about `size` bytes
/// each (Spark's file splits): the whole file when it is small or records
/// may span lines.
pub(crate) fn line_ranges(path: &str, split: bool) -> Result<Vec<(u64, u64)>, String> {
    use std::io::{Read, Seek, SeekFrom};
    // One task per thread from 4 MiB files on.
    const SPLIT_BYTES: u64 = 4 << 20;
    let length = std::fs::metadata(path).map_err(|e| format!("{path}: {e}"))?.len();
    if !split || length <= SPLIT_BYTES {
        return Ok(vec![(0, length)]);
    }
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()) as u64;
    let size = (length / threads).max(SPLIT_BYTES);
    let mut file = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
    let mut bounds = vec![0_u64];
    let mut offset = size;
    let mut buffer = [0_u8; 64 * 1024];
    while offset < length {
        file.seek(SeekFrom::Start(offset)).map_err(|e| e.to_string())?;
        let mut position = offset;
        let found = loop {
            let read = file.read(&mut buffer).map_err(|e| e.to_string())?;
            if read == 0 {
                break None;
            }
            if let Some(at) = buffer[..read].iter().position(|&b| b == b'\n') {
                break Some(position + at as u64 + 1);
            }
            position += read as u64;
        };
        match found {
            Some(next) if next < length => {
                bounds.push(next);
                offset = next + size;
            }
            _ => break,
        }
    }
    bounds.push(length);
    Ok(bounds.windows(2).map(|w| (w[0], w[1])).collect())
}

/// The raw text of a record (for the corrupt-record column), read back from
/// the file only when a row is malformed.
fn raw_text(path: &str, (start, end): (u64, u64)) -> Result<String, String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
    file.seek(SeekFrom::Start(start)).map_err(|e| format!("{path}: {e}"))?;
    let mut bytes = vec![0; (end - start) as usize];
    file.read_exact(&mut bytes).map_err(|e| format!("{path}: {e}"))?;
    Ok(String::from_utf8_lossy(&bytes).trim_end_matches(['\n', '\r']).to_string())
}

/// Inferred column type, in Spark's widening order.
#[derive(Clone, Copy, PartialEq)]
enum T {
    Null,
    Int,
    Long,
    Decimal(u8, i8),
    Double,
    Bool,
    Date,
    Timestamp,
    Str,
}

fn valid_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let number = |range: std::ops::Range<usize>| text[range].parse::<u32>().ok();
    let (Some(year), Some(month), Some(day)) = (number(0..4), number(5..7), number(8..10)) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
}

fn is_special_double(text: &str) -> bool {
    matches!(text, "NaN" | "Infinity" | "-Infinity" | "+Infinity")
}

fn infer(text: &str, prefers_decimal: bool) -> T {
    if text.parse::<i32>().is_ok() {
        return T::Int;
    }
    if text.parse::<i64>().is_ok() {
        return T::Long;
    }
    let numeric = text.bytes().any(|b| b.is_ascii_digit())
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'+' | b'.' | b'e' | b'E'));
    if numeric && text.parse::<f64>().is_ok() {
        let unsigned = text.trim_start_matches(['-', '+']);
        if unsigned.bytes().all(|b| b.is_ascii_digit()) {
            let digits = unsigned.trim_start_matches('0').len().max(1);
            if digits <= 38 {
                return T::Decimal(digits as u8, 0);
            }
        } else if prefers_decimal && !unsigned.contains(['e', 'E']) {
            let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
            let precision = format!("{whole}{fraction}")
                .trim_start_matches('0')
                .len()
                .max(1)
                .max(fraction.len());
            if precision <= 38 {
                return T::Decimal(precision as u8, fraction.len() as i8);
            }
        }
        return T::Double;
    }
    if is_special_double(text) {
        return T::Double;
    }
    if valid_date(text) {
        return T::Date;
    }
    if is_timestamp(text) && valid_date(&text[..10]) {
        return T::Timestamp;
    }
    if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        return T::Bool;
    }
    T::Str
}

fn widen(a: (u8, i8), b: (u8, i8)) -> T {
    let scale = a.1.max(b.1);
    let integral = (a.0 as i16 - a.1 as i16).max(b.0 as i16 - b.1 as i16);
    T::Decimal((integral + scale as i16).min(38) as u8, scale)
}

fn as_decimal(t: T) -> Option<(u8, i8)> {
    match t {
        T::Int => Some((10, 0)),
        T::Long => Some((20, 0)),
        T::Decimal(p, s) => Some((p, s)),
        _ => None,
    }
}

fn merge(a: T, b: T) -> T {
    match (a, b) {
        (a, b) if a == b => a,
        (T::Null, other) | (other, T::Null) => other,
        (T::Int, T::Long) | (T::Long, T::Int) => T::Long,
        (T::Double, x) | (x, T::Double) if as_decimal(x).is_some() => T::Double,
        (x, y) if as_decimal(x).is_some() && as_decimal(y).is_some() => {
            widen(as_decimal(x).unwrap(), as_decimal(y).unwrap())
        }
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => T::Timestamp,
        _ => T::Str,
    }
}

fn arrow_type(t: T) -> DataType {
    match t {
        T::Null | T::Str => DataType::Utf8,
        T::Int => DataType::Int32,
        T::Long => DataType::Int64,
        T::Decimal(p, s) => DataType::Decimal128(p, s),
        T::Double => DataType::Float64,
        T::Bool => DataType::Boolean,
        T::Date => DataType::Date32,
        T::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    }
}

/// `text` as a JSON value of `data_type`; Err when Spark fails the field.
fn convert(text: &str, data_type: &DataType) -> Result<Value, ()> {
    let integer = |min: i64, max: i64| match text.parse::<i64>() {
        Ok(v) if (min..=max).contains(&v) => Ok(Value::from(v)),
        _ => Err(()),
    };
    match data_type {
        DataType::Int8 => integer(i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => integer(i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => integer(i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => integer(i64::MIN, i64::MAX),
        DataType::Float32 | DataType::Float64 => {
            if is_special_double(text) {
                // ponytail: NaN/Infinity read as null (JSON cannot carry them).
                return Ok(Value::Null);
            }
            match text.parse::<f64>() {
                Ok(v) if v.is_finite() && text.bytes().any(|b| b.is_ascii_digit()) => {
                    Ok(serde_json::Number::from_f64(v).map_or(Value::Null, Value::Number))
                }
                _ => Err(()),
            }
        }
        DataType::Decimal128(precision, scale) => {
            let unsigned = text.trim_start_matches(['-', '+']);
            let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
            let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
            let integral = whole.trim_start_matches('0').len();
            if whole.is_empty() && fraction.is_empty()
                || !digits(whole)
                || !digits(fraction)
                || integral > (*precision as i16 - *scale as i16).max(0) as usize
            {
                return Err(());
            }
            serde_json::from_str::<Value>(&format!(
                "{}{}{}",
                if text.starts_with('-') { "-" } else { "" },
                if whole.is_empty() { "0" } else { whole },
                if fraction.is_empty() {
                    String::new()
                } else {
                    format!(".{fraction}")
                }
            ))
            .map_err(|_| ())
        }
        DataType::Boolean => {
            if text.eq_ignore_ascii_case("true") {
                Ok(Value::Bool(true))
            } else if text.eq_ignore_ascii_case("false") {
                Ok(Value::Bool(false))
            } else {
                Err(())
            }
        }
        DataType::Date32 => valid_date(text)
            .then(|| Value::String(text.into()))
            .ok_or(()),
        DataType::Timestamp(..) => (valid_date(text)
            || (is_timestamp(text) && valid_date(&text[..10])))
        .then(|| Value::String(text.into()))
        .ok_or(()),
        _ => Ok(Value::String(text.into())),
    }
}

/// Header names: empty ones are `_c<i>`, case-insensitive duplicates get
/// their index appended, as Spark does.
fn column_names(header: Option<&[Option<String>]>, count: usize) -> Vec<String> {
    let names = (0..count)
        .map(|i| {
            header
                .and_then(|h| h.get(i).cloned().flatten())
                .unwrap_or_else(|| format!("_c{i}"))
        })
        .collect::<Vec<_>>();
    names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let duplicate = names
                .iter()
                .filter(|other| other.eq_ignore_ascii_case(name))
                .count()
                > 1;
            if duplicate && header.is_some() {
                format!("{name}{i}")
            } else {
                name.clone()
            }
        })
        .collect()
}

/// Rows converted per batch: memory stays bounded on large inputs.
const BATCH_ROWS: usize = 8192;

/// Read `files` in two streaming passes (header and inference, then rows).
/// `time_zone` reads zone-less timestamps.
pub(crate) fn read_csv(
    files: &[SelectedFile],
    options: &CsvOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    read_csv_columns(files, options, schema, time_zone, None)
}

/// Like [`read_csv`], parsing only the `required` data columns, as Spark's
/// CSV column pruning does: other columns come back null, and a row is
/// malformed only when a required value fails to convert (a wrong field
/// count matters only when every column is required).
pub(crate) fn read_csv_columns(
    files: &[SelectedFile],
    options: &CsvOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
    required: Option<&[String]>,
) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    read_csv_impl(files, options, schema, time_zone, required, false)
}

/// The output schema only (inference pass, no row conversion).
pub(crate) fn csv_schema(
    files: &[SelectedFile],
    options: &CsvOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
) -> Result<SchemaRef, String> {
    Ok(read_csv_impl(files, options, schema, time_zone, None, true)?.0)
}

fn read_csv_impl(
    files: &[SelectedFile],
    options: &CsvOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
    required: Option<&[String]>,
    schema_only: bool,
) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    if files.is_empty() {
        if let Some(schema) = schema {
            return Ok((schema, Vec::new()));
        }
        return Err(
            "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for CSV. It must be specified manually. SQLSTATE: 42KD9"
                .into(),
        );
    }
    // (file index, byte range) units read in parallel, in file order.
    let mut tasks: Vec<(usize, (u64, u64))> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        for range in line_ranges(&file.path, !options.multi_line)? {
            tasks.push((index, range));
        }
    }
    let partition_names = files
        .iter()
        .flat_map(|f| f.partitions.iter().map(|(k, _)| k.clone()))
        .collect::<Vec<_>>();
    let user_schema = schema.is_some();
    let data_schema: SchemaRef = match schema.as_ref() {
        Some(schema) => Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .filter(|f| !partition_names.contains(f.name()))
                .cloned()
                .collect::<Vec<_>>(),
        )),
        None => {
            // Per file (in parallel): header, first row length, column types.
            let infer_file = |&(file_index, range): &(usize, (u64, u64))| -> Result<(Option<Vec<Option<String>>>, Option<usize>, Vec<T>), String> {
                let file = &files[file_index];
                let mut header = None;
                let mut first_len = None;
                let mut types: Vec<T> = Vec::new();
                let mut first = range.0 == 0;
                for_each_record(&file.path, range, options, |record| {
                    let is_header = options.header && first;
                    first = false;
                    if is_header {
                        header = Some(record.fields);
                        return Ok(());
                    }
                    first_len.get_or_insert(record.fields.len());
                    if options.infer_schema {
                        for (i, field) in record.fields.iter().enumerate() {
                            if let Some(text) = field {
                                if i >= types.len() {
                                    types.resize(i + 1, T::Null);
                                }
                                types[i] = merge(types[i], infer(text, options.prefers_decimal));
                            }
                        }
                    }
                    Ok(())
                })?;
                Ok((header, first_len, types))
            };
            let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
            let mut header: Option<Vec<Option<String>>> = None;
            let mut first_len: Option<usize> = None;
            let mut types: Vec<T> = Vec::new();
            for chunk in tasks.chunks(threads) {
                let results = std::thread::scope(|scope| {
                    let handles = chunk
                        .iter()
                        .map(|task| scope.spawn(move || infer_file(task)))
                        .collect::<Vec<_>>();
                    handles
                        .into_iter()
                        .map(|h| h.join().unwrap_or_else(|_| Err("CSV reader thread panicked".into())))
                        .collect::<Vec<_>>()
                });
                for result in results {
                    let (file_header, file_len, file_types) = result?;
                    if header.is_none() {
                        header = file_header;
                    }
                    if first_len.is_none() {
                        first_len = file_len;
                    }
                    if types.len() < file_types.len() {
                        types.resize(file_types.len(), T::Null);
                    }
                    for (i, t) in file_types.into_iter().enumerate() {
                        types[i] = merge(types[i], t);
                    }
                }
            }
            let count = header.as_ref().map(Vec::len).or(first_len).unwrap_or(0);
            let names = column_names(header.as_deref(), count);
            let fields = names
                .into_iter()
                .enumerate()
                .map(|(i, name)| {
                    let t = if options.infer_schema {
                        types.get(i).copied().unwrap_or(T::Null)
                    } else {
                        T::Str
                    };
                    Field::new(name, arrow_type(t), true)
                })
                .collect::<Vec<_>>();
            Arc::new(Schema::new(fields))
        }
    };
    let corrupt_index = data_schema
        .fields()
        .iter()
        .position(|f| f.name() == &options.corrupt_column && user_schema);
    let value_count = data_schema.fields().len() - usize::from(corrupt_index.is_some());
    let required = required.filter(|names| {
        !data_schema
            .fields()
            .iter()
            .enumerate()
            .all(|(i, f)| Some(i) == corrupt_index || names.contains(f.name()))
    });
    // Pre-escaped `"name":` keys of the JSON line written per row.
    let keys = data_schema
        .fields()
        .iter()
        .map(|f| format!("{}:", Value::String(f.name().clone())))
        .collect::<Vec<_>>();
    let corrupt_key = format!("{}:", Value::String(options.corrupt_column.clone()));
    let read_file = |(file_index, range): (usize, (u64, u64))| -> Result<Vec<RecordBatch>, String> {
        let file = &files[file_index];
        let mut batches = Vec::new();
        let mut lines: Vec<u8> = Vec::with_capacity(1 << 20);
        let mut rows = 0_usize;
        let mut flush = |lines: &mut Vec<u8>, rows: &mut usize| -> Result<(), String> {
            let data = decode_lines(lines, *rows, &data_schema, time_zone)?;
            let row_files = vec![file_index; *rows];
            let (_, batch) = append_partitions(files, schema.as_ref(), data, &row_files)?;
            batches.push(batch);
            lines.clear();
            *rows = 0;
            Ok(())
        };
        let mut first = range.0 == 0;
        for_each_record(&file.path, range, options, |record| {
            let is_header = options.header && first;
            first = false;
            if is_header {
                return Ok(());
            }
            let mark = lines.len();
            let mut malformed = required.is_none() && record.fields.len() != value_count;
            lines.push(b'{');
            let mut token = 0;
            for (index, field) in data_schema.fields().iter().enumerate() {
                if Some(index) == corrupt_index {
                    continue;
                }
                let wanted = required.is_none_or(|names| names.contains(field.name()));
                let value = match record.fields.get(token).and_then(Option::as_deref).filter(|_| wanted) {
                    None => None,
                    Some(text) => convert(text, field.data_type()).map_or_else(
                        |()| {
                            malformed = true;
                            None
                        },
                        Some,
                    ),
                };
                token += 1;
                if let Some(value) = value {
                    if lines.len() > mark + 1 {
                        lines.push(b',');
                    }
                    lines.extend_from_slice(keys[index].as_bytes());
                    serde_json::to_writer(&mut lines, &value).map_err(|e| e.to_string())?;
                }
            }
            if malformed {
                match options.mode {
                    Mode::DropMalformed => {
                        lines.truncate(mark);
                        return Ok(());
                    }
                    Mode::FailFast => {
                        return Err(format!(
                            "[FAILED_READ_FILE.NO_HINT] Encountered error while reading file file://{}.  SQLSTATE: KD001",
                            file.path
                        ));
                    }
                    Mode::Permissive => {
                        if corrupt_index.is_some() {
                            if lines.len() > mark + 1 {
                                lines.push(b',');
                            }
                            lines.extend_from_slice(corrupt_key.as_bytes());
                            serde_json::to_writer(
                                &mut lines,
                                &Value::String(raw_text(&file.path, record.span)?),
                            )
                            .map_err(|e| e.to_string())?;
                        }
                    }
                }
            }
            lines.extend_from_slice(b"}\n");
            rows += 1;
            if rows >= BATCH_ROWS {
                flush(&mut lines, &mut rows)?;
            }
            Ok(())
        })?;
        if rows > 0 {
            flush(&mut lines, &mut rows)?;
        }
        Ok(batches)
    };
    // Files are parsed in parallel; batches keep file order.
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let mut batches: Vec<RecordBatch> = Vec::new();
    let read_tasks = if schema_only { &[][..] } else { &tasks[..] };
    for chunk in read_tasks.chunks(threads) {
        let results = std::thread::scope(|scope| {
            let handles = chunk
                .iter()
                .map(|&task| scope.spawn(move || read_file(task)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| Err("CSV reader thread panicked".into())))
                .collect::<Vec<_>>()
        });
        for result in results {
            batches.extend(result?);
        }
    }
    let empty = decode_lines(b"", 0, &data_schema, time_zone)?;
    let (schema, empty) = append_partitions(files, schema.as_ref(), empty, &[])?;
    let batches = if batches.is_empty() { vec![empty] } else { batches };
    Ok((schema, batches))
}

/// A CSV scan read when executed, parsing only the projected columns
/// (Spark's `spark.sql.csv.parser.columnPruning.enabled`): `count()` under
/// DROPMALFORMED/FAILFAST neither drops nor fails rows.
#[derive(Debug)]
pub(crate) struct CsvTable {
    pub files: Vec<SelectedFile>,
    pub options: CsvOptions,
    pub schema: Option<SchemaRef>,
    pub output_schema: SchemaRef,
    pub time_zone: String,
}

#[tonic::async_trait]
impl datafusion::catalog::TableProvider for CsvTable {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }
    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        _filters: &[datafusion::logical_expr::Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let required = projection.map(|indexes| {
            indexes
                .iter()
                .map(|&i| self.output_schema.field(i).name().clone())
                .collect::<Vec<_>>()
        });
        let (schema, batches) = read_csv_columns(
            &self.files,
            &self.options,
            self.schema.clone(),
            &self.time_zone,
            required.as_deref(),
        )
        .map_err(datafusion::error::DataFusionError::Execution)?;
        let exec = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[batches],
            schema,
            projection.map(<[usize]>::to_vec),
        )?;
        Ok(exec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_and_flags_like_spark() {
        let fold = |values: &[&str]| values.iter().map(|v| infer(v, false)).fold(T::Null, merge);
        assert!(fold(&["1", "x"]) == T::Str);
        assert!(fold(&["2.5", "3", "5"]) == T::Double);
        assert!(fold(&["1", "3000000000"]) == T::Long);
        assert!(fold(&["2024-01-02", "2024-01-03 04:05:06"]) == T::Timestamp);
        assert!(fold(&["2024-01-02", "bad"]) == T::Str);
        assert!(fold(&["12345678901234567890123"]) == T::Decimal(23, 0));
        assert!(convert("x", &DataType::Int32).is_err());
        assert!(convert("2024-02-30", &DataType::Date32).is_err());
        assert_eq!(
            column_names(Some(&[Some("a".into()), None, Some("A".into())]), 3),
            ["a0", "_c1", "A2"]
        );
    }
}
