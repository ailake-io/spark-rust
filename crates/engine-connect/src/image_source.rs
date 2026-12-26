//! Spark's `image` data source: files listed as the binaryFile source lists
//! them (partition directories, globs, recursive lookup), each decoded into
//! Spark's image struct (`origin`, `height`, `width`, `nChannels`, `mode`,
//! `data`). PNG decodes natively; with a JVM bridge configured, JPEGs and
//! formats only Java ImageIO reads go to the bridge's Spark
//! `ImageSchema.decode` (without one, JPEGs decode natively, close to it). Undecodable files are
//! Spark's invalid rows (-1 sizes, empty data) unless `dropInvalid`.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, Int32Array, StringArray, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use crate::{ConnectError, jvm_plugin};

struct Decoded {
    valid: bool,
    height: i32,
    width: i32,
    channels: i32,
    mode: i32,
    data: Vec<u8>,
}

impl Decoded {
    fn invalid() -> Self {
        Self { valid: false, height: -1, width: -1, channels: -1, mode: -1, data: Vec::new() }
    }
}

fn image_fields() -> Fields {
    Fields::from(vec![
        Field::new("origin", DataType::Utf8, true),
        Field::new("height", DataType::Int32, true),
        Field::new("width", DataType::Int32, true),
        Field::new("nChannels", DataType::Int32, true),
        Field::new("mode", DataType::Int32, true),
        Field::new("data", DataType::Binary, true),
    ])
}

/// Spark's origin: the file URI with an empty authority (`file:///d/a.jpg`).
fn origin(path: &str) -> String {
    match path.strip_prefix("file:") {
        Some(rest) if !rest.starts_with("//") => format!("file://{rest}"),
        _ => path.to_owned(),
    }
}

/// Whether these bytes go to Spark's own decoder: every JPEG (ImageIO's
/// IDCT, upsampling and color conversion, which the native decoder only
/// approximates for progressive, RGB and CMYK/YCCK files) and anything the
/// native decoder cannot read.
// ponytail: all JPEGs cross the bridge; route only the non-exact kinds if
// image reading throughput matters.
fn needs_jvm(bytes: &[u8], native: &Result<engine_ml::ImageData, engine_ml::ImageSchemaError>) -> bool {
    // A JPEG whose dimensions cannot be read is invalid, never forwarded.
    if bytes.starts_with(&[0xff, 0xd8]) {
        return engine_ml::jpeg_dimensions(bytes).is_ok();
    }
    native.is_err()
}

/// Whether the header announces more pixel bytes than a Java array holds
/// (Spark's decoder fails there too): such a file is an invalid row and
/// is never decoded, natively or by the bridge.
fn too_large(bytes: &[u8]) -> bool {
    let size = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") && bytes.len() >= 24 {
        let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]) as u64;
        let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]) as u64;
        Some((width, height))
    } else if bytes.starts_with(&[0xff, 0xd8]) {
        engine_ml::jpeg_dimensions(bytes).ok().map(|(w, h, _)| (w.max(0) as u64, h.max(0) as u64))
    } else {
        None
    };
    size.is_some_and(|(width, height)| width.saturating_mul(height).saturating_mul(4) > i32::MAX as u64)
}

/// Whether the native decoder may run: a PNG or JPEG header it parses
/// (the decoders also check the budget at every allocation).
fn natively_decodable(bytes: &[u8]) -> bool {
    (bytes.starts_with(b"\x89PNG\r\n\x1a\n") && bytes.len() >= 24)
        || (bytes.starts_with(&[0xff, 0xd8]) && engine_ml::jpeg_dimensions(bytes).is_ok())
}

fn bridge_configured() -> bool {
    std::env::var_os("SPARK_RUST_PLUGIN_HOME").is_some() || std::env::var_os("SPARK_RUST_PLUGIN_ADDR").is_some()
}

/// Spark's decoding of `images` (origin, bytes) through the JVM bridge.
async fn decode_with_jvm(images: &[(String, &[u8])]) -> Result<Vec<Decoded>, ConnectError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("origin", DataType::Utf8, true),
        Field::new("data", DataType::Binary, true),
    ]));
    let origins = StringArray::from_iter_values(images.iter().map(|(o, _)| o.as_str()));
    let data = BinaryArray::from_iter_values(images.iter().map(|(_, b)| *b));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(origins), Arc::new(data)])?;
    let mut ipc = Vec::new();
    {
        let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    let endpoint = jvm_plugin::bridge_endpoint();
    jvm_plugin::check_bridge(&endpoint)
        .await
        .map_err(|error| ConnectError::UnsupportedPlan(format!("JVM bridge unavailable at {endpoint}: {error}")))?;
    let answer = jvm_plugin::invoke_bridge_aux(&endpoint, "image_decode:", ipc, Vec::new())
        .await
        .map_err(|error| ConnectError::UnsupportedPlan(format!("JVM bridge image decoding failed: {error}")))?;
    let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(answer), None)?;
    let mut out = Vec::with_capacity(images.len());
    for batch in reader {
        let batch = batch?;
        let valid = batch.column(0).as_boolean();
        let int = |c: usize| batch.column(c).as_primitive::<datafusion::arrow::datatypes::Int32Type>().clone();
        let (height, width, channels, mode) = (int(1), int(2), int(3), int(4));
        let data = batch.column(5).as_binary::<i32>();
        for row in 0..batch.num_rows() {
            out.push(if valid.value(row) {
                Decoded {
                    valid: true,
                    height: height.value(row),
                    width: width.value(row),
                    channels: channels.value(row),
                    mode: mode.value(row),
                    data: data.value(row).to_vec(),
                }
            } else {
                Decoded::invalid()
            });
        }
    }
    Ok(out)
}

/// The image source's partitions over `path`.
pub(crate) async fn read(
    path: &str,
    options: &HashMap<String, &str>,
) -> Result<(SchemaRef, Vec<Vec<RecordBatch>>), ConnectError> {
    let drop_invalid = options.get("dropinvalid").is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let listing: HashMap<String, &str> =
        options.iter().filter(|(k, _)| k.as_str() != "dropinvalid").map(|(k, v)| (k.clone(), *v)).collect();
    let (files_schema, partitions) = crate::binary_file::read(path, &listing)?;
    const FILE_COLUMNS: [&str; 4] = ["path", "modificationTime", "length", "content"];
    let partition_fields: Vec<_> =
        files_schema.fields().iter().filter(|f| !FILE_COLUMNS.contains(&f.name().as_str())).cloned().collect();
    let mut fields = vec![Arc::new(Field::new("image", DataType::Struct(image_fields()), true))];
    fields.extend(partition_fields.iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))));
    let schema = Arc::new(Schema::new(fields));
    let jvm = bridge_configured();
    let mut out = Vec::with_capacity(partitions.len());
    for partition in partitions {
        let mut batches = Vec::with_capacity(partition.len());
        for batch in partition {
            let paths = batch.column_by_name("path").map(|c| c.as_string::<i32>().clone());
            let contents = batch.column_by_name("content").map(|c| c.as_binary::<i32>().clone());
            let (Some(paths), Some(contents)) = (paths, contents) else {
                return Err(ConnectError::UnsupportedPlan("image source: file listing without path/content".into()));
            };
            let origins: Vec<String> = (0..batch.num_rows()).map(|row| origin(paths.value(row))).collect();
            let mut decoded = Vec::with_capacity(batch.num_rows());
            let mut for_jvm = Vec::new();
            for (row, origin) in origins.iter().enumerate() {
                let bytes = contents.value(row);
                if too_large(bytes) {
                    decoded.push(Decoded::invalid());
                    continue;
                }
                let native = if natively_decodable(bytes) {
                    engine_ml::read_image(Some(origin.clone()), bytes)
                } else {
                    Err(engine_ml::ImageSchemaError::UnsupportedFormat("no PNG/JPEG header".into()))
                };
                if jvm && needs_jvm(bytes, &native) {
                    for_jvm.push(row);
                }
                decoded.push(match native {
                    Ok(image) => Decoded {
                        valid: true,
                        height: image.height,
                        width: image.width,
                        channels: image.n_channels,
                        mode: image.mode,
                        data: image.data,
                    },
                    Err(_) => Decoded::invalid(),
                });
            }
            if !for_jvm.is_empty() {
                let images: Vec<(String, &[u8])> =
                    for_jvm.iter().map(|&row| (origins[row].clone(), contents.value(row))).collect();
                for (row, image) in for_jvm.into_iter().zip(decode_with_jvm(&images).await?) {
                    decoded[row] = image;
                }
            }
            let keep: Vec<bool> = decoded.iter().map(|d| d.valid || !drop_invalid).collect();
            let kept = |values: Vec<i32>| -> ArrayRef { Arc::new(Int32Array::from(values)) };
            let rows: Vec<usize> = (0..decoded.len()).filter(|&row| keep[row]).collect();
            let mut data = BinaryBuilder::new();
            for &row in &rows {
                data.append_value(&decoded[row].data);
            }
            let image = StructArray::new(
                image_fields(),
                vec![
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|&r| origins[r].as_str()))) as ArrayRef,
                    kept(rows.iter().map(|&r| decoded[r].height).collect()),
                    kept(rows.iter().map(|&r| decoded[r].width).collect()),
                    kept(rows.iter().map(|&r| decoded[r].channels).collect()),
                    kept(rows.iter().map(|&r| decoded[r].mode).collect()),
                    Arc::new(data.finish()) as ArrayRef,
                ],
                None,
            );
            let mut columns: Vec<ArrayRef> = vec![Arc::new(image)];
            let filter = BooleanArray::from(keep);
            for field in &partition_fields {
                let column = batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!("image source: missing partition column {}", field.name()))
                })?;
                columns.push(datafusion::arrow::compute::filter(&column, &filter)?);
            }
            batches.push(RecordBatch::try_new(schema.clone(), columns)?);
        }
        out.push(batches);
    }
    Ok((schema, out))
}
