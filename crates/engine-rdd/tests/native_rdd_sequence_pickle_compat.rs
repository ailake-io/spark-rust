use engine_rdd::{Rdd, RddError};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_OUTPUT_ID: AtomicU64 = AtomicU64::new(0);

struct TestOutput(PathBuf);

impl TestOutput {
    fn new(label: &str) -> Self {
        if let Some(root) = std::env::var_os("SPARK_RDD_PARITY_OUTPUT_DIR") {
            let path = PathBuf::from(root).join(label);
            fs::create_dir_all(path.parent().expect("parity output parent"))
                .expect("create parity output root");
            let _ = fs::remove_dir_all(&path);
            return Self(path);
        }

        let id = NEXT_OUTPUT_ID.fetch_add(1, Ordering::Relaxed);
        Self(std::env::temp_dir().join(format!(
            "spark-rust-rdd-{label}-{}-{id}",
            std::process::id()
        )))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestOutput {
    fn drop(&mut self) {
        if std::env::var_os("SPARK_RDD_PARITY_OUTPUT_DIR").is_none() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

struct SequenceFile {
    key_class: String,
    value_class: String,
    compressed: bool,
    block_compressed: bool,
    records: Vec<(Vec<u8>, Vec<u8>)>,
}

fn read_vint(bytes: &[u8], offset: &mut usize) -> i64 {
    let first = *bytes.get(*offset).expect("vint marker") as i8;
    *offset += 1;
    if first >= -112 {
        return i64::from(first);
    }

    let (size, negative) = if first < -120 {
        (
            usize::try_from(-119 - first).expect("negative vint size"),
            true,
        )
    } else {
        (
            usize::try_from(-111 - first).expect("positive vint size"),
            false,
        )
    };
    let mut value = 0_i64;
    for byte in bytes.get(*offset..*offset + size).expect("vint bytes") {
        value = (value << 8) | i64::from(*byte);
    }
    *offset += size;
    if negative { value ^ -1 } else { value }
}

fn read_hadoop_text(bytes: &[u8], offset: &mut usize) -> String {
    let length = usize::try_from(read_vint(bytes, offset)).expect("text length");
    let end = *offset + length;
    let value = String::from_utf8(bytes.get(*offset..end).expect("text bytes").to_vec())
        .expect("valid UTF-8 class name");
    *offset = end;
    value
}

fn parse_sequence_file(bytes: &[u8]) -> SequenceFile {
    assert!(bytes.starts_with(b"SEQ\x06"));
    let mut offset = 4;
    let key_class = read_hadoop_text(bytes, &mut offset);
    let value_class = read_hadoop_text(bytes, &mut offset);
    let compressed = *bytes.get(offset).expect("compression flag") != 0;
    let block_compressed = *bytes.get(offset + 1).expect("block compression flag") != 0;
    offset += 2;
    if compressed {
        let _codec_class = read_hadoop_text(bytes, &mut offset);
    }
    let metadata_entries = i32::from_be_bytes(
        bytes
            .get(offset..offset + 4)
            .expect("metadata entry count")
            .try_into()
            .expect("four bytes"),
    );
    assert_eq!(metadata_entries, 0, "writer should emit empty metadata");
    offset += 4 + 16; // metadata size and per-file sync marker

    let mut records = Vec::new();
    while offset < bytes.len() {
        let record_length = i32::from_be_bytes(
            bytes
                .get(offset..offset + 4)
                .expect("record length")
                .try_into()
                .expect("four bytes"),
        );
        offset += 4;
        if record_length == -1 {
            offset += 16; // sync marker before a large record
            continue;
        }
        assert!(record_length >= 0);
        let key_length = i32::from_be_bytes(
            bytes
                .get(offset..offset + 4)
                .expect("key length")
                .try_into()
                .expect("four bytes"),
        );
        offset += 4;
        assert!(key_length >= 0 && key_length <= record_length);
        let key_length = key_length as usize;
        let value_length = record_length as usize - key_length;
        let key = bytes
            .get(offset..offset + key_length)
            .expect("key payload")
            .to_vec();
        offset += key_length;
        let value = bytes
            .get(offset..offset + value_length)
            .expect("value payload")
            .to_vec();
        offset += value_length;
        records.push((key, value));
    }

    SequenceFile {
        key_class,
        value_class,
        compressed,
        block_compressed,
        records,
    }
}

fn part_files(path: &Path) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(path)
        .expect("output directory")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|file| {
            file.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("part-"))
        })
        .collect();
    files.sort();
    files
}

fn decode_text_value(bytes: &[u8]) -> String {
    let mut offset = 0;
    let length = usize::try_from(read_vint(bytes, &mut offset)).expect("text length");
    String::from_utf8(bytes[offset..offset + length].to_vec()).expect("UTF-8 text value")
}

#[test]
fn sequence_file_writes_v6_int_and_text_records_by_partition() {
    let output = TestOutput::new("sequence-text");
    let rdd = Rdd::parallelize(
        vec![
            (1_i32, "a".to_owned()),
            (2_i32, "é".to_owned()),
            (3_i32, "c".to_owned()),
        ],
        2,
    )
    .expect("pair RDD");
    rdd.save_as_sequence_file(output.path())
        .expect("write SequenceFile");

    assert!(output.path().join("_SUCCESS").is_file());
    let files = part_files(output.path());
    assert_eq!(files.len(), 2);

    let mut decoded = Vec::new();
    for file in files {
        let data = fs::read(file).expect("SequenceFile bytes");
        let sequence = parse_sequence_file(&data);
        assert_eq!(sequence.key_class, "org.apache.hadoop.io.IntWritable");
        assert_eq!(sequence.value_class, "org.apache.hadoop.io.Text");
        assert!(!sequence.compressed);
        assert!(!sequence.block_compressed);
        for (key, value) in sequence.records {
            let key = i32::from_be_bytes(key.try_into().expect("IntWritable is four bytes"));
            decoded.push((key, decode_text_value(&value)));
        }
    }
    decoded.sort();
    assert_eq!(
        decoded,
        vec![
            (1, "a".to_owned()),
            (2, "é".to_owned()),
            (3, "c".to_owned())
        ]
    );
}

#[test]
fn sequence_file_keeps_empty_typed_partitions_and_rejects_existing_paths() {
    let output = TestOutput::new("sequence-empty");
    let empty = Rdd::<(i32, i32)>::parallelize(Vec::new(), 3).expect("empty typed RDD");
    empty
        .save_as_sequence_file(output.path())
        .expect("write empty SequenceFile");

    assert!(output.path().join("_SUCCESS").is_file());
    let files = part_files(output.path());
    assert_eq!(files.len(), 3);
    for file in files {
        let sequence = parse_sequence_file(&fs::read(file).expect("empty SequenceFile bytes"));
        assert_eq!(sequence.key_class, "org.apache.hadoop.io.IntWritable");
        assert_eq!(sequence.value_class, "org.apache.hadoop.io.IntWritable");
        assert!(sequence.records.is_empty());
    }

    let existing = TestOutput::new("sequence-existing");
    fs::create_dir_all(existing.path()).expect("existing directory");
    fs::write(existing.path().join("keep"), b"keep").expect("existing content");
    assert!(matches!(
        Rdd::parallelize(vec![(1_i32, 2_i32)], 1)
            .expect("pair RDD")
            .save_as_sequence_file(existing.path()),
        Err(RddError::Io(_))
    ));
    assert_eq!(
        fs::read(existing.path().join("keep")).expect("preserved file"),
        b"keep"
    );
}

#[test]
fn pickle_file_writes_null_bytes_writable_batches_and_empty_partitions() {
    let output = TestOutput::new("pickle-batches");
    let values = Rdd::parallelize(vec![10_i32, 20, 30, 40], 2).expect("values RDD");
    values
        .save_as_pickle_file(output.path(), 1)
        .expect("write pickle file");

    assert!(output.path().join("_SUCCESS").is_file());
    let files = part_files(output.path());
    assert_eq!(files.len(), 2);
    for file in files {
        let sequence = parse_sequence_file(&fs::read(file).expect("pickle SequenceFile bytes"));
        assert_eq!(sequence.key_class, "org.apache.hadoop.io.NullWritable");
        assert_eq!(sequence.value_class, "org.apache.hadoop.io.BytesWritable");
        assert!(!sequence.compressed);
        assert!(!sequence.block_compressed);
        assert_eq!(
            sequence.records.len(),
            1,
            "each partition batches its values"
        );
        let (key, writable) = &sequence.records[0];
        assert!(key.is_empty(), "NullWritable has no payload");
        let payload_length = i32::from_be_bytes(
            writable[..4]
                .try_into()
                .expect("BytesWritable length prefix"),
        );
        assert_eq!(payload_length as usize, writable.len() - 4);
        let java_object = &writable[4..];
        assert!(java_object.starts_with(&[0xac, 0xed, 0x00, 0x05]));
        assert!(java_object.windows(2).any(|bytes| bytes == [0x80, 0x03]));
    }

    let empty_output = TestOutput::new("pickle-empty");
    let empty = Rdd::<i32>::parallelize(Vec::new(), 3).expect("empty values RDD");
    empty
        .save_as_pickle_file(empty_output.path(), 0)
        .expect("write empty pickle file with adaptive batches");
    assert!(empty_output.path().join("_SUCCESS").is_file());
    let empty_files = part_files(empty_output.path());
    assert_eq!(empty_files.len(), 3);
    for file in empty_files {
        let sequence = parse_sequence_file(&fs::read(file).expect("empty pickle bytes"));
        assert_eq!(sequence.key_class, "org.apache.hadoop.io.NullWritable");
        assert_eq!(sequence.value_class, "org.apache.hadoop.io.BytesWritable");
        assert!(sequence.records.is_empty());
    }
}

#[test]
fn pickle_file_rejects_negative_batch_size_before_creating_output() {
    let output = TestOutput::new("pickle-invalid-batch");
    let values = Rdd::parallelize(vec![10_i32], 1).expect("values RDD");
    assert_eq!(
        values.save_as_pickle_file(output.path(), -1),
        Err(RddError::InvalidPickleBatchSize)
    );
    assert!(!output.path().exists());
}
