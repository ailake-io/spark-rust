use engine_rdd::Rdd;
use flate2::read::GzDecoder;
use std::io::Read;

#[test]
fn compressed_text_matches_spark_partition_files() {
    let output = std::env::temp_dir().join(format!(
        "spark-rust-rdd-gzip-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let rdd = Rdd::parallelize(vec!["alpha", "é"], 4).unwrap();
    rdd.save_as_text_file_gzip(&output).unwrap();
    assert!(rdd.save_as_text_file_gzip(&output).is_err());
    assert_eq!(std::fs::read_dir(&output).unwrap().count(), 5);
    assert!(output.join("_SUCCESS").is_file());
    for (index, expected) in ["", "alpha\n", "", "é\n"].into_iter().enumerate() {
        let file = std::fs::File::open(output.join(format!("part-{index:05}.gz"))).unwrap();
        let mut text = String::new();
        GzDecoder::new(file).read_to_string(&mut text).unwrap();
        assert_eq!(text, expected);
    }
    std::fs::remove_dir_all(output).unwrap();
}
