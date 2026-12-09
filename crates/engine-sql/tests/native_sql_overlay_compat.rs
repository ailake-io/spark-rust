use datafusion::arrow::array::{Array, BinaryArray, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn overlay_matches_spark_string_and_binary_default_and_length_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                overlay('abcdef', 'XY', 2) AS string_default_length, \
                overlay('abcdef', 'XY', 2, 0) AS string_zero_length, \
                overlay('abcdef', 'XY', 2, 3) AS string_explicit_length, \
                overlay('abcdef', 'XY', 2, -2) AS string_negative_length, \
                overlay('😀abc', '猫', 2, 1) AS string_unicode, \
                overlay(x'616263646566', x'5859', 2) AS binary_default_length, \
                overlay(x'616263646566', x'5859', 2, 0) AS binary_zero_length, \
                overlay(x'616263646566', x'5859', 2, 3) AS binary_explicit_length, \
                overlay(x'616263646566', x'5859', 2, -2) AS binary_negative_length",
        )
        .await
        .expect("overlay SQL should plan")
        .collect()
        .await
        .expect("overlay SQL should execute");

    let batch = &batches[0];
    let strings = (0..5)
        .map(|column| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("STRING overlay should preserve STRING type")
        })
        .collect::<Vec<_>>();
    assert_eq!(strings[0].value(0), "aXYdef");
    assert_eq!(strings[1].value(0), "aXYbcdef");
    assert_eq!(strings[2].value(0), "aXYef");
    // A negative length means use the replacement's character length.
    assert_eq!(strings[3].value(0), "aXYdef");
    assert_eq!(strings[4].value(0), "😀猫bc");

    let binaries = (5..9)
        .map(|column| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BINARY overlay should preserve BINARY type")
        })
        .collect::<Vec<_>>();
    assert_eq!(binaries[0].value(0), b"aXYdef");
    assert_eq!(binaries[1].value(0), b"aXYbcdef");
    assert_eq!(binaries[2].value(0), b"aXYef");
    assert_eq!(binaries[3].value(0), b"aXYdef");
}

#[tokio::test]
async fn overlay_propagates_null_for_each_argument() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                overlay(CAST(NULL AS STRING), 'x', 1) AS null_input, \
                overlay('abc', CAST(NULL AS STRING), 1) AS null_replacement, \
                overlay('abc', 'x', CAST(NULL AS INT)) AS null_position, \
                overlay('abc', 'x', 1, CAST(NULL AS INT)) AS null_length, \
                overlay(CAST(NULL AS BINARY), x'78', 1) AS null_binary_input",
        )
        .await
        .expect("overlay NULL SQL should plan")
        .collect()
        .await
        .expect("overlay NULL SQL should execute");

    for column in &batches[0].columns()[..4] {
        let values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING NULL overlay should return STRING");
        assert!(values.is_null(0));
    }
    let binary = batches[0]
        .column(4)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("BINARY NULL overlay should return BINARY");
    assert!(binary.is_null(0));
}
