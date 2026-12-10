use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_sql::NativeSession;

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        panic!("conv should return STRING, got {}", array.data_type());
    }
}

#[tokio::test]
async fn conv_matches_spark_base_sign_invalid_digit_and_non_ansi_overflow_behavior() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode for MySQL-compatible overflow result");
    let batches = session
        .sql(
            "SELECT \
                conv('100', 2, 10) AS binary_to_decimal, \
                conv(' 100 ', 2, 10) AS leading_space_stops_parse, \
                conv('100 ', 2, 10) AS trailing_space_stops_parse, \
                conv('ff', 16, 2) AS hexadecimal_to_binary, \
                conv(-10, 16, -10) AS negative_signed_result, \
                conv('-10', 16, 10) AS negative_unsigned_result, \
                conv('1G', 16, 10) AS invalid_digit_stops_parse, \
                conv('100', 1, 10) AS invalid_from_base, \
                conv('100', 2, 37) AS invalid_to_base, \
                conv('', 2, 10) AS empty_input, \
                conv('10000000000000000', 16, 16) AS overflow_saturates, \
                conv(CAST(NULL AS STRING), 2, 10) AS null_number, \
                conv('100', CAST(NULL AS INT), 10) AS null_from_base, \
                conv('100', 2, CAST(NULL AS INT)) AS null_to_base",
        )
        .await
        .expect("conv SQL should plan")
        .collect()
        .await
        .expect("conv SQL should execute with ANSI disabled");

    let batch = &batches[0];
    let expected = [
        Some("4"),
        Some("0"),
        Some("4"),
        Some("11111111"),
        Some("-16"),
        Some("18446744073709551600"),
        Some("1"),
        None,
        None,
        None,
        Some("FFFFFFFFFFFFFFFF"),
        None,
        None,
        None,
    ];
    for (column, expected) in batch.columns().iter().zip(expected) {
        assert_eq!(string_value(column.as_ref(), 0), expected);
    }
}

#[tokio::test]
async fn conv_raises_on_unsigned_64_bit_overflow_in_ansi_mode() {
    let session = NativeSession::new();
    assert_eq!(
        session
            .get_spark_config("spark.sql.ansi.enabled")
            .as_deref(),
        Some("true")
    );
    let error = session
        .sql("SELECT conv('10000000000000000', 16, 16)")
        .await
        .expect("overflow expression should plan")
        .collect()
        .await
        .expect_err("Spark ANSI mode raises for conv overflow");
    assert!(error.to_string().contains("numeric overflow in conv"));
}
