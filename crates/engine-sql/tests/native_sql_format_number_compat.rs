use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

fn string_value<'a>(
    batch: &'a datafusion::arrow::record_batch::RecordBatch,
    index: usize,
) -> &'a StringArray {
    assert_eq!(batch.column(index).data_type(), &DataType::Utf8);
    batch
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("format_number should return STRING")
}

#[tokio::test]
async fn format_number_scale_groups_and_rounds_half_even() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                format_number(CAST('12332.123456' AS DECIMAL(18, 6)), 4) AS grouped, \
                format_number(CAST('2.5' AS DECIMAL(2, 1)), 0) AS even_down, \
                format_number(CAST('3.5' AS DECIMAL(2, 1)), 0) AS even_up, \
                format_number(CAST('-2.5' AS DECIMAL(3, 1)), 0) AS negative_even_down, \
                format_number(CAST('-3.5' AS DECIMAL(3, 1)), 0) AS negative_even_up, \
                format_number(CAST('2.665' AS DECIMAL(4, 3)), 2) AS fractional_even_down, \
                format_number(CAST('2.675' AS DECIMAL(4, 3)), 2) AS fractional_even_up, \
                format_number(CAST('999.995' AS DECIMAL(6, 3)), 2) AS carry_group ",
        )
        .await
        .expect("format_number scale query should plan")
        .collect()
        .await
        .expect("format_number scale query should execute");

    let batch = &batches[0];
    let expected = [
        "12,332.1235",
        "2",
        "4",
        "-2",
        "-4",
        "2.66",
        "2.68",
        "1,000.00",
    ];
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(
            string_value(batch, index).value(0),
            *expected,
            "format_number case {index}"
        );
    }
}

#[tokio::test]
async fn format_number_supports_basic_decimal_patterns() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                format_number(CAST('12345.6' AS DECIMAL(8, 1)), '#,##0.00') AS grouped_fixed, \
                format_number(CAST('123.4' AS DECIMAL(4, 1)), '00000.0000') AS zero_padded, \
                format_number(CAST('12332.123456' AS DECIMAL(18, 6)), \
                              '##################.###') AS optional_digits, \
                format_number(CAST('-1234.5' AS DECIMAL(7, 1)), '#,##0.0') AS negative, \
                format_number(CAST('12345.6' AS DECIMAL(8, 1)), '') AS empty_uses_default, \
                format_number(CAST('12345.6' AS DECIMAL(8, 1)), 0) AS zero_scale_default ",
        )
        .await
        .expect("format_number pattern query should plan")
        .collect()
        .await
        .expect("format_number pattern query should execute");

    let batch = &batches[0];
    let expected = [
        "12,345.60",
        "00123.4000",
        "12332.123",
        "-1,234.5",
        "12,346",
        "12,346",
    ];
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(
            string_value(batch, index).value(0),
            *expected,
            "format_number case {index}"
        );
    }
    assert_eq!(
        string_value(batch, 4).value(0),
        string_value(batch, 5).value(0),
        "Spark uses its default pattern when the string pattern is empty"
    );
}

#[tokio::test]
async fn format_number_propagates_nulls_and_returns_null_for_unsupported_formats() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                format_number(CAST(NULL AS DECIMAL(8, 2)), 2) AS null_number, \
                format_number(CAST('12.34' AS DECIMAL(5, 2)), CAST(NULL AS INT)) AS null_scale, \
                format_number(CAST('12.34' AS DECIMAL(5, 2)), CAST(NULL AS STRING)) AS null_pattern, \
                format_number(CAST('12.34' AS DECIMAL(5, 2)), -1) AS negative_scale, \
                format_number(CAST('12.34' AS DECIMAL(5, 2)), '0..0') AS malformed_pattern, \
                format_number(CAST('12.34' AS DECIMAL(5, 2)), '0,,0') AS malformed_grouping ",
        )
        .await
        .expect("format_number NULL/invalid query should plan")
        .collect()
        .await
        .expect("format_number should represent unsupported formats as NULL");

    let batch = &batches[0];
    for index in 0..6 {
        assert!(
            string_value(batch, index).is_null(0),
            "column {index} should be NULL"
        );
    }
}

#[tokio::test]
async fn format_number_matches_decimal_format_for_binary_floats_and_signed_zero() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                format_number(CAST(2.675 AS DOUBLE), 2) AS binary_below_tie, \
                format_number(CAST(2.685 AS DOUBLE), 2) AS binary_above_tie, \
                format_number(CAST(1.005 AS DOUBLE), 2) AS binary_tie_below, \
                format_number(CAST(-0.001 AS DOUBLE), 2) AS negative_rounds_to_zero, \
                format_number(CAST('-0.0' AS DOUBLE), 2) AS negative_zero, \
                format_number(CAST('-0.001' AS DECIMAL(5, 3)), 2) AS negative_decimal_zero, \
                format_number(CAST('NaN' AS DOUBLE), 2) AS nan, \
                format_number(CAST('Infinity' AS DOUBLE), 2) AS positive_infinity, \
                format_number(CAST('-Infinity' AS DOUBLE), 2) AS negative_infinity",
        )
        .await
        .expect("format_number float query should plan")
        .collect()
        .await
        .expect("format_number float query should execute");

    let batch = &batches[0];
    let expected = [
        "2.67", "2.69", "1.00", "-0.00", "-0.00", "-0.00", "NaN", "∞", "-∞",
    ];
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(
            string_value(batch, index).value(0),
            *expected,
            "format_number case {index}"
        );
    }
}
