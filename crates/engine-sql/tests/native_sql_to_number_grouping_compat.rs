use datafusion::arrow::array::{Array, Decimal128Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn to_number_matches_common_digit_decimal_and_grouping_pictures() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "SELECT \
                to_number('454', '999') AS optional_digits, \
                to_number('045', '099') AS required_leading_zero, \
                to_number('$345', 'S$999,099.99') AS optional_groups_and_fraction, \
                try_to_number('12,34', '99,999') AS malformed_group",
        )
        .await
        .expect("common number pictures should plan")
        .collect()
        .await
        .expect("try_to_number should null malformed grouping");

    let batch = &batches[0];
    let optional_digits = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("to_number returns DECIMAL");
    assert_eq!(optional_digits.value(0), 454);

    let required_leading_zero = batch
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("to_number returns DECIMAL");
    assert_eq!(required_leading_zero.value(0), 45);

    let optional_groups_and_fraction = batch
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("to_number returns DECIMAL");
    assert_eq!(optional_groups_and_fraction.value(0), 34_500);
    assert_eq!(optional_groups_and_fraction.scale(), 2);

    let malformed_group = batch
        .column(3)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("try_to_number returns DECIMAL");
    assert!(malformed_group.is_null(0));
}

#[tokio::test]
async fn to_number_errors_on_malformed_grouping() {
    let session = NativeSession::new();
    let error = session
        .sql("SELECT to_number('12,34', '99,999')")
        .await
        .expect("to_number query should plan")
        .collect()
        .await
        .expect_err("to_number should reject a short non-leading group");

    assert!(
        error.to_string().contains(
            "[INVALID_FORMAT.MISMATCH_INPUT] The format is invalid: 99,999. The input \"STRING\" 12,34 does not match the format."
        ),
        "{error}"
    );
}
