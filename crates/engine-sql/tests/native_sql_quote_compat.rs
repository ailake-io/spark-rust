use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn quote_wraps_strings_and_backslash_escapes_single_quotes() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                quote('Don''t') AS apostrophe, \
                quote('') AS empty, \
                quote('猫''犬😀') AS unicode_with_apostrophe, \
                quote(CAST(NULL AS STRING)) AS null_value",
        )
        .await
        .expect("quote query should plan")
        .collect()
        .await
        .expect("quote query should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("quote should return STRING")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), "'Don\\'t'");
    assert_eq!(values[1].value(0), "''");
    assert_eq!(values[2].value(0), "'猫\\'犬😀'");
    assert!(values[3].is_null(0));
}
