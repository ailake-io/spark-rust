use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn translate_maps_unicode_codepoints_and_deletes_unmapped_targets() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT translate('AaBbCc', 'abc', '123') AS basic, translate('abcdef', 'abc', 'X') AS delete_tail, translate('a🐈é🐈', '🐈é', '🦊') AS unicode, translate('aba', 'aba', '123') AS duplicate_from")
        .await
        .expect("translate expressions should plan")
        .collect()
        .await
        .expect("translate expressions should execute");

    let result = batches[0]
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("STRING result")
        })
        .collect::<Vec<_>>();
    assert_eq!(result[0].value(0), "A1B2C3");
    assert_eq!(result[1].value(0), "Xdef");
    assert_eq!(result[2].value(0), "a🦊🦊");
    assert_eq!(result[3].value(0), "121");
}

#[tokio::test]
async fn translate_propagates_null_inputs() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT translate(CAST(NULL AS STRING), 'abc', '123') AS null_input, translate('abc', CAST(NULL AS STRING), '123') AS null_from, translate('abc', 'abc', CAST(NULL AS STRING)) AS null_to")
        .await
        .expect("translate null expressions should plan")
        .collect()
        .await
        .expect("translate null expressions should execute");
    for column in batches[0].columns() {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn translate_evaluates_row_specific_mappings_in_batches() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT translate(input, matching, replacement) AS translated FROM (VALUES ('banana', 'an', 'xy'), ('éx', 'é', 'b')) AS t(input, matching, replacement)")
        .await
        .expect("translate batch expression should plan")
        .collect()
        .await
        .expect("translate batch expression should execute");
    let output = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING result");
    assert_eq!(output.len(), 2);
    assert_eq!(output.value(0), "bxyxyx");
    assert_eq!(output.value(1), "bx");
}
