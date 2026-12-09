use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn concat_ws_skips_null_values_expands_arrays_and_coerces_scalars() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                concat_ws('-', 'a', CAST(NULL AS STRING), 'b') AS scalar_values, \
                concat_ws(',', array('a', CAST(NULL AS STRING), 'b'), 'c', array('d', NULL)) AS array_values, \
                concat_ws(':', 42, true) AS coerced_values, \
                concat_ws('-') AS no_values, \
                concat_ws(CAST(NULL AS STRING)) AS null_separator_only, \
                concat_ws(CAST(NULL AS STRING), 'x') AS null_separator, \
                concat_ws('-', CAST(NULL AS ARRAY<STRING>), 'x') AS null_array",
        )
        .await
        .expect("concat_ws should plan")
        .collect()
        .await
        .expect("concat_ws should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("concat_ws should return STRING")
        })
        .collect::<Vec<_>>();

    assert_eq!(values[0].value(0), "a-b");
    assert_eq!(values[1].value(0), "a,b,c,d");
    assert_eq!(values[2].value(0), "42:true");
    assert_eq!(values[3].value(0), "");
    assert!(values[4].is_null(0));
    assert!(values[5].is_null(0));
    assert_eq!(values[6].value(0), "x");
}
