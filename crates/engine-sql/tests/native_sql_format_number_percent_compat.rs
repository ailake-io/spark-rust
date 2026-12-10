use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn format_number_string_patterns_apply_percent_scaling() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                format_number(CAST('0.126' AS DECIMAL(4, 3)), '0.0%') AS rounded, \
                format_number(CAST('-0.125' AS DECIMAL(4, 3)), '0.0%') AS negative_tie, \
                format_number(CAST('0.005' AS DECIMAL(4, 3)), '0%') AS integer_percent, \
                format_number(CAST('0.25' AS DOUBLE), '#,##0.00%') AS grouped_double",
        )
        .await
        .expect("format_number percent patterns should plan")
        .collect()
        .await
        .expect("format_number percent patterns should execute");

    let batch = &batches[0];
    let actual = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("format_number should return STRING")
        })
        .collect::<Vec<_>>();
    assert_eq!(actual[0].value(0), "12.6%");
    assert_eq!(actual[1].value(0), "-12.5%");
    assert_eq!(actual[2].value(0), "0%");
    assert_eq!(actual[3].value(0), "25.00%");
    assert!(actual.iter().all(|column| !column.is_null(0)));
}
