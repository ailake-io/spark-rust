use datafusion::arrow::array::{Array, StringArray, StringViewArray};
use engine_sql::{NativeSession, SparkSessionOptions};

fn string_at(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        let values = array.as_any().downcast_ref::<StringViewArray>().unwrap();
        (!values.is_null(row)).then(|| values.value(row))
    }
}

#[tokio::test]
async fn date_format_uses_spark_numeric_widths_text_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                date_format(CAST('2024-03-05' AS DATE), 'M/d/yy') AS short_numeric, \
                date_format(CAST('2024-03-05' AS DATE), 'MM/dd/yyyy') AS padded_numeric, \
                date_format(CAST('2024-03-05' AS DATE), 'EEE, MMM d') AS text_fields, \
                date_format(CAST('2024-03-05' AS DATE), 'EEEE, MMMM d, yyyy') AS long_text, \
                date_format(CAST(NULL AS DATE), 'yyyy-MM-dd') AS null_date, \
                date_format(CAST('2024-03-05' AS DATE), CAST(NULL AS STRING)) AS null_pattern",
        )
        .await
        .expect("date_format should plan")
        .collect()
        .await
        .expect("date_format should execute");

    let batch = &batches[0];
    let actual = (0..batch.num_columns())
        .map(|column| string_at(batch.column(column).as_ref(), 0))
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            Some("3/5/24"),
            Some("03/05/2024"),
            Some("Tue, Mar 5"),
            Some("Tuesday, March 5, 2024"),
            None,
            None,
        ]
    );
}

#[tokio::test]
async fn date_format_emits_timestamp_offset_in_session_timezone() {
    let session = NativeSession::with_options(SparkSessionOptions {
        time_zone: Some("America/Los_Angeles".into()),
        ..SparkSessionOptions::default()
    });
    let batches = session
        .sql(
            "SELECT date_format(\
                CAST('2024-01-15 12:34:56' AS TIMESTAMP), \
                'yyyy-MM-dd HH:mm:ss XXX') AS formatted",
        )
        .await
        .expect("date_format should plan")
        .collect()
        .await
        .expect("date_format should execute");
    assert_eq!(
        string_at(batches[0].column(0).as_ref(), 0),
        Some("2024-01-15 12:34:56 -08:00")
    );
}
