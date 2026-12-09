use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn instr_supports_overlapping_forward_backward_and_unicode_occurrences() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                instr('abcabc', 'b') AS default_start_and_occurrence, \
                instr('abcabc', 'b', 3) AS default_occurrence, \
                instr('aaa', 'aa', 1, 1) AS overlapping_first, \
                instr('aaa', 'aa', 1, 2) AS overlapping_second, \
                instr('abcabc', 'b', 1, 2) AS forward_second, \
                instr('abcabc', 'b', -1, 1) AS backward_first, \
                instr('abcabc', 'b', -1, 2) AS backward_second, \
                instr('abcabc', 'b', 0, 1) AS zero_start, \
                instr('abcabc', 'b', -99, 1) AS before_start, \
                instr('😀a😀a', 'a', -1, 2) AS unicode_backward_second",
        )
        .await
        .expect("instr overloads should plan")
        .collect()
        .await
        .expect("instr overloads should execute");
    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(
                column.data_type(),
                &datafusion::arrow::datatypes::DataType::Int32
            );
            let values = column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Spark instr returns INT");
            values.value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [2, 5, 1, 2, 5, 5, 2, 0, 0, 2]);
}

#[tokio::test]
async fn instr_returns_null_when_any_argument_is_null() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                instr(CAST(NULL AS STRING), 'b', 1, 1) AS null_input, \
                instr('abc', CAST(NULL AS STRING), 1, 1) AS null_substring, \
                instr('abc', 'b', CAST(NULL AS INT), 1) AS null_start, \
                instr('abc', 'b', 1, CAST(NULL AS INT)) AS null_occurrence",
        )
        .await
        .expect("instr NULL arguments should plan")
        .collect()
        .await
        .expect("instr NULL arguments should execute");
    let batch = &batches[0];
    for column in batch.columns() {
        let values = column
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("instr should return INT for NULL arguments");
        assert!(values.is_null(0));
    }
}

#[tokio::test]
async fn instr_rejects_non_positive_occurrence() {
    let session = NativeSession::new();
    let planned = session.sql("SELECT instr('abc', 'a', 1, 0)").await;
    let error = match planned {
        Ok(dataframe) => dataframe
            .collect()
            .await
            .expect_err("occurrence zero should fail at execution"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("occurrence"));
}
