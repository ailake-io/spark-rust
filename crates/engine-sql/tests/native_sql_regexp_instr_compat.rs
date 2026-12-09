use datafusion::arrow::array::Int32Array;
use engine_sql::NativeSession;

#[tokio::test]
async fn regexp_instr_returns_one_based_code_point_positions_after_supplementary_chars() {
    let batches = NativeSession::new()
        .sql(
            "SELECT regexp_instr('😀ab', 'ab') AS after_emoji, \
                    regexp_instr('😀😁😂', '😁') AS supplementary_match, \
                    regexp_instr('😀ab', 'missing') AS absent",
        )
        .await
        .expect("regexp_instr SQL should plan")
        .collect()
        .await
        .expect("regexp_instr SQL should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("regexp_instr should return INT")
                .value(0)
        })
        .collect::<Vec<_>>();
    // Spark's SPARK-57932 fix defines positions by Unicode code point rather
    // than UTF-16 code unit: the first match after one emoji is position 2.
    assert_eq!(values, [2, 2, 0]);
}
