use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark 4.3.0 honors the lenient JSON parser options in schema_of_json.
#[tokio::test]
async fn schema_of_json_accepts_lenient_parser_options() {
    let batches = NativeSession::new()
        .sql(
            "SELECT schema_of_json('[{\"col\":01}]', map('allowNumericLeadingZeros', 'true')), \
             schema_of_json('{a: 1}', map('allowUnquotedFieldNames', 'true')), \
             schema_of_json('{''a'': ''x''}')",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    let row = (0..3)
        .map(|index| array_value_to_string(batches[0].column(index), 0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        row,
        [
            "ARRAY<STRUCT<col: BIGINT>>",
            "STRUCT<a: BIGINT>",
            "STRUCT<a: STRING>"
        ]
    );
}
