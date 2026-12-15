//! Dot access on struct-valued function results, as in Spark.

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

#[tokio::test]
async fn dot_access_on_function_results() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT struct(1, 2).col1, from_json('{\"x\":2}', 'x INT').x, named_struct('a', named_struct('b', 7)).a.b")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = &batches[0];
    let values: Vec<String> = (0..3)
        .map(|column| array_value_to_string(batch.column(column), 0).unwrap())
        .collect();
    assert_eq!(values, ["1", "2", "7"]);
    assert_eq!(batch.schema().field(0).name(), "struct(1, 2).col1");
}
