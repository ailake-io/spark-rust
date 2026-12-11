use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark 4.3.0 cast functions: `float(x)` is `CAST(x AS FLOAT)`, etc.
#[tokio::test]
async fn cast_functions_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(boolean('true')), typeof(tinyint('1')), typeof(smallint('1')), \
             typeof(int('1')), typeof(bigint('1')), typeof(float('1')), typeof(double('1')), \
             typeof(decimal('1.5')), decimal('1.5'), typeof(binary('ab')), string(1), \
             vector_norm(array(3.0F, 4.0F), float('inf'))",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    let row = (0..batches[0].num_columns())
        .map(|index| array_value_to_string(batches[0].column(index), 0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        row,
        [
            "boolean",
            "tinyint",
            "smallint",
            "int",
            "bigint",
            "float",
            "double",
            "decimal(10,0)",
            "2",
            "binary",
            "1",
            "4.0"
        ]
    );
}
