use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark 4.3.0 cast functions: `float(x)` is `CAST(x AS FLOAT)`, etc.
#[tokio::test]
async fn cast_functions_match_spark() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.timeType.enabled", "true")
        .unwrap();
    let batches = session
        .sql(
            "SELECT typeof(boolean('true')), typeof(tinyint('1')), typeof(smallint('1')), \
             typeof(int('1')), typeof(bigint('1')), typeof(float('1')), typeof(double('1')), \
             typeof(decimal('1.5')), decimal('1.5'), typeof(binary('ab')), string(1), \
             vector_norm(array(3.0F, 4.0F), float('inf')), \
             date('2021-03-04 05:06:07'), typeof(date('2021-03-04 05:06:07')), \
             typeof(timestamp('2021-03-04')), typeof(time('05:06:07')), time('05:06:07')",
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
            "4.0",
            "2021-03-04",
            "date",
            "timestamp",
            "time(6)",
            "05:06:07"
        ]
    );
}
