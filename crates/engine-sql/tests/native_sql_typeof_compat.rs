use datafusion::arrow::array::StringArray;
use engine_sql::NativeSession;

#[tokio::test]
async fn typeof_returns_spark_ddl_names_for_common_and_nested_types() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT typeof(1) AS int_literal, typeof(1L) AS long_literal, typeof(2147483648) AS wide_literal, typeof(1 + 2) AS int_expression, typeof(CAST(1 AS BIGINT)) AS bigint_value, typeof(CAST(1 AS FLOAT)) AS float_value, typeof(array(1)) AS int_array, typeof(named_struct('odd name', CAST(NULL AS STRING), 'x', CAST(1 AS INT))) AS nested_struct")
        .await
        .expect("typeof query should plan")
        .collect()
        .await
        .expect("typeof query should execute");
    let batch = &batches[0];
    let names = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("int type name");
    assert_eq!(names.value(0), "int");

    for (index, expected) in [
        (1, "bigint"),
        (2, "bigint"),
        (3, "int"),
        (4, "bigint"),
        (5, "float"),
        (6, "array<int>"),
        (7, "struct<odd name:string,x:int>"),
    ] {
        let actual = batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("typeof string output");
        assert_eq!(actual.value(0), expected, "column {index}");
    }
}

#[tokio::test]
async fn typeof_reports_generic_interval_for_make_interval_functions() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(make_interval(1, 2)), typeof(c0), typeof(c1) FROM ( \
                SELECT make_interval(1, 2), try_make_interval(1, 2) \
            ) AS t(c0, c1)",
        )
        .await
        .expect("interval typeof query should plan")
        .collect()
        .await
        .expect("interval typeof query should execute");
    let batch = &batches[0];
    for column in batch.columns() {
        let type_name = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("typeof string output");
        assert_eq!(type_name.value(0), "interval");
    }
}
