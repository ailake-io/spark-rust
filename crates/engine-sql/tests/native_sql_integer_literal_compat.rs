use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn bare_integer_literals_match_spark_types_in_queries_and_lambdas() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                1 AS bare_literal, \
                transform(array(1, 2), x -> x + 1) AS transformed, \
                array_repeat(1, 1) AS repeated, \
                typeof(2147483647) AS int_max, \
                typeof(2147483648) AS overflow_promotes_to_bigint, \
                typeof(-2147483648) AS int_min, \
                typeof(1L) AS long_suffix",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let schema = batches[0].schema();
    let types = batches[0]
        .columns()
        .iter()
        .skip(3)
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .unwrap()
        })
        .collect::<Vec<_>>();
    // Spark 4.3's unsuffixed integral literals are INT within the 32-bit range;
    // -2147483648 is explicitly shown as an integral literal in the docs.
    assert_eq!(schema.field(0).data_type(), &DataType::Int32);
    for index in [1, 2] {
        let DataType::List(field) = schema.field(index).data_type() else {
            panic!("field {index} should be a list");
        };
        assert_eq!(field.data_type(), &DataType::Int32);
    }

    assert_eq!(types[0].value(0), "int");
    assert_eq!(types[1].value(0), "bigint");
    assert_eq!(types[2].value(0), "int");
    assert_eq!(types[3].value(0), "bigint");
}

#[tokio::test]
async fn integer_rewrite_preserves_order_by_ordinals_and_limit_literals() {
    let batches = NativeSession::new()
        .sql(
            "SELECT 2 AS key, 'z' AS label \
             UNION ALL SELECT 1 AS key, 'a' AS label \
             ORDER BY 1 LIMIT 1",
        )
        .await
        .expect("ORDER BY ordinal and LIMIT query should plan")
        .collect()
        .await
        .expect("ORDER BY ordinal and LIMIT query should execute");

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
    let key = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .expect("unsuffixed SELECT literals should remain INT");
    assert_eq!(key.value(0), 1, "ORDER BY 1 must remain an ordinal");
}
