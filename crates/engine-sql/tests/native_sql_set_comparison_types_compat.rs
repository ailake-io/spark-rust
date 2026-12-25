use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

async fn first_type(sql: &str) -> DataType {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect(sql)
        .collect()
        .await
        .expect(sql);
    batches[0].schema().field(0).data_type().clone()
}

#[tokio::test]
async fn intersect_and_except_take_the_wider_type() {
    assert_eq!(
        first_type("SELECT * FROM (SELECT 1 a EXCEPT SELECT CAST(2 AS DOUBLE))").await,
        DataType::Float64
    );
    assert_eq!(
        first_type("SELECT * FROM (SELECT 1 a INTERSECT SELECT 1.0)").await,
        DataType::Decimal128(11, 1)
    );
}

#[tokio::test]
async fn nested_comparisons_follow_spark() {
    let session = NativeSession::new();
    for sql in [
        "SELECT array(CAST(1 AS FLOAT)) = array(1.0D)",
        "SELECT named_struct('a', 1) = named_struct('b', 1)",
        "SELECT CASE 1 WHEN 1 THEN true END",
    ] {
        let batches = session
            .sql(sql)
            .await
            .expect(sql)
            .collect()
            .await
            .expect(sql);
        let value = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .expect(sql)
            .value(0);
        assert!(value, "{sql}");
    }
    for (sql, error) in [
        ("SELECT map(1, 2) = map(1, 2)", "INVALID_ORDERING_TYPE"),
        (
            "SELECT array(1) = array(1.5)",
            "Cannot infer common argument type",
        ),
    ] {
        let message = match session.sql(sql).await {
            Err(error) => error.to_string(),
            Ok(frame) => frame.collect().await.err().expect(sql).to_string(),
        };
        assert!(message.contains(error), "{sql}: {message}");
    }
}

#[tokio::test]
async fn conditionals_type_and_simplify_like_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT CASE WHEN true THEN 1 END a, if(true, ts, 'b') b, \
             CASE WHEN true THEN 1 ELSE '2' END c \
             FROM (SELECT TIMESTAMP '2024-01-01 10:00:00' ts)",
        )
        .await
        .expect("plan")
        .collect()
        .await
        .expect("run");
    let schema = batches[0].schema();
    assert!(!schema.field(0).is_nullable());
    assert!(matches!(
        schema.field(1).data_type(),
        DataType::Timestamp(..)
    ));
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(!schema.field(2).is_nullable());
}
