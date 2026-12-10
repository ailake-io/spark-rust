use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0 `spark-sql`; the user functions
/// return the OS user like Spark's JVM `user.name`.
#[tokio::test]
async fn constant_functions_match_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT e() AS e, typeof(e()) AS e_type, current_catalog() AS catalog, \
                current_database() AS db, current_schema() AS schema, \
                current_user() = user() AND user() = session_user() AS same_user, \
                typeof(current_user()) AS user_type",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let batch = &batches[0];
    let expected = [
        "2.718281828459045",
        "double",
        "spark_catalog",
        "default",
        "default",
        "true",
        "string",
    ];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batch.column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
}
