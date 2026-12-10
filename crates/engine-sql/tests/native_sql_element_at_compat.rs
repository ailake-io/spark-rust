use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn element_at_matches_spark_array_and_map_indexing_and_nulls() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "false")
        .expect("disable ANSI mode");
    let batches = session
        .sql(
            "SELECT \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), 1) AS first, \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), -1) AS last, \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), -3) AS negative_first, \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), 4) AS positive_oob, \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), -4) AS negative_oob, \
                element_at(array(CAST(10 AS INT), CAST(NULL AS INT)), 2) AS null_element, \
                element_at(CAST(NULL AS ARRAY<INT>), 1) AS null_array, \
                element_at(array(CAST(10 AS INT), CAST(20 AS INT)), CAST(NULL AS INT)) AS null_index, \
                element_at(map('a', CAST(1 AS INT), 'b', CAST(2 AS INT)), 'b') AS map_value, \
                element_at(map('a', CAST(1 AS INT)), 'missing') AS missing_key, \
                element_at(CAST(NULL AS MAP<STRING, INT>), 'a') AS null_map, \
                element_at(map('a', CAST(1 AS INT)), CAST(NULL AS STRING)) AS null_key",
        )
        .await
        .expect("element_at should plan")
        .collect()
        .await
        .expect("element_at should execute with ANSI disabled by default");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("element_at returns the map/array value type INT")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), 10);
    assert_eq!(values[1].value(0), 30);
    assert_eq!(values[2].value(0), 10);
    for value in &values[3..8] {
        assert!(value.is_null(0));
    }
    assert_eq!(values[8].value(0), 2);
    for value in &values[9..] {
        assert!(value.is_null(0));
    }
}

#[tokio::test]
async fn element_at_array_out_of_bounds_obeys_ansi_mode() {
    for index in ["4", "-4"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", "false")
            .expect("disable ANSI mode");
        let sql = format!(
            "SELECT element_at(array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)), {index})"
        );
        let batch = session
            .sql(&sql)
            .await
            .expect("out-of-bounds element_at should plan")
            .collect()
            .await
            .expect("ANSI-disabled element_at returns NULL out of bounds");
        assert!(batch[0].column(0).is_null(0));

        session
            .set_spark_config("spark.sql.ansi.enabled", "true")
            .expect("enable ANSI mode");
        let error = session
            .sql(&sql)
            .await
            .expect("ANSI out-of-bounds element_at should plan")
            .collect()
            .await
            .expect_err("ANSI mode must reject out-of-bounds array indices");
        assert!(error.to_string().contains("out of bounds"));
    }
}

#[tokio::test]
async fn element_at_rejects_zero_index_independent_of_ansi_mode() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let error = session
            .sql("SELECT element_at(array(CAST(10 AS INT)), 0)")
            .await
            .expect("zero-index element_at should plan")
            .collect()
            .await
            .expect_err("Spark element_at rejects index zero");
        assert!(error.to_string().contains("must not be 0"));
    }
}

#[tokio::test]
async fn element_at_missing_map_key_returns_null_in_ansi_mode() {
    let session = NativeSession::new();
    session
        .set_spark_config("spark.sql.ansi.enabled", "true")
        .expect("enable ANSI mode");
    let batches = session
        .sql("SELECT element_at(map('a', CAST(1 AS INT)), 'missing') AS missing")
        .await
        .expect("missing map key should plan")
        .collect()
        .await
        .expect("missing map key is NULL in ANSI mode");
    assert!(batches[0].column(0).is_null(0));
}

#[tokio::test]
async fn element_at_widens_map_keys_before_lookup_instead_of_narrowing_lookup_key() {
    for ansi in ["false", "true"] {
        let session = NativeSession::new();
        session
            .set_spark_config("spark.sql.ansi.enabled", ansi)
            .expect("set ANSI mode");
        let batches = session
            .sql(
                "SELECT element_at(map(CAST(44 AS TINYINT), 'value'), CAST(300 AS INT)) AS missing",
            )
            .await
            .expect("wider map-key lookup should plan");
        let batches = batches
            .collect()
            .await
            .expect("missing wide key should return NULL in either ANSI mode");
        assert!(batches[0].column(0).is_null(0));
    }
}
