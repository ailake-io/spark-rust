use datafusion::arrow::array::{Array, Date32Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;

#[tokio::test]
async fn array_contains_preserves_spark_three_valued_null_semantics() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT array_contains(array(1, CAST(NULL AS INT), 3), 2) AS no_match, array_contains(array(1, CAST(NULL AS INT), 3), 1) AS match, array_contains(array(1, 2), 3) AS absent")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = &batches[0];
    let no_match = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .expect("boolean output");
    let matched = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .expect("boolean output");
    let absent = batch
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .expect("boolean output");
    assert!(no_match.is_null(0));
    assert_eq!(matched.value(0), true);
    assert_eq!(absent.value(0), false);
}

#[tokio::test]
async fn local_sql_explode_and_posexplode_expand_rows() {
    let session = NativeSession::new();
    let values = session
        .sql("SELECT explode(array(10, 20))")
        .await
        .expect("explode query should plan")
        .collect()
        .await
        .expect("explode query should execute");
    assert_eq!(
        values.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let values = values[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("integer output");
    assert_eq!(values.values(), &[10, 20]);

    let positions = session
        .sql("SELECT posexplode(array(10, 20))")
        .await
        .expect("posexplode query should plan")
        .collect()
        .await
        .expect("posexplode query should execute");
    assert_eq!(
        positions
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    let batch = &positions[0];
    let pos = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("position output");
    let col = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("value output");
    assert_eq!(pos.values(), &[0, 1]);
    assert_eq!(col.values(), &[10, 20]);
}

#[tokio::test]
async fn local_sql_outer_generators_preserve_null_and_empty_arrays() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT explode_outer(values) AS value FROM (SELECT CAST(NULL AS ARRAY<INT>) AS values UNION ALL SELECT array() AS values)")
        .await
        .expect("explode_outer query should plan")
        .collect()
        .await
        .expect("explode_outer query should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    assert!(
        batches
            .iter()
            .all(|batch| { (0..batch.num_rows()).all(|row| batch.column(0).is_null(row)) })
    );

    let batches = session
        .sql("SELECT posexplode_outer(values) FROM (SELECT CAST(NULL AS ARRAY<INT>) AS values UNION ALL SELECT array() AS values)")
        .await
        .expect("posexplode_outer query should plan")
        .collect()
        .await
        .expect("posexplode_outer query should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    for batch in &batches {
        for row in 0..batch.num_rows() {
            assert!(batch.column(0).is_null(row));
            assert!(batch.column(1).is_null(row));
        }
    }
}

#[tokio::test]
async fn local_sql_map_explode_expands_key_and_value_columns() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT explode(map('a', 1, 'b', 2))")
        .await
        .expect("map explode query should plan")
        .collect()
        .await
        .expect("map explode query should execute");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    assert_eq!(batches[0].num_columns(), 2);
    let keys = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("map key output");
    assert_eq!(keys.value(0), "a");
    let values = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map value output");
    assert_eq!(values.value(0), 1);
}

#[tokio::test]
async fn native_sql_dateadd_and_to_json_are_registered() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT dateadd(DATE '2024-01-01', CAST(1 AS INT)) AS next_day, to_json(named_struct('x', 1)) AS json")
        .await
        .expect("dateadd and to_json query should plan")
        .collect()
        .await
        .expect("dateadd and to_json query should execute");
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Date32);
    let date = batch
        .column(0)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("date output");
    assert_eq!(date.value(0), 19_724);
    let json = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("JSON output");
    assert_eq!(json.value(0), r#"{"x":1}"#);
}
