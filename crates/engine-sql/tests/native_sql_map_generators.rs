use datafusion::arrow::array::{Array, Int32Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn explode_map_generates_aligned_key_value_columns() {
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
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "key");
    assert_eq!(batch.schema().field(1).name(), "value");
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("map key output");
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map value output");
    assert_eq!(keys.value(0), "a");
    assert_eq!(values.value(0), 1);
    assert_eq!(keys.value(1), "b");
    assert_eq!(values.value(1), 2);
}

#[tokio::test]
async fn explode_outer_map_preserves_null_and_empty_maps() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT explode_outer(CAST(NULL AS MAP<STRING, INT>)) UNION ALL SELECT explode_outer(CAST(map_from_arrays(CAST(array() AS ARRAY<STRING>), CAST(array() AS ARRAY<INT>)) AS MAP<STRING, INT>))")
        .await
        .expect("outer map explode query should plan")
        .collect()
        .await
        .expect("outer map explode query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    for batch in &batches {
        assert_eq!(batch.num_columns(), 2);
        for row in 0..batch.num_rows() {
            assert!(batch.column(0).is_null(row));
            assert!(batch.column(1).is_null(row));
        }
    }
}

#[tokio::test]
async fn explode_map_accepts_explicit_key_value_aliases() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT explode(map('a', 1)) AS (k, v)")
        .await
        .expect("aliased map explode query should plan")
        .collect()
        .await
        .expect("aliased map explode query should execute");
    assert_eq!(batches[0].schema().field(0).name(), "k");
    assert_eq!(batches[0].schema().field(1).name(), "v");
}

#[tokio::test]
async fn explode_outer_resolves_map_column_from_derived_projection() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT explode_outer(d.m) FROM (SELECT CAST(NULL AS MAP<STRING, INT>) AS m) AS d")
        .await
        .expect("derived map column query should plan")
        .collect()
        .await
        .expect("derived map column query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    assert_eq!(batches[0].num_columns(), 2);
    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
}

#[tokio::test]
async fn explode_resolves_map_column_from_cte_projection() {
    let session = NativeSession::new();
    let batches = session
        .sql(
            "WITH source AS (SELECT map('a', 1, 'b', 2) AS m) SELECT explode(s.m) FROM source AS s",
        )
        .await
        .expect("CTE map column query should plan")
        .collect()
        .await
        .expect("CTE map column query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    assert_eq!(batches[0].num_columns(), 2);
}

#[tokio::test]
async fn posexplode_map_generates_zero_based_positions_and_aligned_key_value_columns() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT posexplode(map('a', 10, 'b', 20))")
        .await
        .expect("map posexplode query should plan")
        .collect()
        .await
        .expect("map posexplode query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "pos");
    assert_eq!(batch.schema().field(1).name(), "key");
    assert_eq!(batch.schema().field(2).name(), "value");
    let positions = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map posexplode positions");
    let keys = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("map posexplode keys");
    let values = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("map posexplode values");
    assert_eq!(positions.value(0), 0);
    assert_eq!(positions.value(1), 1);
    assert_eq!(keys.value(0), "a");
    assert_eq!(keys.value(1), "b");
    assert_eq!(values.value(0), 10);
    assert_eq!(values.value(1), 20);
}

#[tokio::test]
async fn posexplode_outer_map_preserves_null_and_empty_maps() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT posexplode_outer(CAST(NULL AS MAP<STRING, INT>)) UNION ALL SELECT posexplode_outer(CAST(map_from_arrays(CAST(array() AS ARRAY<STRING>), CAST(array() AS ARRAY<INT>)) AS MAP<STRING, INT>))")
        .await
        .expect("outer map posexplode query should plan")
        .collect()
        .await
        .expect("outer map posexplode query should execute");

    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    for batch in &batches {
        assert_eq!(batch.num_columns(), 3);
        for row in 0..batch.num_rows() {
            assert!(batch.column(0).is_null(row));
            assert!(batch.column(1).is_null(row));
            assert!(batch.column(2).is_null(row));
        }
    }
}

#[tokio::test]
async fn posexplode_map_accepts_explicit_three_column_aliases() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT posexplode(map('a', 10)) AS (position, map_key, map_value)")
        .await
        .expect("aliased map posexplode query should plan")
        .collect()
        .await
        .expect("aliased map posexplode query should execute");
    assert_eq!(batches[0].schema().field(0).name(), "position");
    assert_eq!(batches[0].schema().field(1).name(), "map_key");
    assert_eq!(batches[0].schema().field(2).name(), "map_value");
}

#[tokio::test]
async fn map_generators_resolve_map_columns_from_registered_tables() {
    let session = NativeSession::new();
    let input = session
        .sql("SELECT map(10, 'a', 20, 'b') AS m")
        .await
        .expect("map source query should plan")
        .collect()
        .await
        .expect("map source query should execute");
    session
        .register_batch("registered_maps", input[0].clone())
        .expect("map table should register");

    let explode = session
        .sql("SELECT explode(src.m) FROM registered_maps AS src")
        .await
        .expect("registered map explode query should plan")
        .collect()
        .await
        .expect("registered map explode query should execute");
    assert_eq!(
        explode.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    assert_eq!(explode[0].num_columns(), 2);
    let keys = explode[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("registered map key output");
    assert_eq!(keys.value(0), 10);
    assert_eq!(keys.value(1), 20);

    let explode_outer = session
        .sql("SELECT explode_outer(m) FROM registered_maps")
        .await
        .expect("registered map explode_outer query should plan")
        .collect()
        .await
        .expect("registered map explode_outer query should execute");
    assert_eq!(
        explode_outer
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    assert_eq!(explode_outer[0].column(0).null_count(), 0);
    assert_eq!(explode_outer[0].column(1).null_count(), 0);

    let posexplode = session
        .sql("SELECT posexplode(m) FROM registered_maps")
        .await
        .expect("registered map posexplode query should plan")
        .collect()
        .await
        .expect("registered map posexplode query should execute");
    assert_eq!(
        posexplode
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    assert_eq!(posexplode[0].num_columns(), 3);

    let posexplode_outer = session
        .sql("SELECT posexplode_outer(m) FROM registered_maps")
        .await
        .expect("registered map posexplode_outer query should plan")
        .collect()
        .await
        .expect("registered map posexplode_outer query should execute");
    assert_eq!(
        posexplode_outer
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    assert_eq!(posexplode_outer[0].num_columns(), 3);
    assert_eq!(posexplode_outer[0].column(0).null_count(), 0);
    assert_eq!(posexplode_outer[0].column(1).null_count(), 0);
    assert_eq!(posexplode_outer[0].column(2).null_count(), 0);
    let positions = posexplode_outer[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("registered map positions");
    assert_eq!(positions.value(0), 0);
    assert_eq!(positions.value(1), 1);
}

#[tokio::test]
async fn explode_is_nullable_only_with_nullable_elements_or_outer() {
    let session = NativeSession::new();
    let nullable = |sql: &'static str| {
        let session = &session;
        async move {
            let query = session.sql(sql).await.expect("generator query should plan");
            let schema = query.checked_arrow_schema().expect("analyzed schema");
            // The plan still executes (optimizer rules rebuild UNNEST).
            query.collect().await.expect("generator query should execute");
            schema.fields().iter().map(|field| field.is_nullable()).collect::<Vec<_>>()
        }
    };
    assert_eq!(nullable("SELECT explode(array(1, 2))").await, [false]);
    assert_eq!(nullable("SELECT explode(array(1, NULL))").await, [true]);
    assert_eq!(nullable("SELECT explode_outer(array(1, 2))").await, [true]);
    assert_eq!(nullable("SELECT posexplode(array(1, 2))").await, [false, false]);
    assert_eq!(nullable("SELECT explode(map('a', 1))").await, [false, false]);
    assert_eq!(
        nullable("SELECT count(*) FROM (SELECT explode(array(id, id)) e FROM range(3)) GROUP BY e % 2").await,
        [false]
    );
}
