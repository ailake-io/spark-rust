use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray};
use engine_connect::{ConnectSession, proto};

#[tokio::test]
async fn connect_concat_preserves_array_type_and_spark_null_behavior() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT concat(array(CAST(1 AS INT), CAST(NULL AS INT)), array(2, 3)) AS joined, concat(CAST(NULL AS STRING), 'x') AS missing, concat(array(1), CAST(NULL AS ARRAY<INT>)) AS null_array, concat(NULL, array(4)) AS null_first_array".to_owned(),
            ..Default::default()
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should use Spark's native concat overloads");
    let batch = &batches[0];
    let joined = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("array concat should preserve ARRAY output over Connect");
    let joined_values = joined.value(0);
    let elements = joined_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("array concat should preserve INT element types");
    assert_eq!(elements.len(), 4);
    assert_eq!(elements.value(0), 1);
    assert!(elements.is_null(1));
    assert_eq!(elements.value(2), 2);
    assert_eq!(elements.value(3), 3);
    assert!(batch.column(1).is_null(0));
    assert!(batch.column(2).is_null(0));
    assert!(batch.column(3).is_null(0));
    assert!(matches!(
        batch.column(0).data_type(),
        datafusion::arrow::datatypes::DataType::List(_)
    ));
    assert!(matches!(
        batch.column(3).data_type(),
        datafusion::arrow::datatypes::DataType::List(_)
    ));
}

#[tokio::test]
async fn connect_concat_casts_numeric_values_to_string() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT concat('value=', 1, 2.5) AS joined".to_owned(),
            ..Default::default()
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            }),
            ..Default::default()
        })
        .await
        .expect("Connect should cast numeric concat inputs to Spark STRING");
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("mixed numeric/string concat should return STRING");
    assert_eq!(values.value(0), "value=12.5");
}
