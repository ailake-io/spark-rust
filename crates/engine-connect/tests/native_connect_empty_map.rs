use datafusion::arrow::array::{Array, MapArray};
use datafusion::arrow::datatypes::DataType;
use engine_connect::{ConnectSession, proto};

fn empty_map_function(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.to_owned(),
                arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_sql_creates_spark_empty_map() {
    let relation = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT map() AS empty_map".to_owned(),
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
        .expect("Connect SQL should rewrite Spark's zero-argument map");

    let empty = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map() should return MAP over Connect");
    assert!(!empty.is_null(0));
    assert_eq!(empty.value_length(0), 0);
}

#[tokio::test]
async fn connect_function_creates_spark_empty_map() {
    let input = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: "SELECT 1 AS seed".to_owned(),
            ..Default::default()
        })),
    };
    for name in ["map", "create_map"] {
        let project = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input.clone())),
                    expressions: vec![empty_map_function(name)],
                },
            ))),
        };
        let batches = ConnectSession::new()
            .execute_plan_batches(&proto::ExecutePlanRequest {
                plan: Some(proto::Plan {
                    op_type: Some(proto::plan::OpType::Root(project)),
                }),
                ..Default::default()
            })
            .await
            .unwrap_or_else(|error| panic!("Connect {name}() should create an empty map: {error}"));
        let empty = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("empty map function should return MAP");
        assert!(!empty.is_null(0));
        assert_eq!(empty.value_length(0), 0);
        assert!(matches!(
            empty.data_type(),
            DataType::Map(entries, _) if matches!(entries.data_type(), DataType::Struct(fields)
                if fields[0].data_type() == &DataType::Null
                    && fields[1].data_type() == &DataType::Null)
        ));
    }
}
