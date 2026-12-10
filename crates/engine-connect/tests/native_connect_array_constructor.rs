use datafusion::arrow::array::{Array, Float64Array, Int32Array, Int64Array, ListArray};
use engine_connect::{ConnectSession, proto};

fn sql_relation(query: &str) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
            query: query.to_owned(),
            ..Default::default()
        })),
    }
}

fn attribute(name: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            },
        )),
    }
}

fn array(arguments: &[&str]) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array".to_owned(),
                arguments: arguments.iter().map(|name| attribute(name)).collect(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_constructor_keeps_common_type_and_nulls() {
    let input = sql_relation(
        "SELECT CAST(1 AS INT) AS one, CAST(2 AS BIGINT) AS two, \
            CAST(2.5 AS DOUBLE) AS fraction, CAST(NULL AS INT) AS missing",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        array(&["one", "two"]),
                        array(&["one", "fraction"]),
                        array(&["one", "missing"]),
                        array(&[]),
                    ],
                },
            ))),
        })),
    };
    let batches = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(plan),
            ..Default::default()
        })
        .await
        .expect("Connect should execute Spark array constructors natively");

    let batch = &batches[0];
    let integers = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("INT and BIGINT should widen to an array");
    let integer_array_values = integers.value(0);
    let integer_values = integer_array_values
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(integer_values.values(), &[1, 2]);

    let floats = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let float_array_values = floats.value(0);
    let float_values = float_array_values
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(float_values.values(), &[1.0, 2.5]);

    let nullable = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let nullable_array_values = nullable.value(0);
    let nullable_values = nullable_array_values
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(nullable_values.value(0), 1);
    assert!(nullable_values.is_null(1));

    let empty = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("zero-argument Connect array should return ARRAY");
    assert_eq!(empty.value_length(0), 0);
}
