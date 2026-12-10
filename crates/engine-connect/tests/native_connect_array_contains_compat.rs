use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::DataType;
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

fn function(array: &str, value: &str) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: "array_contains".to_owned(),
                arguments: vec![attribute(array), attribute(value)],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    }
}

#[tokio::test]
async fn connect_array_contains_matches_spark_null_empty_and_nan_semantics() {
    let input = sql_relation(
        "SELECT \
            array(CAST(NULL AS INT)) AS null_only, \
            array(CAST(1 AS INT), CAST(NULL AS INT)) AS with_null, \
            array(CAST(1 AS INT)) AS ordinary, \
            CAST(NULL AS INT) AS null_needle, \
            CAST(1 AS INT) AS one, CAST(2 AS INT) AS two, \
            CAST(NULL AS ARRAY<INT>) AS null_array, \
            CAST(array() AS ARRAY<INT>) AS empty_array, \
            array(CAST('NaN' AS DOUBLE)) AS nan_array, \
            CAST('NaN' AS DOUBLE) AS nan_value, \
            array(1) AS int_array, CAST(1.34 AS DOUBLE) AS wide_non_match, \
            CAST(1.0 AS DOUBLE) AS wide_match, \
            array( \
                named_struct('id', CAST(1 AS INT), 'label', 'first'), \
                named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) \
            ) AS struct_array, \
            named_struct('id', CAST(2 AS INT), 'label', CAST(NULL AS STRING)) AS struct_needle",
    );
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions: vec![
                        function("null_only", "one"),
                        function("null_only", "null_needle"),
                        function("with_null", "one"),
                        function("with_null", "two"),
                        function("ordinary", "two"),
                        function("null_array", "one"),
                        function("empty_array", "one"),
                        function("nan_array", "nan_value"),
                        function("int_array", "wide_non_match"),
                        function("int_array", "wide_match"),
                        function("struct_array", "struct_needle"),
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
        .expect("Connect should evaluate native array_contains");

    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 11);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Boolean);
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("array_contains returns BOOLEAN")
        })
        .collect::<Vec<_>>();

    assert!(values[0].is_null(0), "unexpected result batch: {batch:?}");
    assert!(values[1].is_null(0));
    assert_eq!(values[2].value(0), true);
    assert!(values[3].is_null(0));
    assert_eq!(values[4].value(0), false);
    assert!(values[5].is_null(0));
    assert_eq!(values[6].value(0), false);
    assert_eq!(values[7].value(0), true);
    assert_eq!(values[8].value(0), false);
    assert_eq!(values[9].value(0), true);
    assert_eq!(values[10].value(0), true);
}

#[tokio::test]
async fn connect_array_contains_coerces_numeric_types_and_rejects_incompatible_types() {
    let input = sql_relation(
        "SELECT array(1) AS int_array, \
                CAST(1.34 AS DOUBLE) AS double_non_match, \
                CAST(1.0 AS DOUBLE) AS double_match, \
                CAST(NULL AS DOUBLE) AS null_value, \
                CAST(NULL AS ARRAY<INT>) AS null_array",
    );
    let expressions = vec![
        function("int_array", "double_non_match"),
        function("int_array", "double_match"),
        function("int_array", "null_value"),
        function("null_array", "double_match"),
    ];
    let plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(input)),
                    expressions,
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
        .expect("Connect should widen INT array elements and DOUBLE needles safely");
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            assert_eq!(column.data_type(), &DataType::Boolean);
            column
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("array_contains returns BOOLEAN")
        })
        .collect::<Vec<_>>();
    assert_eq!(values[0].value(0), false);
    assert_eq!(values[1].value(0), true);
    assert!(
        values[2].is_null(0),
        "NULL element argument propagates NULL"
    );
    assert!(values[3].is_null(0), "NULL array argument propagates NULL");

    let incompatible_input =
        sql_relation("SELECT array(1) AS int_array, CAST('1' AS STRING) AS string_value");
    let incompatible_plan = proto::Plan {
        op_type: Some(proto::plan::OpType::Root(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(
                proto::Project {
                    input: Some(Box::new(incompatible_input)),
                    expressions: vec![function("int_array", "string_value")],
                },
            ))),
        })),
    };
    let result = ConnectSession::new()
        .execute_plan_batches(&proto::ExecutePlanRequest {
            plan: Some(incompatible_plan),
            ..Default::default()
        })
        .await;
    assert!(
        result.is_err(),
        "Connect should reject lossy INT/STRING array_contains coercion"
    );
}
