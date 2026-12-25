use datafusion::arrow::array::{
    Array, Float64Array, Int64Array, MapArray, StringArray, StringViewArray, StructArray,
};
use datafusion::arrow::datatypes::DataType;
use engine_sql::NativeSession;
use std::collections::HashMap;

fn string_map(array: &MapArray) -> HashMap<i64, Option<String>> {
    let entries = array
        .entries()
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("map entries should be a struct array");
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("mixed INT/BIGINT keys should widen to BIGINT");
    let values = entries.column(1);
    let mut result = HashMap::new();
    for row in 0..array.len() {
        let start = array.value_offsets()[row] as usize;
        let end = array.value_offsets()[row + 1] as usize;
        for index in start..end {
            let value = if let Some(values) = values.as_any().downcast_ref::<StringArray>() {
                (!values.is_null(index)).then(|| values.value(index).to_owned())
            } else {
                let values = values
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("map values should be STRING");
                (!values.is_null(index)).then(|| values.value(index).to_owned())
            };
            result.insert(keys.value(index), value);
        }
    }
    result
}

#[tokio::test]
async fn map_constructor_widens_keys_and_values_and_preserves_nulls() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                map(CAST(1 AS INT), 'one', CAST(2 AS BIGINT), 'two') AS widened_keys, \
                map(CAST(1 AS INT), CAST(10 AS INT), CAST(2 AS INT), CAST(2.5 AS DOUBLE)) AS widened_values, \
                map(CAST(1 AS INT), 'one', CAST(2 AS INT), CAST(NULL AS STRING)) AS null_value, \
                map() AS empty_map",
        )
        .await
        .expect("Spark map constructor should plan")
        .collect()
        .await
        .expect("Spark map constructor should execute");

    let batch = &batches[0];
    let widened_keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("map constructor should return MAP");
    assert_eq!(
        string_map(widened_keys),
        HashMap::from([(1, Some("one".into())), (2, Some("two".into()))])
    );

    let widened_values = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
    let entries = widened_values
        .entries()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let values = entries
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("INT/DOUBLE values should widen to DOUBLE");
    assert_eq!(values.values(), &[10.0, 2.5]);

    let null_value = batch.column(2).as_any().downcast_ref::<MapArray>().unwrap();
    let null_values = null_value
        .entries()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .column(1);
    assert!(null_values.is_null(1));

    let empty = batch
        .column(3)
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("zero-argument map should return MAP");
    assert_eq!(empty.value_length(0), 0);
    assert!(matches!(
        empty.data_type(),
        DataType::Map(entries, _) if matches!(entries.data_type(), DataType::Struct(fields)
            if fields[0].data_type() == &DataType::Null && fields[1].data_type() == &DataType::Null)
    ));

    assert!(matches!(
        batch.column(0).data_type(),
        DataType::Map(field, _) if matches!(field.data_type(), DataType::Struct(fields) if fields[0].data_type() == &DataType::Int64)
    ));
    assert!(matches!(
        batch.column(1).data_type(),
        DataType::Map(field, _) if matches!(field.data_type(), DataType::Struct(fields) if fields[1].data_type() == &DataType::Float64)
    ));
}

#[tokio::test]
async fn map_constructor_rejects_odd_arguments_null_keys_and_duplicate_keys() {
    let session = NativeSession::new();
    for query in [
        "SELECT map(1, 'value', 2)",
        "SELECT map(CAST(NULL AS INT), 'null-key')",
        "SELECT map(1, 'first', 1, 'last')",
    ] {
        let error = match session.sql(query).await {
            Ok(dataframe) => dataframe
                .collect()
                .await
                .expect_err("Spark map constructor should reject invalid map input"),
            Err(error) => error,
        };
        assert!(
            !error.to_string().is_empty(),
            "invalid map input should report an error for {query}"
        );
    }
}

#[tokio::test]
async fn map_constructor_schema_tracks_value_nullability() {
    let query = NativeSession::new()
        .sql(
            "SELECT map(1, 2) AS non_null, \
                    map(1, CAST(NULL AS INT)) AS explicit_null, \
                    map() AS empty_map",
        )
        .await
        .expect("map expressions should plan");
    let schema = query
        .checked_arrow_schema()
        .expect("map schema should analyze");
    let value_nullable = |index| match schema.field(index).data_type() {
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields[1].is_nullable(),
            other => panic!("map entries should be struct, got {other:?}"),
        },
        other => panic!("expected map, got {other:?}"),
    };
    assert!(
        !value_nullable(0),
        "non-null values should produce valueContainsNull=false"
    );
    assert!(
        value_nullable(1),
        "an explicit NULL value should produce valueContainsNull=true"
    );
    // Spark 4.3.0: `map()` is `map<void,void>`, valueContainsNull=false.
    assert!(
        !value_nullable(2),
        "an empty map has no NULL values"
    );

    let batches = query
        .collect()
        .await
        .expect("map should execute with its schema");
    assert_eq!(batches[0].schema(), schema);
}
