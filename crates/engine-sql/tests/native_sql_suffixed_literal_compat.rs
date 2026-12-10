use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Spark numeric literal suffixes: Y/S/L integral, F/D floating, BD decimal.
/// Expected values come from Spark 3.5.8 `spark-sql`.
#[tokio::test]
async fn suffixed_numeric_literals_match_spark_types_and_values() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(1Y) AS c1, typeof(1S) AS c2, typeof(1L) AS c3, typeof(2.0D) AS c4, typeof(1.5F) AS c5, \
                typeof(1.5BD) AS c6, typeof(1D) AS c7, typeof(-3S) AS c8, \
                CAST(1.5BD + 1 AS STRING), CAST(2.5D * 2 AS STRING), CAST(127Y AS STRING)",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let batch = &batches[0];
    let expected = [
        "tinyint",
        "smallint",
        "bigint",
        "double",
        "float",
        "decimal(2,1)",
        "double",
        "smallint",
        "2.5",
        "5.0",
        "127",
    ];
    assert_eq!(batch.num_columns(), expected.len());
    for (index, expected) in expected.iter().enumerate() {
        let column = batch.column(index);
        let value = column
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|strings| strings.value(0).to_owned())
            .unwrap_or_else(|| array_value_to_string(column, 0).unwrap());
        assert_eq!(value, *expected, "column {index}");
    }
}

#[tokio::test]
async fn suffix_edges_keep_spark_precision_and_spaced_aliases() {
    let batches = NativeSession::new()
        .sql("SELECT typeof(0.05BD) AS a, typeof(100BD) AS b, typeof(1.0E2D) AS c, 1 y")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let batch = &batches[0];
    let schema = batch.schema();
    // A space between number and word is an alias, not a suffix.
    assert_eq!(schema.field(3).name(), "y");
    for (index, expected) in ["decimal(2,2)", "decimal(3,0)", "double"]
        .iter()
        .enumerate()
    {
        let strings = batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(strings.value(0), *expected, "column {index}");
    }
}

#[tokio::test]
async fn negative_suffixed_literals_fold_the_sign_like_spark() {
    let batches = NativeSession::new()
        .sql(
            "SELECT CAST(-128Y AS STRING) AS a, typeof(-128Y) AS b, CAST(-32768S AS STRING) AS c, \
                typeof(- 128Y) AS d, CAST(5 -1Y AS STRING) AS e, typeof(-1.5BD) AS f",
        )
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");

    let batch = &batches[0];
    let expected = ["-128", "tinyint", "-32768", "tinyint", "4", "decimal(2,1)"];
    for (index, expected) in expected.iter().enumerate() {
        let value = array_value_to_string(batch.column(index), 0).unwrap();
        assert_eq!(value, *expected, "column {index}");
    }
}
