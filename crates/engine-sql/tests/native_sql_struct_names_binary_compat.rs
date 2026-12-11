use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn first_row(sql: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    (0..batches[0].num_columns())
        .map(|index| array_value_to_string(batches[0].column(index), 0).unwrap())
        .collect()
}

/// Type names and values from Spark 4.3.0.
#[tokio::test]
async fn struct_field_names_match_spark() {
    assert_eq!(
        first_row(
            "SELECT typeof(zip_with(array(1, 2), array('a', 'b'), (x, y) -> (y, x))), \
             typeof(arrays_zip(array(1, 2), array(2, 3)))"
        )
        .await,
        [
            "array<struct<y:string,x:int>>",
            "array<struct<0:int,1:int>>"
        ]
    );
}

#[tokio::test]
async fn binary_string_functions_match_spark() {
    assert_eq!(
        first_row(
            "SELECT typeof(btrim(encode('  Spark ', 'utf-8'))), \
             typeof(left(encode('Spark SQL', 'utf-8'), 3)), \
             CAST(left(encode('Spark SQL', 'utf-8'), 3) AS STRING), \
             CAST(right(encode('Spark SQL', 'utf-8'), 3) AS STRING), \
             typeof(overlay(encode('Spark SQL', 'utf-8') PLACING encode('_', 'utf-8') FROM 6)), \
             CAST(overlay(encode('Spark SQL', 'utf-8') PLACING encode('ANSI ', 'utf-8') FROM 7 FOR 0) AS STRING)"
        )
        .await,
        ["string", "binary", "Spa", "SQL", "binary", "Spark ANSI SQL"]
    );
}
