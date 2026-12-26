//! Spark 4.3.0 `timestampadd` / `timestampdiff` / `product` semantics.

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn row(sql: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    (0..batches[0].num_columns())
        .map(|index| array_value_to_string(batches[0].column(index), 0).unwrap())
        .collect()
}

#[tokio::test]
async fn timestampadd_and_timestampdiff_match_spark() {
    assert_eq!(
        row("SELECT CAST(timestampadd(DAY, 1, TIMESTAMP '2021-01-01 00:00:00') AS STRING)").await,
        ["2021-01-02 00:00:00"]
    );
    assert_eq!(
        row("SELECT CAST(timestampadd(MONTH, 1, TIMESTAMP '2021-01-31 00:00:00') AS STRING)").await,
        ["2021-02-28 00:00:00"]
    );
    assert_eq!(
        row("SELECT CAST(timestampadd(YEAR, -1, TIMESTAMP '2020-02-29 00:00:00') AS STRING)").await,
        ["2019-02-28 00:00:00"]
    );
    assert_eq!(
        row("SELECT CAST(timestampadd('HOUR', 25, TIMESTAMP '2021-01-01 00:00:00') AS STRING)")
            .await,
        ["2021-01-02 01:00:00"]
    );
    assert_eq!(
        row("SELECT timestampdiff(DAY, TIMESTAMP '2021-01-01 00:00:00', TIMESTAMP '2021-01-03 12:00:00')").await,
        ["2"]
    );
    assert_eq!(
        row("SELECT timestampdiff(MONTH, TIMESTAMP '2021-01-31 00:00:00', TIMESTAMP '2021-02-28 00:00:00')").await,
        ["0"]
    );
    assert_eq!(
        row("SELECT timestampdiff(YEAR, TIMESTAMP '2020-02-29 00:00:00', TIMESTAMP '2021-02-28 00:00:00')").await,
        ["0"]
    );
    assert_eq!(
        row("SELECT timestampdiff(SECOND, TIMESTAMP '2021-01-01 00:00:00', TIMESTAMP '2021-01-01 00:01:30')").await,
        ["90"]
    );
    assert_eq!(
        row("SELECT typeof(timestampdiff(DAY, TIMESTAMP '2021-01-01', TIMESTAMP '2021-01-03'))")
            .await,
        ["bigint"]
    );
}

#[tokio::test]
// Spark SQL has no `product`; the DataFrame API's `F.product` plans `spark_product`.
async fn product_multiplies_non_null_values_as_double() {
    assert_eq!(
        row("SELECT spark_product(col) FROM VALUES (2), (3), (4) t(col)").await,
        ["24.0"]
    );
    assert_eq!(
        row("SELECT spark_product(col) FROM VALUES (2), (CAST(NULL AS INT)), (3) t(col)").await,
        ["6.0"]
    );
    assert_eq!(
        row("SELECT spark_product(col) FROM VALUES (CAST(NULL AS INT)) t(col)").await,
        [""]
    );
}
