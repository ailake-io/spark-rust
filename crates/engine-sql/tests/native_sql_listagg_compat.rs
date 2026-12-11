use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

/// Expected values come from Spark 4.3.0 `spark-sql --master local[1]`.
async fn rows(sql: &str) -> Vec<Vec<String>> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".to_owned()
                        } else {
                            array_value_to_string(column, row).unwrap()
                        }
                    })
                    .collect()
            })
        })
        .collect()
}

#[tokio::test]
async fn listagg_and_string_agg_match_spark_examples() {
    for function in ["listagg", "string_agg"] {
        for (sql, expected) in [
            (
                "SELECT {f}(col) FROM VALUES ('a'), ('b'), ('c') AS tab(col)",
                "abc",
            ),
            (
                "SELECT {f}(col) WITHIN GROUP (ORDER BY col DESC) FROM VALUES ('a'), ('b'), ('c') AS tab(col)",
                "cba",
            ),
            (
                "SELECT {f}(col) FROM VALUES ('a'), (NULL), ('b') AS tab(col)",
                "ab",
            ),
            ("SELECT {f}(col) FROM VALUES ('a'), ('a') AS tab(col)", "aa"),
            (
                "SELECT {f}(col, ', ') FROM VALUES ('a'), ('b'), ('c') AS tab(col)",
                "a, b, c",
            ),
            (
                "SELECT {f}(col) FROM VALUES (NULL), (NULL) AS tab(col)",
                "NULL",
            ),
        ] {
            let sql = sql.replace("{f}", function);
            assert_eq!(rows(&sql).await, [[expected]], "{sql}");
        }
        // Without WITHIN GROUP, Spark plans DISTINCT through a hash
        // deduplication, so only the set of values is specified.
        let sql =
            format!("SELECT {function}(DISTINCT col) FROM VALUES ('a'), ('a'), ('b') AS tab(col)");
        let mut chars = rows(&sql).await[0][0].chars().collect::<Vec<_>>();
        chars.sort_unstable();
        assert_eq!(chars, ['a', 'b'], "{sql}");
    }
}

#[tokio::test]
async fn listagg_orders_groups_and_casts_like_spark() {
    assert_eq!(
        rows("SELECT typeof(listagg(col)) FROM VALUES ('a') AS tab(col)").await,
        [["string"]]
    );
    assert_eq!(
        rows("SELECT g, listagg(x, '-') WITHIN GROUP (ORDER BY x) FROM VALUES (1, 'b'), (1, 'a'), (2, 'c') AS t(g, x) GROUP BY g ORDER BY g").await,
        [["1", "a-b"], ["2", "c"]]
    );
    assert_eq!(
        rows("SELECT listagg(DISTINCT x, ',') WITHIN GROUP (ORDER BY x DESC) FROM VALUES ('a'), ('b'), ('a') AS t(x)").await,
        [["b,a"]]
    );
    assert_eq!(
        rows("SELECT string_agg(x) WITHIN GROUP (ORDER BY y) FROM VALUES ('a', 2), ('b', 1) AS t(x, y)").await,
        [["ba"]]
    );
    assert_eq!(
        rows("SELECT listagg(x) FROM VALUES (1), (2) AS t(x)").await,
        [["12"]]
    );
}
