//! Operadores bitwise e shifts do Spark 4.3 (`bitwiseExpressions.scala`,
//! `mathExpressions.scala`): `&`, `|`, `^`, `~` preservam o tipo integral;
//! shifts aceitam INT/BIGINT, mascaram a distância como Java (`& 31`/`& 63`)
//! e `>>>` desloca sem sinal.

use datafusion::arrow::util::pretty::pretty_format_batches;
use engine_sql::NativeSession;

async fn rows(query: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(query)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .filter(|line| line.starts_with('|'))
        .skip(1)
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

async fn types(query: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.data_type().to_string())
        .collect()
}

#[tokio::test]
async fn bitwise_operators_keep_integral_type() {
    assert_eq!(
        rows("SELECT 5 & 3, 5 | 3, 5 ^ 3, ~5, -1 & 255, ~CAST(NULL AS INT), 5 & NULL").await,
        ["| 1 | 7 | 6 | -6 | 255 | | |"]
    );
    assert_eq!(
        types(
            "SELECT CAST(5 AS TINYINT) & CAST(3 AS TINYINT) AS a, \
                    CAST(5 AS SMALLINT) | CAST(3 AS SMALLINT) AS b, \
                    ~CAST(5 AS TINYINT) AS c, 5L ^ 3L AS d, CAST(5 AS TINYINT) & 3L AS e"
        )
        .await,
        ["Int8", "Int16", "Int8", "Int64", "Int64"]
    );
    assert_eq!(
        rows("SELECT ~CAST(127 AS TINYINT), CAST(-128 AS TINYINT) ^ CAST(127 AS TINYINT)").await,
        ["| -128 | -1 |"]
    );
}

#[tokio::test]
async fn shifts_follow_java_semantics() {
    assert_eq!(
        rows(
            "SELECT shiftleft(1, 33), 1 << 31, shiftleft(1, -1), shiftleft(1L, 65), \
                    shiftright(-8, 1), -8 >> 33, shiftrightunsigned(-8, 28), \
                    -8L >>> 60, shiftrightunsigned(-8L, 1)"
        )
        .await,
        ["| 2 | -2147483648 | -2147483648 | 2 | -4 | -4 | 15 | 15 | 9223372036854775804 |"]
    );
    assert_eq!(
        rows("SELECT shiftleft(CAST(1 AS TINYINT), 8), shiftleft(NULL, 1), shiftright(4, NULL)")
            .await,
        ["| 256 | | |"]
    );
    assert_eq!(
        types(
            "SELECT shiftleft(CAST(1 AS TINYINT), 1) AS a, \
                    shiftleft(CAST(1 AS SMALLINT), 1) AS b, shiftleft(1, 1) AS c, \
                    shiftleft(1L, 1) AS d, 1 >>> 1 AS e"
        )
        .await,
        ["Int32", "Int32", "Int32", "Int64", "Int32"]
    );
}
