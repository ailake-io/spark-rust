use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn parse_url_query_key_is_interpreted_as_a_regex() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                parse_url('http://host/?aX=regex-match&a.=literal-key', 'QUERY', 'a.') \
                    AS regex_key, \
                parse_url('http://host/path', 'HOST', 'ignored') AS non_query_with_key",
        )
        .await
        .expect("parse_url regex query key should plan")
        .collect()
        .await
        .expect("parse_url regex query key should execute");

    let result = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("parse_url should return STRING");
    assert_eq!(result.value(0), "regex-match");
    let non_query = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("parse_url should return STRING");
    assert!(non_query.is_null(0));
}
