use datafusion::arrow::array::Array;
use datafusion::arrow::array::{ArrayRef, StringArray, StringViewArray};
use engine_sql::NativeSession;

fn string_value(array: &ArrayRef) -> Option<String> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        (!values.is_null(0)).then(|| values.value(0).to_owned())
    } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        (!values.is_null(0)).then(|| values.value(0).to_owned())
    } else {
        panic!(
            "trim family should return STRING, got {:?}",
            array.data_type()
        );
    }
}

#[tokio::test]
async fn trim_family_matches_character_set_direction_and_null_semantics() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                trim('  Spark SQL  ') AS default_both, \
                trim(BOTH 'SL' FROM 'SSparkSQLS') AS explicit_both, \
                trim(LEADING 'x' FROM 'xxxéx') AS explicit_leading, \
                trim(TRAILING 'xy' FROM 'abcxyx') AS explicit_trailing, \
                trim('x' FROM 'xxvaluexx') AS function_trim_set, \
                trim('' FROM 'abc') AS empty_trim_set, \
                ltrim('  a ') AS leading_space, \
                rtrim(' a  ') AS trailing_space, \
                btrim('SSparkSQLS', 'SL') AS btrim_set, \
                trim(CAST(NULL AS STRING)) AS null_source, \
                btrim('abc', CAST(NULL AS STRING)) AS null_set",
        )
        .await
        .expect("trim family should plan")
        .collect()
        .await
        .expect("trim family should execute");

    let values = batches[0].columns();
    let actual = values.iter().map(string_value).collect::<Vec<_>>();
    assert_eq!(actual[0].as_deref(), Some("Spark SQL"));
    assert_eq!(actual[1].as_deref(), Some("parkSQ"));
    assert_eq!(actual[2].as_deref(), Some("éx"));
    assert_eq!(actual[3].as_deref(), Some("abc"));
    assert_eq!(actual[4].as_deref(), Some("value"));
    assert_eq!(actual[5].as_deref(), Some("abc"));
    assert_eq!(actual[6].as_deref(), Some("a "));
    assert_eq!(actual[7].as_deref(), Some(" a"));
    assert_eq!(actual[8].as_deref(), Some("parkSQ"));
    assert_eq!(actual[9], None);
    assert_eq!(actual[10], None);
}

#[tokio::test]
async fn btrim_supports_binary_source_and_binary_trim_set() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                btrim(x'20537061726b2053514c20') AS default_trim, \
                btrim(x'53537061726b53514c53', x'534c') AS explicit_trim",
        )
        .await
        .expect("binary btrim should plan")
        .collect()
        .await
        .expect("binary btrim should execute");
    let columns = batches[0].columns();
    let default_trim = columns[0]
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("Spark's btrim returns STRING for BINARY input")
        .value(0);
    let explicit_trim = columns[1]
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .expect("Spark's btrim returns STRING for BINARY input")
        .value(0);
    assert_eq!(default_trim, "Spark SQL");
    assert_eq!(explicit_trim, "parkSQ");
}
