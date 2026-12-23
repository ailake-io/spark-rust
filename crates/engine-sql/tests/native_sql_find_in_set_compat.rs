use datafusion::arrow::array::{Array, Int32Array};
use engine_sql::NativeSession;

#[tokio::test]
async fn find_in_set_returns_first_one_based_binary_match() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT find_in_set('ab', 'abc,b,ab,c,def') AS duplicate, find_in_set('z', 'a,b') AS absent, find_in_set('a,b', 'a,b') AS comma_search, find_in_set('', ',a,,') AS empty_first, find_in_set('', '') AS empty_only, find_in_set('é', 'x,é') AS unicode, find_in_set('A', 'a,A') AS binary_case, find_in_set(1, '0,1,2') AS implicit_cast")
        .await
        .expect("find_in_set expressions should plan")
        .collect()
        .await
        .expect("find_in_set expressions should execute");
    let output = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("integer results");
    let actual = (0..batches[0].num_columns())
        .map(|column| {
            batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("integer result")
                .value(0)
        })
        .collect::<Vec<_>>();
    assert_eq!(output.value(0), 3);
    assert_eq!(actual, vec![3, 0, 0, 1, 1, 2, 2, 2]);
}

#[tokio::test]
async fn find_in_set_propagates_null_inputs() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT find_in_set(CAST(NULL AS STRING), 'a,b') AS null_word, find_in_set('a', CAST(NULL AS STRING)) AS null_set")
        .await
        .expect("find_in_set NULL expressions should plan")
        .collect()
        .await
        .expect("find_in_set NULL expressions should execute");
    assert!(batches[0].column(0).is_null(0));
    assert!(batches[0].column(1).is_null(0));
}

#[tokio::test]
async fn find_in_set_evaluates_row_specific_words_and_lists() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT find_in_set(word, choices) AS position FROM (VALUES ('b', 'a,b,c'), ('x', 'a,b'), ('a,b', 'a,b'), ('', ',a')) AS t(word, choices)")
        .await
        .expect("find_in_set batch expression should plan")
        .collect()
        .await
        .expect("find_in_set batch expression should execute");
    let output: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("integer result")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(output, vec![2, 0, 0, 1]);
}
