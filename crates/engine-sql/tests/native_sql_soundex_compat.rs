use datafusion::arrow::array::{Array, StringArray};
use engine_sql::NativeSession;

#[tokio::test]
async fn soundex_matches_spark_ascii_vowel_and_hw_rules() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                soundex('Robert') AS robert, \
                soundex('Rupert') AS rupert, \
                soundex('Ashcraft') AS ashcraft, \
                soundex('baba') AS vowels_separate_codes, \
                soundex('BHBAB') AS h_does_not_separate_codes, \
                soundex('BWBAB') AS w_does_not_separate_codes, \
                soundex('') AS empty",
        )
        .await
        .expect("soundex query should plan")
        .collect()
        .await
        .expect("soundex query should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("soundex should return STRING")
        })
        .collect::<Vec<_>>();

    let expected = ["R163", "R163", "A261", "B100", "B100", "B100", ""];
    for (array, expected) in values.iter().zip(expected) {
        assert_eq!(array.value(0), expected);
    }
}

#[tokio::test]
async fn soundex_preserves_spark_null_and_non_ascii_byte_behavior() {
    let batches = NativeSession::new()
        .sql(
            "SELECT \
                soundex(CAST(NULL AS STRING)) AS typed_null, \
                soundex(NULL) AS untyped_null, \
                soundex('Émile') AS non_ascii_first_byte, \
                soundex('AéB') AS accent_inside_ascii",
        )
        .await
        .expect("soundex NULL/Unicode query should plan")
        .collect()
        .await
        .expect("soundex NULL/Unicode query should execute");

    let batch = &batches[0];
    let values = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("soundex should return STRING")
        })
        .collect::<Vec<_>>();

    assert!(values[0].is_null(0));
    assert!(values[1].is_null(0));
    assert_eq!(values[2].value(0), "Émile");
    assert_eq!(values[3].value(0), "A100");
}
