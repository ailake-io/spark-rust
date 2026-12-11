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

/// Ciphertexts produced by Spark 4.3.0 decrypt to the same plaintext, and
/// deterministic encryptions (ECB, fixed IV) match Spark byte for byte.
#[tokio::test]
async fn aes_matches_spark() {
    assert_eq!(
        first_row(
            "SELECT CAST(aes_decrypt(unhex('83F16B2AA704794132802D248E6BFD4E380078182D1544813898AC97E709B28A94'), '0000111122223333') AS STRING), \
             CAST(aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS') AS STRING), \
             CAST(aes_decrypt(unbase64('2NYmDCjgXTbbxGA3/SnJEfFC/JQ7olk2VQWReIAAFKo='), '1234567890abcdef', 'CBC') AS STRING), \
             CAST(aes_decrypt(unbase64('AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4'), 'abcdefghijklmnop12345678ABCDEFGH', 'GCM', 'DEFAULT', 'This is an AAD mixed into the input') AS STRING), \
             base64(aes_encrypt('Spark SQL', '1234567890abcdef', 'ECB', 'PKCS')), \
             base64(aes_encrypt('Spark', 'abcdefghijklmnop12345678ABCDEFGH', 'CBC', 'DEFAULT', unhex('00000000000000000000000000000000'))), \
             base64(aes_encrypt('Spark', 'abcdefghijklmnop12345678ABCDEFGH', 'GCM', 'DEFAULT', unhex('000000000000000000000000'), 'This is an AAD mixed into the input')), \
             CAST(aes_decrypt(aes_encrypt('round trip', '0000111122223333'), '0000111122223333') AS STRING)"
        )
        .await,
        [
            "Spark",
            "Spark SQL",
            "Apache Spark",
            "Spark",
            "3lmwu+Mw0H3fi5NDvcu9lg==",
            "AAAAAAAAAAAAAAAAAAAAAPSd4mWyMZ5mhvjiAPQJnfg=",
            "AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4",
            "round trip",
        ]
    );
}

#[tokio::test]
async fn try_aes_decrypt_returns_null_and_aes_decrypt_errors_on_bad_input() {
    let batches = NativeSession::new()
        .sql("SELECT try_aes_decrypt(unhex('00112233'), '0000111122223333', 'GCM')")
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    assert!(batches[0].column(0).is_null(0));
    let failed = NativeSession::new()
        .sql("SELECT aes_decrypt(unhex('00112233'), '0000111122223333', 'GCM')")
        .await
        .expect("query should plan")
        .collect()
        .await;
    assert!(failed.is_err());
}
