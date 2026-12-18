//! Cloud paths resolve through the session's object store registry.

use engine_sql::NativeSession;

#[tokio::test]
async fn cloud_schemes_get_a_store_and_unknown_ones_fail_clearly() {
    let session = NativeSession::new();
    let runtime = session.session_state().runtime_env().clone();
    // MinIO-style settings; no request is made to build the client.
    std::env::set_var("AWS_ACCESS_KEY_ID", "test");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
    std::env::set_var("AWS_REGION", "us-east-1");
    std::env::set_var("AWS_ENDPOINT", "http://127.0.0.1:9");
    std::env::set_var("AWS_ALLOW_HTTP", "true");
    use datafusion::execution::object_store::ObjectStoreUrl;
    for path in ["s3://bucket", "s3a://bucket"] {
        let url = ObjectStoreUrl::parse(path).unwrap();
        assert!(runtime.object_store(&url).is_ok(), "{path}");
    }
    let unknown = ObjectStoreUrl::parse("foo://bucket").unwrap();
    let error = runtime.object_store(&unknown).unwrap_err().to_string();
    assert!(
        error.contains("no object store for scheme 'foo'"),
        "{error}"
    );

    // An unreachable endpoint is an I/O error, not "no suitable object store".
    let error = match session
        .sql("SELECT * FROM parquet.`s3://bucket/missing.parquet`")
        .await
    {
        Ok(q) => q.collect().await.unwrap_err().to_string(),
        Err(e) => e.to_string(),
    };
    assert!(!error.contains("No suitable object store"), "{error}");
}
