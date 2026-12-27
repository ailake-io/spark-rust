//! Fetch the Avro reader schema named by Spark's `avroSchemaUrl` option.

/// Read a schema from a local path/file URL or HTTP(S) URL.
pub(crate) async fn read(url: &str) -> Result<String, String> {
    let parsed = match reqwest::Url::parse(url) {
        Ok(parsed) => parsed,
        Err(_) => return std::fs::read_to_string(url).map_err(|error| error.to_string()),
    };
    if parsed.scheme() == "file" {
        let path = parsed
            .to_file_path()
            .map_err(|()| format!("invalid file URL {url:?}"))?;
        return std::fs::read_to_string(path).map_err(|error| error.to_string());
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "unsupported schema URL scheme {:?}",
            parsed.scheme()
        ));
    }
    let response = reqwest::get(parsed)
        .await
        .map_err(|error| error.to_string())?;
    let response = response
        .error_for_status()
        .map_err(|error| error.to_string())?;
    response.text().await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[tokio::test]
    async fn fetches_http_schema_text() {
        let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind schema server");
        let address = listener.local_addr().expect("schema server address");
        let body = schema.as_bytes().to_vec();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept schema request");
            let mut request = [0; 2048];
            let _ = stream.read(&mut request);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .expect("write response headers");
            stream.write_all(&body).expect("write schema response");
        });

        let fetched = super::read(&format!("http://{address}/schema.avsc"))
            .await
            .expect("fetch schema over HTTP");
        assert_eq!(fetched, schema);
        server.join().expect("join schema server");
    }
}
