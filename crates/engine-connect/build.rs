fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);

    let google_protos = protoc_bin_vendored::include_path()?;
    let google_protos = google_protos
        .to_str()
        .ok_or("invalid protoc include path")?;
    let include_dirs = ["../../proto", google_protos];
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        // Buffered for ReattachExecute: clones share the bytes.
        .bytes(".spark.connect.ExecutePlanResponse.ArrowBatch.data")
        .compile_protos(&["../../proto/spark/connect/base.proto"], &include_dirs)?;
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["../../proto/internal/plugin.proto"], &include_dirs)?;
    println!("cargo:rerun-if-changed=../../proto/internal/plugin.proto");

    for entry in std::fs::read_dir("../../proto/spark/connect")? {
        println!("cargo:rerun-if-changed={}", entry?.path().display());
    }
    Ok(())
}
