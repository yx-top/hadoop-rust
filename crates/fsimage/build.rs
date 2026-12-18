fn main() -> Result<(), Box<dyn std::error::Error>> {
    use prost::Message;
    println!("cargo:rerun-if-changed=proto/fsimage.proto");
    let schema = protox::compile(
        [
            "proto/fsimage.proto",
            "../protocol/proto/ClientNamenodeProtocol.proto",
        ],
        ["../protocol/proto", "proto"],
    )
    .map_err(|e| format!("fsimage.proto: {e}"))?;
    std::fs::write(
        std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("fsimage-descriptor.bin"),
        schema.encode_to_vec(),
    )?;
    prost_build::Config::new()
        .enable_type_names()
        .file_descriptor_set_path(
            std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("fsimage-descriptor.bin"),
        )
        .disable_comments(["."])
        .compile_fds(schema)?;
    Ok(())
}
