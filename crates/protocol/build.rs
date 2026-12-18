fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    let schema = protox::compile(
        [
            "proto/ClientNamenodeProtocol.proto",
            "proto/DatanodeProtocol.proto",
        ],
        ["proto"],
    )?;
    prost_build::Config::new()
        .disable_comments(["."])
        .compile_fds(schema)?;
    Ok(())
}
