fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    let schema = protox::compile(
        [
            "proto/applicationmaster_protocol.proto",
            "proto/applicationclient_protocol.proto",
            "proto/containermanagement_protocol.proto",
            "proto/yarn_security_token.proto",
        ],
        ["proto"],
    )?;
    prost_build::Config::new()
        .disable_comments(["."])
        .compile_fds(schema)?;
    Ok(())
}
