fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/QJournalProtocol.proto");
    let schema = protox::compile(
        ["proto/QJournalProtocol.proto"],
        ["proto", "../protocol/proto"],
    )?;
    prost_build::Config::new()
        .disable_comments(["."])
        .compile_fds(schema)?;
    Ok(())
}
