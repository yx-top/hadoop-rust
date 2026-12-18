fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut directory = None;
    let mut bind = "127.0.0.1:8485".to_owned();
    let mut key_file = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => directory = Some(args.next().ok_or("--dir requires path")?),
            "--bind" => bind = args.next().ok_or("--bind requires address")?,
            "--native-key-file" => {
                key_file = Some(args.next().ok_or("--native-key-file requires path")?)
            }
            "--help" | "-h" => {
                println!(
                    "journalnode --dir STORAGE_DIRECTORY [--bind 127.0.0.1:8485] [--native-key-file FILE]\nWith key file: native authenticated log only, classic RPC disabled. Without: classic Hadoop QJournal subset."
                );
                return Ok(());
            }
            _ => return Err(format!("unknown argument {arg}").into()),
        }
    }
    let journal = hadoop_journal::Journal::open(directory.ok_or("--dir is required")?)?;
    let _server = if let Some(path) = key_file {
        let key = std::fs::read_to_string(path)?;
        hadoop_journal::JournalServer::start_secure(
            bind.parse()?,
            journal,
            key.trim_end_matches(['\r', '\n']),
        )?
    } else {
        hadoop_journal::JournalServer::start(bind.parse()?, journal)?
    };
    println!("journalnode listening on {}", _server.address);
    loop {
        std::thread::park();
    }
}
fn main() {
    if let Err(e) = run() {
        eprintln!("journalnode: {e}");
        std::process::exit(1)
    }
}
