use hadoop_webhdfs::Config;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = Config::default();
    let mut listen = "127.0.0.1:9870".to_string();
    let mut tls_dir = None;
    let mut backend_tls_dir = None;
    let mut backend_tls_name = None;
    let mut backend_transfer_tls_name = None;
    let mut delegation_path = None;
    let mut audit_path = None;
    let mut reload_seconds = 0u64;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            println!(
                "webhdfs --listen 127.0.0.1:9870 --namenode 127.0.0.1:9000 [--default-user hdfs] [--max-payload-bytes 67108864] [--max-inflight 8] [--public-url http://host:9870] [--tls-dir SERVER_DIR --backend-tls-dir CLIENT_DIR --backend-tls-name DNS_NAME --backend-transfer-tls-name DNS_NAME] [--delegation-store PATH] [--audit-file PATH] [--requests-per-second 100] [--rate-burst 200] [--tls-reload-seconds 60]\nTLS options enable certificate-bound identities; delegation and reload require TLS. Plain HTTP/SIMPLE is for isolated networks."
            );
            return Ok(());
        }
        let value = args.next().ok_or("option requires a value")?;
        match arg.as_str() {
            "--delegation-store" => delegation_path = Some(value),
            "--audit-file" => audit_path = Some(value),
            "--requests-per-second" => config.rate_limit.requests_per_second = value.parse()?,
            "--rate-burst" => config.rate_limit.burst = value.parse()?,
            "--tls-reload-seconds" => reload_seconds = value.parse()?,
            "--tls-dir" => tls_dir = Some(value),
            "--backend-tls-dir" => backend_tls_dir = Some(value),
            "--backend-tls-name" => backend_tls_name = Some(value),
            "--backend-transfer-tls-name" => backend_transfer_tls_name = Some(value),
            "--listen" => listen = value,
            "--namenode" => config.namenode = value,
            "--default-user" => config.default_user = value,
            "--max-payload-bytes" => config.max_payload_bytes = value.parse()?,
            "--max-inflight" => config.max_inflight = value.parse()?,
            "--public-url" => config.public_url = Some(value),
            _ => return Err(format!("unknown option {arg}").into()),
        }
    }
    if config.max_inflight == 0 || config.max_payload_bytes == 0 {
        return Err("limits must be positive".into());
    }
    if backend_transfer_tls_name.is_some() && backend_tls_dir.is_none() {
        return Err("--backend-transfer-tls-name requires native TLS configuration".into());
    }
    if config.rate_limit.requests_per_second == 0
        || config.rate_limit.burst == 0
        || reload_seconds > 86400
    {
        return Err("invalid rate or reload policy".into());
    }
    if (reload_seconds > 0 || delegation_path.is_some()) && tls_dir.is_none() {
        return Err("delegation and TLS reload require mutual TLS configuration".into());
    }
    if let Some(path) = audit_path {
        config.audit =
            std::sync::Arc::new(hadoop_webhdfs::security::FileAudit::open(path, 64 << 20)?);
    }
    let reload_paths = match (&tls_dir, &backend_tls_dir, &backend_tls_name) {
        (Some(server), Some(client), Some(name)) => Some((
            server.clone(),
            client.clone(),
            name.clone(),
            backend_transfer_tls_name.clone(),
        )),
        _ => None,
    };
    let tls = match (tls_dir, backend_tls_dir, backend_tls_name) {
        (None, None, None) => None,
        (Some(server), Some(client), Some(name)) => {
            config.require_authenticated = true;
            if config
                .public_url
                .as_ref()
                .is_some_and(|url| !url.starts_with("https://"))
            {
                return Err("secure mode public URL must use https".into());
            }
            let identity = hadoop_ipc::tls::ClientIdentity::from_dir(client, &name)?;
            if let Some(transfer_name) = backend_transfer_tls_name {
                config.backend_transfer_tls.insert(
                    config.default_user.clone(),
                    identity.with_server_name(&transfer_name)?,
                );
            }
            config
                .backend_tls
                .insert(config.default_user.clone(), identity);
            Some(hadoop_ipc::tls::ServerIdentity::from_dir(server)?)
        }
        _ => {
            return Err(
                "--tls-dir, --backend-tls-dir and --backend-tls-name must be used together".into(),
            );
        }
    };
    if let Some(path) = delegation_path {
        config.delegation = Some(std::sync::Arc::new(std::sync::Mutex::new(
            hadoop_ipc::delegation::TokenStore::open(path, &config.namenode, Default::default())?,
        )));
    }
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    eprintln!(
        "WebHDFS listening on {} ({})",
        listener.local_addr()?,
        if tls.is_some() {
            "mutual TLS 1.3"
        } else {
            "SIMPLE; isolated networks only"
        }
    );
    if let Some(identity) = tls {
        let identities = hadoop_ipc::rotation::ReloadableServerIdentity::new(identity);
        if reload_seconds > 0 {
            let (server_dir, client_dir, name, transfer_name) =
                reload_paths.expect("TLS paths available");
            let backend =
                hadoop_ipc::rotation::ReloadableClientIdentity::from_dir(&client_dir, &name)?;
            config
                .backend_rotating_tls
                .insert(config.default_user.clone(), backend.clone());
            let transfer = transfer_name
                .as_ref()
                .map(|name| {
                    hadoop_ipc::rotation::ReloadableClientIdentity::from_dir(&client_dir, name)
                })
                .transpose()?;
            if let Some(value) = &transfer {
                config
                    .backend_rotating_transfer_tls
                    .insert(config.default_user.clone(), value.clone());
            }
            let frontend = identities.clone();
            tokio::spawn(async move {
                let mut timer =
                    tokio::time::interval(std::time::Duration::from_secs(reload_seconds));
                timer.tick().await;
                loop {
                    timer.tick().await;
                    let values = (
                        hadoop_ipc::tls::ServerIdentity::from_dir(&server_dir),
                        hadoop_ipc::tls::ClientIdentity::from_dir(&client_dir, &name),
                        transfer_name
                            .as_ref()
                            .map(|name| {
                                hadoop_ipc::tls::ClientIdentity::from_dir(&client_dir, name)
                            })
                            .transpose(),
                    );
                    match values {
                        (Ok(server), Ok(client), Ok(transfer_value)) => {
                            let _ = backend.replace(client);
                            if let (Some(slot), Some(value)) = (&transfer, transfer_value) {
                                let _ = slot.replace(value);
                            }
                            if let Err(error) = frontend.replace(server) {
                                eprintln!("TLS reload rejected: {error}");
                            }
                        }
                        _ => eprintln!("TLS reload rejected; retaining previous identities"),
                    }
                }
            });
        }
        hadoop_webhdfs::serve_rotating_tls(listener, config, identities).await?;
        return Ok(());
    }
    axum::serve(listener, hadoop_webhdfs::router(config))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
