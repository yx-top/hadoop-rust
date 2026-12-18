# hadoop-webhdfs

This crate is a small WebHDFS HTTP gateway for an isolated network. It translates
`/webhdfs/v1/` requests into the native `hadoop-client` IPC v9 and DataTransfer
Protocol calls. It does not implement a second filesystem or use the local disk.

Run it with:

```text
cargo run -p hadoop-webhdfs --bin webhdfs -- --listen 127.0.0.1:9870 --namenode 127.0.0.1:9000
```

The gateway supports `CREATE`, `OPEN`, `MKDIRS`, `LISTSTATUS`, `GETFILESTATUS`,
`DELETE`, `RENAME`, `GETCONTENTSUMMARY`, `SETPERMISSION`, `SETOWNER`, and
`SETREPLICATION`. `CREATE` and `OPEN` use WebHDFS's two-step `307` redirect;
the second request carries a single-use, short-lived gateway token. `OPEN`
supports `offset` and `length` and streams a bounded range from DataNodes.

Responses use Hadoop's `RemoteException` JSON shape. Request bodies and metadata
responses are bounded by `Config::max_payload_bytes`; concurrent RPCs are bounded
by `max_inflight`; uploads have a deadline (`body_timeout`). `LISTSTATUS` is
limited by `max_listing_entries` so an accidentally broad path cannot allocate
unbounded memory. The command line exposes `--listen`, `--namenode`,
`--default-user`, `--max-payload-bytes`, `--max-inflight`, and `--public-url`.

Legacy HTTP mode treats SIMPLE `user.name` as a claimed identity and must be
restricted to a trusted isolated network. Native mutual TLS mode is enabled by
`--tls-dir SERVER_DIR --backend-tls-dir CLIENT_DIR --backend-tls-name DNS_NAME`.
All three options are required together. The frontend derives the user from a
verified, allowlisted client certificate, rejects a differing `user.name`, and
uses the configured certificate for secure backend RPC and block transfer.
The CLI enables the principal named by `--default-user`; the library's
`Config::backend_tls` supports separate certificates for multiple principals.
Use `--backend-transfer-tls-name DNS_NAME` (or `Config::backend_transfer_tls`)
when the DataNode certificate server name differs from the NameNode name.
Missing frontend/backend identity fails closed. No trusted HTTP identity headers
or proxy-user impersonation are implemented. Public URLs in secure mode require
HTTPS, and redirects retain the authenticated user. See `../ipc/README.md`
for directory layout. Delegation tokens, SASL, encrypted HDFS files and erasure
coding are rejected explicitly.

The integration test starts a real HTTP listener, IPC NameNode callback, and
DataNode transfer listener. It verifies two-phase CREATE, multi-block range OPEN,
JSON metadata, all supported mutation calls, standard errors, payload limits,
method restrictions, and one-time redirect tokens.
