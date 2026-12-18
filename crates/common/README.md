# Native configuration

`Configuration::new()` starts empty; `load_file(path)` constructs from one resource,
`load_resources(paths)` and `merge_file(path)` apply resources in order.
`load_directory(path)` reads available core/hdfs/yarn/mapred default and site XML files.
The crate does not bundle upstream defaults or run Java.

`get` expands properties, `${env.NAME}`, environment fallbacks `${env.NAME:-fallback}`
and `${env.NAME-fallback}`, explicit `set_variable` entries, user.name and user.home.
Use `try_get` to preserve substitution cycle errors, or `get_raw` for literal text.
`get_bool`, `get_int`, `get_float`, `get_time_duration_ms` return typed Results.
Resource final properties reject later resources; explicit `set` overrides finals.
XML export preserves raw variables; JSON export expands values. Bulk export redacts
sensitive key names by default in the CLI; `--get` explicitly reveals the queried value.

Examples:

```
cargo run -p hadoop-common --bin hadoop-config -- --file core-site.xml --get fs.defaultFS
cargo run -p hadoop-common --bin hadoop-config -- --file core-site.xml --format xml
```

Limits: no JVM classpath, Java system-property discovery, XML XInclude, credential
provider plugins, Hadoop deprecation aliases, tags, reload/watch API, or regex-defined
sensitive keys. DOCTYPE is rejected. Catalog-wide tests reconstruct all 2015 XML
properties from the committed index; they do not claim upstream differential execution
or preservation of source comments/formatting. Configuration stores one winning source
rather than Hadoop's full source history.
