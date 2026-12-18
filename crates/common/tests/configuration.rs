use hadoop_common::{ConfigError, Configuration};
fn xml(properties: &str) -> String {
    format!("<configuration>{properties}</configuration>")
}
fn prop(k: &str, v: &str) -> String {
    format!("<property><name>{k}</name><value>{v}</value></property>")
}
fn config(k: &str, v: &str) -> Configuration {
    Configuration::from_xml(&xml(&prop(k, v)), Some("test.xml".into())).unwrap()
}
#[test]
fn priority_final_and_overlay() {
    let mut c = Configuration::from_xml(
        &xml("<property><name>a</name><value>first</value><final>true</final></property>"),
        Some("first".into()),
    )
    .unwrap();
    c.merge_xml(&xml(&prop("a", "second")), Some("second".into()))
        .unwrap();
    assert_eq!(c.get("a").as_deref(), Some("first"));
    assert!(c.is_final("a"));
    c.set("a", "explicit");
    assert_eq!(c.get("a").as_deref(), Some("explicit"));
    assert_eq!(c.len(), 1);
    assert_eq!(
        c.get_with_source("a").unwrap().1.as_deref(),
        Some("programmatically")
    );
}
#[test]
fn latest_resource_wins() {
    let mut c = config("a", "1");
    c.merge_xml(&xml(&prop("a", "2")), Some("second".into()))
        .unwrap();
    assert_eq!(
        c.get_with_source("a"),
        Some(("2".into(), Some("second".into())))
    );
}
#[test]
fn entity_cdata_unicode() {
    let c = Configuration::from_xml(
        &xml(
            "<property><name>name-cn</name><value>a&amp;b<![CDATA[<raw>]]>snow</value></property>",
        ),
        None,
    )
    .unwrap();
    assert_eq!(c.get("name-cn").as_deref(), Some("a&b<raw>snow"));
}
#[test]
fn empty_and_missing_values() {
    let c=Configuration::from_xml(&xml("<property><name>empty</name><value/></property><property><name>missing</name></property>"),None).unwrap();
    assert_eq!(c.get("empty"), Some(String::new()));
    assert_eq!(c.get("missing"), None);
}
#[test]
fn preserves_whitespace() {
    let c = config("x", "  spaced  ");
    assert_eq!(c.get("x").as_deref(), Some("  spaced  "));
    assert_eq!(c.get_trimmed("x").as_deref(), Some("spaced"));
}
#[test]
fn recursive_variables_and_unresolved() {
    let mut c = config("a", "${b}/file/${unknown}");
    c.set("b", "${base}");
    c.set_variable("base", "/tmp");
    assert_eq!(c.get("a").as_deref(), Some("/tmp/file/${unknown}"));
}
#[test]
fn environment_fallback() {
    let c = config(
        "a",
        "${env.HADOOP_COMMON_TEST_UNLIKELY_ABSENT:-fallback}/${env.HADOOP_COMMON_TEST_UNLIKELY_ABSENT-other}",
    );
    assert_eq!(c.get("a").as_deref(), Some("fallback/other"));
}
#[test]
fn circular_substitution_errors() {
    let mut c = config("a", "${b}");
    c.set("b", "${a}");
    assert!(matches!(c.try_get("a"), Err(ConfigError::Substitution(_))));
    assert_eq!(c.get("a"), None);
}
#[test]
fn typed_getters() {
    let mut c = config("number", "0x7f");
    c.set("negative", "-0x7f");
    c.set("boolean", "true");
    c.set("float", "1.25");
    assert_eq!(c.get_int("number").unwrap(), Some(127));
    assert_eq!(c.get_int("negative").unwrap(), Some(-127));
    assert_eq!(c.get_bool("boolean").unwrap(), Some(true));
    assert_eq!(c.get_float("float").unwrap(), Some(1.25));
    assert!(c.get_bool("number").is_err());
    assert_eq!(c.get_int("missing").unwrap(), None);
}
#[test]
fn durations_and_overflow() {
    let mut c = Configuration::new();
    for (v, ms) in [
        ("1000ns", 0),
        ("1000us", 1),
        ("12ms", 12),
        ("2s", 2000),
        ("2m", 120000),
        ("1h", 3600000),
        ("1d", 86400000),
        ("5", 5),
        ("-2s", -2000),
    ] {
        c.set("t", v);
        assert_eq!(c.get_time_duration_ms("t").unwrap(), Some(ms), "{v}");
    }
    for v in ["3weeks", "9223372036854775807d", "1.5s"] {
        c.set("t", v);
        assert!(c.get_time_duration_ms("t").is_err());
    }
}
#[test]
fn export_round_trip_and_redaction() {
    let mut c = config("a", "&lt;value&gt;&amp;");
    c.set("db.password", "hunter2");
    let round = Configuration::from_xml(&c.to_xml(false), None).unwrap();
    assert_eq!(round.get("a"), c.get("a"));
    assert_eq!(round.get("db.password").as_deref(), Some("hunter2"));
    assert!(!c.to_xml(true).contains("hunter2"));
    assert!(!c.to_json(true).to_string().contains("hunter2"));
    assert!(c.to_json(false).to_string().contains("hunter2"));
}
#[test]
fn atomic_invalid_resource() {
    let mut c = config("a", "before");
    let bad = "<configuration><property><name>a</name><value>after</value></property><property><value>bad</value></property></configuration>";
    assert!(c.merge_xml(bad, None).is_err());
    assert_eq!(c.get("a").as_deref(), Some("before"));
    for bad in [
        "",
        "<wrong/>",
        "<configuration>",
        "<configuration></wrong>",
        "<configuration/><configuration/>",
        "<!DOCTYPE configuration><configuration/>",
    ] {
        assert!(Configuration::from_xml(bad, None).is_err(), "{bad}");
    }
}
#[test]
fn lists_and_unset() {
    let mut c = config("list", " one, two ,, three ");
    assert_eq!(c.get_strings("list").unwrap(), vec!["one", "two", "three"]);
    c.unset("list");
    assert!(c.is_empty());
}
#[test]
fn fixture_catalog_has_expected_hadoop_defaults() {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../compat/3.5.0/config.jsonl"
    );
    let catalog = std::fs::read_to_string(file).unwrap();
    let row = catalog
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["name"] == "hadoop.tmp.dir")
        .unwrap();
    assert_eq!(row["default"], "/tmp/hadoop-${user.name}");
    let mut c = Configuration::new();
    c.set("hadoop.tmp.dir", row["default"].as_str().unwrap());
    c.set_variable("user.name", "alice");
    assert_eq!(
        c.get("hadoop.tmp.dir").as_deref(),
        Some("/tmp/hadoop-alice")
    );
}
#[test]
fn missing_file_reports_path() {
    assert!(matches!(
        Configuration::load_file("__missing_hadoop_common__.xml"),
        Err(ConfigError::Io { .. })
    ));
}
#[test]
fn all_2015_catalog_properties_parse_as_resources() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../compat/3.5.0/config.jsonl"
    ))
    .unwrap();
    let mut files = std::collections::BTreeMap::<String, String>::new();
    let mut count = 0;
    for line in text.lines() {
        let r: serde_json::Value = serde_json::from_str(line).unwrap();
        let out = files.entry(r["file"].as_str().unwrap().into()).or_default();
        out.push_str("<property><name>");
        out.push_str(&quick_xml::escape::escape(r["name"].as_str().unwrap()));
        out.push_str("</name>");
        if let Some(v) = r["default"].as_str() {
            out.push_str("<value>");
            out.push_str(&quick_xml::escape::escape(v));
            out.push_str("</value>");
        }
        if r["final"].as_bool() == Some(true) {
            out.push_str("<final>true</final>");
        }
        out.push_str("</property>");
        count += 1;
    }
    assert_eq!(count, 2015);
    assert_eq!(files.len(), 4);
    for (file, resource) in files {
        let parsed = Configuration::from_xml(&xml(&resource), Some(file.clone())).unwrap();
        assert!(!parsed.is_empty(), "{file}");
        for (_, p) in parsed.iter() {
            assert_eq!(p.source.as_deref(), Some(file.as_str()));
        }
    }
}
#[test]
fn storage_units_and_boolean_case() {
    let mut c = config("storage", "1.5GB");
    assert_eq!(
        c.get_storage_bytes("storage").unwrap(),
        Some(1.5 * 1024f64.powi(3))
    );
    c.set("bool", "TRUE");
    assert_eq!(c.get_bool("bool").unwrap(), Some(true));
    c.set("storage", "1widget");
    assert!(c.get_storage_bytes("storage").is_err());
}
