//! Native Hadoop-style XML configuration, resource precedence and substitution.
use quick_xml::{Reader, events::Event};
use serde::Serialize;
use std::{collections::BTreeMap, env, fs, path::Path};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid XML: {0}")]
    Xml(#[from] quick_xml::Error),
    #[error("invalid configuration: {0}")]
    Structure(String),
    #[error("invalid value for {key}: {value}")]
    InvalidValue { key: String, value: String },
    #[error("variable substitution exceeds 20 expansions: {0}")]
    Substitution(String),
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Property {
    pub value: String,
    pub source: Option<String>,
    #[serde(rename = "final")]
    pub is_final: bool,
}

/// Later resources override earlier resources unless the earlier value is final.
/// Explicit `set` values form an overlay which takes precedence even over finals.
#[derive(Clone, Debug, Default)]
pub struct Configuration {
    properties: BTreeMap<String, Property>,
    overlay: BTreeMap<String, Property>,
    variables: BTreeMap<String, String>,
}

impl Configuration {
    pub fn new() -> Self {
        Self::default()
    }
    /// Load Hadoop resources in explicit order. Missing files are errors.
    pub fn load_resources<P: AsRef<Path>>(
        paths: impl IntoIterator<Item = P>,
    ) -> Result<Self, ConfigError> {
        let mut config = Self::new();
        for path in paths {
            config.merge_file(path)?;
        }
        Ok(config)
    }
    /// Load available standard resources from a local Hadoop configuration directory.
    pub fn load_directory(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let mut config = Self::new();
        for stem in ["core", "hdfs", "yarn", "mapred"] {
            for kind in ["default", "site"] {
                let file = path.as_ref().join(format!("{stem}-{kind}.xml"));
                if file.is_file() {
                    config.merge_file(file)?;
                }
            }
        }
        Ok(config)
    }
    pub fn load_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let mut config = Self::new();
        config.merge_file(path)?;
        Ok(config)
    }
    pub fn from_xml(xml: &str, source: Option<String>) -> Result<Self, ConfigError> {
        let mut config = Self::new();
        config.merge_xml(xml, source)?;
        Ok(config)
    }
    pub fn merge_file(&mut self, path: impl AsRef<Path>) -> Result<(), ConfigError> {
        let path = path.as_ref();
        let text = fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        self.merge_xml(&text, Some(path.display().to_string()))
    }
    /// Parse completely before changing configuration, so malformed resources are atomic.
    pub fn merge_xml(&mut self, xml: &str, source: Option<String>) -> Result<(), ConfigError> {
        let mut reader = Reader::from_str(xml);
        let mut stack = Vec::<String>::new();
        let mut parsed = Vec::new();
        let mut fields = BTreeMap::<String, String>::new();
        let mut saw_root = false;
        loop {
            match reader.read_event()? {
                Event::Start(e) => {
                    let tag = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                    if stack.is_empty() {
                        if tag != "configuration" || saw_root {
                            return Err(ConfigError::Structure(
                                "expected one configuration root".into(),
                            ));
                        }
                        saw_root = true;
                    }
                    if tag == "property" && stack.len() == 1 {
                        fields.clear();
                    }
                    stack.push(tag);
                }
                Event::Empty(e) => {
                    if stack.is_empty() {
                        if e.name().as_ref() != b"configuration" || saw_root {
                            return Err(ConfigError::Structure(
                                "expected configuration root".into(),
                            ));
                        }
                        saw_root = true;
                    } else if stack.len() == 2 && stack[1] == "property" {
                        fields
                            .entry(String::from_utf8_lossy(e.name().as_ref()).into_owned())
                            .or_default();
                    }
                }
                Event::Text(e) => {
                    let value = e.unescape()?;
                    if stack.len() == 3 && stack[1] == "property" {
                        fields.entry(stack[2].clone()).or_default().push_str(&value);
                    } else if !value.trim().is_empty() && stack.is_empty() {
                        return Err(ConfigError::Structure("text outside root".into()));
                    }
                }
                Event::CData(e) => {
                    if stack.len() == 3 && stack[1] == "property" {
                        fields
                            .entry(stack[2].clone())
                            .or_default()
                            .push_str(&String::from_utf8_lossy(e.as_ref()));
                    }
                }
                Event::End(_) => {
                    if stack.len() == 2 && stack[1] == "property" {
                        let name = fields
                            .get("name")
                            .map(|s| s.trim())
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| ConfigError::Structure("property missing name".into()))?
                            .to_owned();
                        // Hadoop ignores properties with no value element.
                        if let Some(value) = fields.get("value") {
                            parsed.push((
                                name,
                                Property {
                                    value: value.clone(),
                                    source: fields
                                        .get("source")
                                        .cloned()
                                        .or_else(|| source.clone()),
                                    is_final: fields
                                        .get("final")
                                        .is_some_and(|s| s.trim() == "true"),
                                },
                            ));
                        }
                    }
                    stack.pop();
                }
                Event::DocType(_) => {
                    return Err(ConfigError::Structure("DOCTYPE is unsupported".into()));
                }
                Event::Eof => break,
                _ => {}
            }
        }
        if !saw_root || !stack.is_empty() {
            return Err(ConfigError::Structure(
                "missing or incomplete configuration root".into(),
            ));
        }
        for (name, value) in parsed {
            if !self.properties.get(&name).is_some_and(|p| p.is_final) {
                self.properties.insert(name, value);
            }
        }
        Ok(())
    }
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.overlay.insert(
            key.into(),
            Property {
                value: value.into(),
                source: Some("programmatically".into()),
                is_final: false,
            },
        );
    }
    pub fn unset(&mut self, key: &str) {
        self.overlay.remove(key);
        self.properties.remove(key);
    }
    pub fn set_variable(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.variables.insert(key.into(), value.into());
    }
    pub fn property(&self, key: &str) -> Option<&Property> {
        self.overlay.get(key).or_else(|| self.properties.get(key))
    }
    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.property(key).map(|p| p.value.as_str())
    }
    pub fn get(&self, key: &str) -> Option<String> {
        self.try_get(key).ok().flatten()
    }
    pub fn get_or(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or_else(|| default.into())
    }
    pub fn try_get(&self, key: &str) -> Result<Option<String>, ConfigError> {
        let Some(raw) = self.get_raw(key) else {
            return Ok(None);
        };
        let mut result = raw.to_owned();
        for _ in 0..20 {
            let mut next = String::new();
            let mut rest = result.as_str();
            let mut changed = false;
            while let Some(start) = rest.find("${") {
                next.push_str(&rest[..start]);
                let Some(end) = rest[start + 2..].find('}') else {
                    next.push_str(&rest[start..]);
                    rest = "";
                    break;
                };
                let var = &rest[start + 2..start + 2 + end];
                let replacement = self.variable(var);
                if let Some(v) = replacement {
                    next.push_str(&v);
                    changed = true
                } else {
                    next.push_str(&rest[start..start + 3 + end]);
                }
                rest = &rest[start + 3 + end..];
            }
            next.push_str(rest);
            if !changed {
                return Ok(Some(next));
            }
            result = next;
        }
        if result.contains("${") {
            Err(ConfigError::Substitution(key.into()))
        } else {
            Ok(Some(result))
        }
    }
    fn variable(&self, key: &str) -> Option<String> {
        if let Some(envkey) = key.strip_prefix("env.") {
            let (name, fallback, empty_fallback) = if let Some((n, f)) = envkey.split_once(":-") {
                (n, Some(f), true)
            } else if let Some((n, f)) = envkey.split_once('-') {
                (n, Some(f), false)
            } else {
                (envkey, None, false)
            };
            return match env::var(name).ok() {
                Some(v) if !(empty_fallback && v.is_empty()) => Some(v),
                _ => fallback.map(str::to_owned),
            };
        }
        self.variables
            .get(key)
            .cloned()
            .or_else(|| self.get_raw(key).map(str::to_owned))
            .or_else(|| match key {
                "user.name" => env::var("USERNAME").or_else(|_| env::var("USER")).ok(),
                "user.home" => env::var("USERPROFILE").or_else(|_| env::var("HOME")).ok(),
                _ => None,
            })
    }
    pub fn get_with_source(&self, key: &str) -> Option<(String, Option<String>)> {
        Some((self.get(key)?, self.property(key)?.source.clone()))
    }
    pub fn is_final(&self, key: &str) -> bool {
        self.property(key).is_some_and(|p| p.is_final)
    }
    pub fn get_trimmed(&self, key: &str) -> Option<String> {
        self.get(key).map(|v| v.trim().into())
    }
    pub fn get_bool(&self, key: &str) -> Result<Option<bool>, ConfigError> {
        self.parse(key, |v| match v.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        })
    }
    pub fn get_int(&self, key: &str) -> Result<Option<i64>, ConfigError> {
        self.parse(key, |v| {
            if let Some(s) = v.strip_prefix("0x") {
                i64::from_str_radix(s, 16).ok()
            } else if let Some(s) = v.strip_prefix("-0x") {
                i64::from_str_radix(s, 16).ok()?.checked_neg()
            } else {
                v.parse().ok()
            }
        })
    }
    pub fn get_float(&self, key: &str) -> Result<Option<f64>, ConfigError> {
        self.parse(key, |v| v.parse().ok())
    }
    /// Convert binary storage suffixes b, kb, mb, gb, tb, pb, eb to bytes.
    pub fn get_storage_bytes(&self, key: &str) -> Result<Option<f64>, ConfigError> {
        self.parse(key, |v| {
            let index = v.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(v.len());
            let number = v[..index].trim().parse::<f64>().ok()?;
            let power = match v[index..].trim().to_ascii_lowercase().as_str() {
                "" | "b" | "bytes" => 0,
                "kb" | "kilobytes" => 1,
                "mb" | "megabytes" => 2,
                "gb" | "gigabytes" => 3,
                "tb" | "terabytes" => 4,
                "pb" | "petabytes" => 5,
                "eb" | "exabytes" => 6,
                _ => return None,
            };
            let result = number * 1024_f64.powi(power);
            result.is_finite().then_some(result)
        })
    }
    fn parse<T>(
        &self,
        key: &str,
        f: impl FnOnce(&str) -> Option<T>,
    ) -> Result<Option<T>, ConfigError> {
        let Some(value) = self.try_get(key)? else {
            return Ok(None);
        };
        f(value.trim())
            .map(Some)
            .ok_or_else(|| ConfigError::InvalidValue {
                key: key.into(),
                value,
            })
    }
    pub fn get_strings(&self, key: &str) -> Option<Vec<String>> {
        self.get(key).map(|v| {
            v.split(',')
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        })
    }
    /// Values without a suffix use milliseconds. Hadoop suffixes: ns, us, ms, s, m, h, d.
    pub fn get_time_duration_ms(&self, key: &str) -> Result<Option<i64>, ConfigError> {
        self.parse(key, |v| {
            let index = v.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(v.len());
            let n = v[..index].trim().parse::<i64>().ok()?;
            let factor = match v[index..].to_ascii_lowercase().as_str() {
                "ns" => return Some(n / 1_000_000),
                "us" => return Some(n / 1000),
                "" | "ms" => 1,
                "s" => 1000,
                "m" => 60_000,
                "h" => 3_600_000,
                "d" => 86_400_000,
                _ => return None,
            };
            n.checked_mul(factor)
        })
    }
    pub fn len(&self) -> usize {
        self.iter().count()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Property)> {
        self.properties
            .iter()
            .filter(|(k, _)| !self.overlay.contains_key(*k))
            .chain(self.overlay.iter())
    }
    pub fn to_json(&self, redact: bool) -> serde_json::Value {
        let mut m = serde_json::Map::new();
        for (k, p) in self.iter() {
            m.insert(k.clone(),serde_json::json!({"value":if redact&&is_sensitive(k){"<redacted>".into()}else{self.get(k).unwrap_or_else(||p.value.clone())},"source":p.source,"final":p.is_final}));
        }
        serde_json::Value::Object(m)
    }
    pub fn to_xml(&self, redact: bool) -> String {
        let mut s = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<configuration>\n");
        for (k, p) in self.iter() {
            let v = if redact && is_sensitive(k) {
                "<redacted>"
            } else {
                &p.value
            };
            s.push_str(&format!(
                "  <property><name>{}</name><value>{}</value><final>{}</final>",
                escape(k),
                escape(v),
                p.is_final
            ));
            if let Some(src) = &p.source {
                s.push_str(&format!("<source>{}</source>", escape(src)))
            }
            s.push_str("</property>\n");
        }
        s.push_str("</configuration>\n");
        s
    }
}
fn escape(value: &str) -> String {
    quick_xml::escape::escape(value).into_owned()
}
fn is_sensitive(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    [
        "password",
        "secret",
        "token",
        "credential",
        "access.key",
        "access-key",
    ]
    .iter()
    .any(|s| k.contains(s))
}
