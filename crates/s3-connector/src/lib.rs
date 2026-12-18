//! Deliberately bounded, path-style S3 connector. No JVM or credential discovery.
use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Method, Url,
    blocking::{Client, Response},
};
use ring::hmac;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    time::Duration,
};

pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}
pub struct S3Client {
    endpoint: Url,
    region: String,
    credentials: Credentials,
    client: Client,
    pub max_bytes: u64,
}
#[derive(Debug, Clone)]
pub struct ObjectHead {
    pub bytes: u64,
    pub etag: String,
}
#[derive(Debug, Deserialize)]
pub struct Object {
    #[serde(rename = "Key")]
    pub key: String,
    #[serde(rename = "Size")]
    pub bytes: u64,
}
#[derive(Debug, Deserialize)]
#[serde(rename = "ListBucketResult")]
struct ListPage {
    #[serde(rename = "IsTruncated")]
    truncated: bool,
    #[serde(rename = "NextContinuationToken")]
    next: Option<String>,
    #[serde(rename = "Contents", default)]
    objects: Vec<Object>,
}
pub fn validate_key(key: &str, prefix: bool) -> Result<()> {
    ensure!(
        key.len() <= 1024 && !key.chars().any(char::is_control) && !key.contains('\\'),
        "invalid S3 key"
    );
    let value = if prefix {
        key.strip_suffix('/').unwrap_or(key)
    } else {
        key
    };
    ensure!(
        (prefix && value.is_empty())
            || (!value.is_empty()
                && value
                    .split('/')
                    .all(|p| !p.is_empty() && p != "." && p != "..")),
        "key must contain nonempty relative path components"
    );
    Ok(())
}
fn bucket(value: &str) -> Result<()> {
    ensure!(
        (3..=63).contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
            && !value.contains("..")
            && value.parse::<std::net::IpAddr>().is_err(),
        "invalid DNS bucket name"
    );
    Ok(())
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn hash(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}
fn mac(key: &[u8], value: &str) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), value.as_bytes())
        .as_ref()
        .to_vec()
}
fn encode(value: &str, slash: bool) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) || (slash && b == b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
fn signature(
    secret: &str,
    date: &str,
    region: &str,
    service: &str,
    string_to_sign: &str,
) -> String {
    let key = mac(format!("AWS4{secret}").as_bytes(), date);
    let key = mac(&key, region);
    let key = mac(&key, service);
    hex(&mac(&mac(&key, "aws4_request"), string_to_sign))
}
impl S3Client {
    pub fn new(
        endpoint: &str,
        region: &str,
        credentials: Credentials,
        allow_http_loopback: bool,
        max_bytes: u64,
    ) -> Result<Self> {
        let endpoint = Url::parse(endpoint)?;
        ensure!(
            endpoint.host_str().is_some()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.path() == "/"
                && endpoint.query().is_none()
                && endpoint.fragment().is_none(),
            "endpoint must be an origin without credentials, path, query or fragment"
        );
        let loopback = endpoint
            .host_str()
            .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
            .is_some_and(|a| a.is_loopback());
        ensure!(
            endpoint.scheme() == "https"
                || (endpoint.scheme() == "http" && allow_http_loopback && loopback),
            "HTTPS required; explicit HTTP test exception requires a numeric loopback IP"
        );
        ensure!(
            !region.is_empty()
                && region
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid region"
        );
        ensure!(
            !credentials.access_key.is_empty()
                && credentials
                    .access_key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric())
                && !credentials.secret_key.is_empty(),
            "invalid credentials"
        );
        if let Some(token) = &credentials.session_token {
            ensure!(
                !token.is_empty() && token.bytes().all(|b| (33..=126).contains(&b)),
                "invalid session token"
            );
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(300))
            .build()?;
        Ok(Self {
            endpoint,
            region: region.into(),
            credentials,
            client,
            max_bytes,
        })
    }
    fn request(
        &self,
        method: Method,
        bucket_name: &str,
        key: &str,
        query: &[(&str, &str)],
        payload: &str,
        extra: &[(&str, String)],
    ) -> Result<reqwest::blocking::RequestBuilder> {
        bucket(bucket_name)?;
        let path = format!("/{}/{}", bucket_name, encode(key, true));
        let mut pairs: Vec<_> = query
            .iter()
            .map(|(k, v)| (encode(k, false), encode(v, false)))
            .collect();
        pairs.sort();
        let query = pairs
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let mut url = self.endpoint.clone();
        url.set_path(&path);
        if !query.is_empty() {
            url.set_query(Some(&query));
        }
        ensure!(url.path() == path, "URL normalization changed object key");
        let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
        let now = chrono::Utc::now();
        let stamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date = &stamp[..8];
        let mut headers = BTreeMap::from([
            ("host", host.to_string()),
            ("x-amz-content-sha256", payload.into()),
            ("x-amz-date", stamp.clone()),
        ]);
        if let Some(token) = &self.credentials.session_token {
            headers.insert("x-amz-security-token", token.clone());
        }
        for (k, v) in extra {
            headers.insert(*k, v.clone());
        }
        let signed = headers.keys().copied().collect::<Vec<_>>().join(";");
        let canonical_headers = headers
            .iter()
            .map(|(k, v)| format!("{k}:{}\n", v.trim()))
            .collect::<String>();
        let canonical = format!(
            "{}\n{path}\n{query}\n{canonical_headers}\n{signed}\n{payload}",
            method.as_str()
        );
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hash(canonical.as_bytes())
        );
        let sig = signature(
            &self.credentials.secret_key,
            date,
            &self.region,
            "s3",
            &to_sign,
        );
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={sig}",
            self.credentials.access_key
        );
        let mut request = self
            .client
            .request(method, url)
            .header("authorization", authorization);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        Ok(request)
    }
    pub fn head(&self, bucket: &str, key: &str) -> Result<ObjectHead> {
        validate_key(key, false)?;
        let response = checked(
            self.request(Method::HEAD, bucket, key, &[], &hash(b""), &[])?
                .send()?,
        )?;
        Ok(ObjectHead {
            bytes: response
                .headers()
                .get("content-length")
                .context("missing object length")?
                .to_str()?
                .parse()?,
            etag: response
                .headers()
                .get("etag")
                .context("missing ETag")?
                .to_str()?
                .into(),
        })
    }
    /// Downloads into an anonymous temporary file; verifies length before returning it.
    pub fn download(&self, bucket: &str, key: &str) -> Result<File> {
        let head = self.head(bucket, key)?;
        ensure!(
            head.bytes <= self.max_bytes,
            "object exceeds temporary download limit"
        );
        let mut response = checked(
            self.request(
                Method::GET,
                bucket,
                key,
                &[],
                &hash(b""),
                &[("if-match", head.etag)],
            )?
            .send()?,
        )?;
        let mut file = tempfile::tempfile()?;
        let bytes = std::io::copy(
            &mut response.by_ref().take(head.bytes.saturating_add(1)),
            &mut file,
        )?;
        ensure!(
            bytes == head.bytes,
            "object body length changed or was truncated"
        );
        file.flush()?;
        file.seek(SeekFrom::Start(0))?;
        Ok(file)
    }
    /// Streams a seekable temporary file, signs the real SHA256 and conditionally creates only.
    pub fn put(&self, bucket: &str, key: &str, mut file: File) -> Result<u64> {
        validate_key(key, false)?;
        file.seek(SeekFrom::Start(0))?;
        let size = file.metadata()?.len();
        ensure!(
            size <= self.max_bytes && size <= 5 * 1024 * 1024 * 1024,
            "object exceeds single PUT limit"
        );
        let mut digest = Sha256::new();
        let mut buf = [0u8; 65536];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            digest.update(&buf[..n]);
        }
        file.seek(SeekFrom::Start(0))?;
        checked(
            self.request(
                Method::PUT,
                bucket,
                key,
                &[],
                &hex(&digest.finalize()),
                &[("if-none-match", "*".into())],
            )?
            .header("content-length", size)
            .body(file)
            .send()?,
        )?;
        Ok(size)
    }
    pub fn list(&self, bucket: &str, prefix: &str, max_entries: usize) -> Result<Vec<Object>> {
        validate_key(prefix, true)?;
        let mut objects = Vec::new();
        let mut tokens = std::collections::BTreeSet::new();
        let mut token = String::new();
        loop {
            let mut query = vec![("list-type", "2"), ("prefix", prefix), ("max-keys", "1000")];
            if !token.is_empty() {
                query.push(("continuation-token", &token));
            }
            let response = checked(
                self.request(Method::GET, bucket, "", &query, &hash(b""), &[])?
                    .send()?,
            )?;
            let mut xml = String::new();
            response
                .take(4 * 1024 * 1024 + 1)
                .read_to_string(&mut xml)?;
            ensure!(
                xml.len() <= 4 * 1024 * 1024
                    && !xml.contains("<!DOCTYPE")
                    && !xml.contains("<!ENTITY"),
                "invalid or oversized LIST XML"
            );
            let page: ListPage = quick_xml::de::from_str(&xml)?;
            for object in page.objects {
                validate_key(&object.key, false)?;
                ensure!(object.key.starts_with(prefix), "LIST escaped prefix");
                objects.push(object);
                ensure!(objects.len() <= max_entries, "LIST entry limit exceeded");
            }
            if !page.truncated {
                return Ok(objects);
            }
            token = page
                .next
                .context("truncated LIST lacks continuation token")?;
            ensure!(
                !token.is_empty()
                    && token.len() <= 8192
                    && tokens.insert(token.clone())
                    && tokens.len() <= max_entries.saturating_add(1),
                "invalid or repeated LIST token"
            );
        }
    }
}
fn checked(response: Response) -> Result<Response> {
    if !response.status().is_success() {
        bail!("S3 request failed with HTTP {}", response.status());
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    #[test]
    fn actual_http_rejects_oversize_truncation_redirect_and_bad_list() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || {
            let responses=[
                "HTTP/1.1 200 OK\r\nContent-Length: 2048\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n".to_owned(),
                "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n".to_owned(),
                "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhi".to_owned(),
                format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{address}/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                {
                    let xml="<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>outside</Key><Size>3</Size></Contents></ListBucketResult>";
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",xml.len())
                },
            ];
            for response in responses {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut end = Vec::new();
                while !end.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    socket.read_exact(&mut byte).unwrap();
                    end.push(byte[0]);
                    assert!(end.len() < 16384);
                }
                socket.write_all(response.as_bytes()).unwrap();
            }
        });
        let client = S3Client::new(
            &format!("http://{address}"),
            "us-east-1",
            Credentials {
                access_key: "testkey".into(),
                secret_key: "testsecret".into(),
                session_token: None,
            },
            true,
            1024,
        )?;
        assert!(client.download("bucket", "large").is_err());
        assert!(client.download("bucket", "truncated").is_err());
        assert!(client.head("bucket", "redirect").is_err());
        assert!(client.list("bucket", "dir/", 10).is_err());
        server.join().unwrap();
        Ok(())
    }
    #[test]
    fn actual_http_head_download_put_and_paginated_list() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || {
            for index in 0..5 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = Vec::new();
                let end = loop {
                    let mut byte = [0];
                    socket.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                    if request.ends_with(b"\r\n\r\n") {
                        break request.len();
                    }
                    assert!(request.len() < 16384);
                };
                let headers = String::from_utf8(request[..end].to_vec()).unwrap();
                let lines: Vec<_> = headers.lines().collect();
                let fields: BTreeMap<_, _> = lines
                    .iter()
                    .skip(1)
                    .filter_map(|line| line.split_once(':'))
                    .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
                    .collect();
                assert!(fields["authorization"].contains("Credential=testkey/"));
                assert!(fields["authorization"].contains("/us-east-1/s3/aws4_request"));
                match index {
                    0 => {
                        assert_eq!(lines[0], "HEAD /bucket/a%20b HTTP/1.1");
                        assert_eq!(fields["x-amz-content-sha256"], hash(b""));
                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n").unwrap();
                    }
                    1 => {
                        assert_eq!(lines[0], "GET /bucket/a%20b HTTP/1.1");
                        assert_eq!(fields["if-match"], "\"fixed\"");
                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello").unwrap();
                    }
                    2 => {
                        assert_eq!(lines[0], "PUT /bucket/new HTTP/1.1");
                        assert_eq!(fields["if-none-match"], "*");
                        let mut body = vec![0; fields["content-length"].parse::<usize>().unwrap()];
                        socket.read_exact(&mut body).unwrap();
                        assert_eq!(body, b"hello");
                        assert_eq!(fields["x-amz-content-sha256"], hash(&body));
                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    }
                    3 | 4 => {
                        let xml = if index == 3 {
                            assert_eq!(
                                lines[0],
                                "GET /bucket/?list-type=2&max-keys=1000&prefix=dir%2F HTTP/1.1"
                            );
                            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>true</IsTruncated><NextContinuationToken>next+&amp;=</NextContinuationToken><Contents><Key>dir/one&amp;two</Key><Size>1</Size></Contents></ListBucketResult>"
                        } else {
                            assert_eq!(
                                lines[0],
                                "GET /bucket/?continuation-token=next%2B%26%3D&list-type=2&max-keys=1000&prefix=dir%2F HTTP/1.1"
                            );
                            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>dir/three</Key><Size>3</Size></Contents></ListBucketResult>"
                        };
                        write!(socket,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",xml.len()).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
        });
        let client = S3Client::new(
            &format!("http://{address}"),
            "us-east-1",
            Credentials {
                access_key: "testkey".into(),
                secret_key: "testsecret".into(),
                session_token: None,
            },
            true,
            1024,
        )?;
        let file = client.download("bucket", "a b")?;
        assert_eq!(client.put("bucket", "new", file)?, 5);
        let list = client.list("bucket", "dir/", 10)?;
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].key, "dir/one&two");
        assert_eq!(list[1].bytes, 3);
        server.join().unwrap();
        Ok(())
    }
    #[test]
    fn aws_published_iam_sigv4_vector() {
        // AWS IAM ListUsers example, 2015-08-30: derived using the public example secret.
        let canonical = "GET\n/\nAction=ListUsers&Version=2010-05-08\ncontent-type:application/x-www-form-urlencoded; charset=utf-8\nhost:iam.amazonaws.com\nx-amz-date:20150830T123600Z\n\ncontent-type;host;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(
            hash(canonical.as_bytes()),
            "f536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59"
        );
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/iam/aws4_request\n{}",
            hash(canonical.as_bytes())
        );
        assert_eq!(
            signature(
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
                "20150830",
                "us-east-1",
                "iam",
                &to_sign
            ),
            "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
        );
    }
    #[test]
    fn rejects_paths_and_insecure_endpoints() {
        for key in ["../x", "a/../b", "/a", "a//b", "a\\b", "a/", "a\n"] {
            assert!(validate_key(key, false).is_err());
        }
        assert_eq!(encode("a/é +%", true), "a/%C3%A9%20%2B%25");
        for endpoint in [
            "http://example.com",
            "http://localhost:9000",
            "https://x/a",
            "https://user:pw@x",
            "https://x/?a",
        ] {
            assert!(
                S3Client::new(
                    endpoint,
                    "us-east-1",
                    Credentials {
                        access_key: "a".into(),
                        secret_key: "b".into(),
                        session_token: None
                    },
                    true,
                    1024
                )
                .is_err()
            );
        }
    }
}
