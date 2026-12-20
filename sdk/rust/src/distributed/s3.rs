use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{collections::BTreeMap, env, fmt::Write, io::Read};
use ureq::{
    http::{Request, Response},
    tls::{TlsConfig, TlsProvider},
    Agent, Body,
};

// Hash the wire bytes while streaming the bounded, decoded page into a second digest.
struct DigestReader<R>(R, Sha256);
impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.update(&buf[..n]);
        Ok(n)
    }
}

fn mac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut h = Hmac::<Sha256>::new_from_slice(key).unwrap();
    h.update(data);
    h.finalize().into_bytes().to_vec()
}
fn quote(path: &str, slash: bool) -> String {
    let mut dst = String::with_capacity(path.len());
    for c in path.bytes() {
        if c.is_ascii_alphanumeric() || b"-_.~".contains(&c) || (c == b'/' && slash) {
            dst.push(c as char)
        } else {
            write!(dst, "%{c:02X}").unwrap();
        }
    }
    dst
}
#[cfg(feature = "aws-config")]
mod credentials;
pub(super) struct Sink {
    #[cfg(feature = "aws-config")]
    credentials: credentials::Cache,
    pub bucket: String,
    pub prefix: String,
    root: String,
    host: String,
    region: String,
    agent: Agent,
}
impl Sink {
    pub fn open(v: &Value) -> Result<Self> {
        Self::open_with(v, "tammar/archive/v1/")
    }
    pub fn open_with(v: &Value, default_prefix: &str) -> Result<Self> {
        let bucket = text(&v["bucket"])?.to_string();
        let region = v["region"]
            .as_str()
            .map(String::from)
            .or_else(|| {
                env::var("AWS_REGION")
                    .or_else(|_| env::var("AWS_DEFAULT_REGION"))
                    .ok()
            })
            .unwrap_or_else(|| "us-east-1".into());
        if !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || bucket.is_empty()
            || bucket == "."
            || bucket == ".."
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
        {
            return Err("Invalid bucket or region".into());
        }
        let mut prefix = v["prefix"].as_str().unwrap_or(default_prefix).to_string();
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/')
        }
        if prefix.len() + 142 > 1024 || prefix.split('/').any(|x| matches!(x, "." | "..")) {
            return Err("Invalid archive prefix".into());
        }
        let endpoint = v["endpoint"].as_str().map(String::from).unwrap_or_else(|| {
            format!(
                "https://s3.{region}.amazonaws.com{}",
                if region.starts_with("cn-") { ".cn" } else { "" }
            )
        });
        let mut url = url::Url::parse(&endpoint)?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
            || !(url.scheme() == "https"
                || url.scheme() == "http"
                    && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
        {
            return Err("Expected HTTPS S3 endpoint".into());
        }
        if v["forcePathStyle"] == true || bucket.contains('.') || v.get("endpoint").is_some() {
            url.path_segments_mut()
                .map_err(|_| INVALID)?
                .pop_if_empty()
                .push(&bucket);
        } else {
            url.set_host(Some(&format!(
                "{bucket}.{}",
                url.host_str().ok_or(INVALID)?
            )))?;
        }
        let host = url[url::Position::BeforeHost..url::Position::AfterPort].to_string();
        let root = url.as_str().trim_end_matches('/').to_owned();
        let agent = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(30)))
            .tls_config(
                TlsConfig::builder()
                    .provider(TlsProvider::NativeTls)
                    .build(),
            )
            .build()
            .into();
        Ok(Self {
            bucket,
            prefix,
            root,
            host,
            region,
            agent,
            #[cfg(feature = "aws-config")]
            credentials: credentials::Cache::default(),
        })
    }
    fn request(
        &self,
        method: &str,
        key: &str,
        version: Option<&str>,
        body: &[u8],
        extra: &[(&str, &str)],
    ) -> Result<Response<Body>> {
        let query = version
            .map(|id| format!("versionId={}", quote(id, false)))
            .unwrap_or_default();
        self.send(method, key, &query, body, extra, None)
    }
    // The query must already be canonical: sorted and encoded. None keeps the 30 s default.
    fn send(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: &[u8],
        extra: &[(&str, &str)],
        timeout: Option<Duration>,
    ) -> Result<Response<Body>> {
        #[cfg(feature = "aws-config")]
        let creds = self.credentials.get(&self.region)?;
        #[cfg(feature = "aws-config")]
        let (access, secret, session) = (
            creds.access_key_id(),
            creds.secret_access_key(),
            creds.session_token(),
        );
        #[cfg(not(feature = "aws-config"))]
        let (access, secret, session) = (
            env::var("AWS_ACCESS_KEY_ID")?,
            env::var("AWS_SECRET_ACCESS_KEY")?,
            env::var("AWS_SESSION_TOKEN").ok(),
        );
        if access.is_empty() || secret.is_empty() {
            return Err("Empty AWS credentials".into());
        }
        let date = time::OffsetDateTime::now_utc().format(time::macros::format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))?;
        let day = &date[..8];
        let mut endpoint = if key.is_empty() {
            self.root.clone()
        } else {
            format!("{}/{}", self.root, quote(key, true))
        };
        let path = url::Url::parse(&endpoint)?.path().to_owned();
        if !query.is_empty() {
            endpoint.push('?');
            endpoint.push_str(query);
        }
        // Archive writes already computed this digest from the exact gzip bytes
        // before staging. Other requests still hash their own payload.
        let sha = if let Some((_, checksum)) = extra
            .iter()
            .find(|(name, _)| *name == "x-amz-checksum-sha256")
        {
            let bytes: [u8; 32] = STANDARD.decode(checksum)?.try_into().map_err(|_| INVALID)?;
            format!("{:x}", sha2::digest::Output::<Sha256>::from(bytes))
        } else {
            format!("{:x}", Sha256::digest(body))
        };
        let mut headers = BTreeMap::from([
            ("host", self.host.as_str()),
            ("x-amz-content-sha256", &sha),
            ("x-amz-date", &date),
        ]);
        #[cfg(not(feature = "aws-config"))]
        let session = session.as_deref();
        if let Some(token) = session {
            headers.insert("x-amz-security-token", token);
        }
        headers.extend(extra.iter().copied());
        let names = headers.keys().copied().collect::<Vec<_>>().join(";");
        let mut values = String::new();
        let mut request = Request::builder().method(method).uri(endpoint);
        for (k, v) in headers {
            request = request.header(k, v);
            writeln!(values, "{k}:{v}").unwrap();
        }
        let canonical = format!("{method}\n{path}\n{query}\n{values}\n{names}\n{sha}");
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let sign = format!(
            "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
            Sha256::digest(canonical)
        );
        let mut seed = format!("AWS4{secret}").into_bytes();
        for part in scope.split('/') {
            seed = mac(&seed, part.as_bytes())
        }
        let mut sig = String::with_capacity(64);
        for b in mac(&seed, sign.as_bytes()) {
            write!(sig, "{b:02x}").unwrap();
        }
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={names}, Signature={sig}"
        );
        let mut req = request.header("authorization", auth).body(body)?;
        if timeout.is_some() {
            req = self
                .agent
                .configure_request(req)
                .timeout_global(timeout)
                .build();
        }
        Ok(self.agent.run(req)?)
    }
    fn check<'a>(&self, v: &'a Value) -> Result<&'a str> {
        let key = text(&v["key"])?;
        let path = key
            .strip_prefix(&self.prefix)
            .ok_or("Wrong archive prefix")?;
        let mut it = path.split('/');
        let digest = |s: &str| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit());
        if v["bucket"] != self.bucket
            || !matches!(it.next(), Some("group" | "dlq" | "bundle"))
            || !it.next().is_some_and(digest)
            || !it
                .next()
                .and_then(|s| s.strip_suffix(".tma.gz"))
                .is_some_and(digest)
            || it.next().is_some()
        {
            return Err("Invalid archive identity".into());
        }
        Ok(key)
    }
    pub fn put(&self, checkpoint: &Value, data: &[u8]) -> Result<()> {
        let response = self.request(
            "PUT",
            self.check(checkpoint)?,
            None,
            data,
            &[
                ("if-none-match", "*"),
                ("content-encoding", "gzip"),
                ("content-type", "application/octet-stream"),
                (
                    "x-amz-checksum-sha256",
                    text(&checkpoint["checksumSHA256"])?,
                ),
                (
                    "x-amz-meta-tammar-data-sha256",
                    text(&checkpoint["sourceChecksumSHA256"])?,
                ),
            ],
        )?;
        if !response.status().is_success() && response.status().as_u16() != 412 {
            return Err(format!("S3 upload failed ({})", response.status()).into());
        }
        Ok(())
    }
    pub fn head(&self, v: &Value) -> Result<Option<Value>> {
        let key = self.check(v)?;
        let version = v["versionId"].as_str();
        let reply = self.request(
            "HEAD",
            key,
            version,
            &[],
            &[("x-amz-checksum-mode", "ENABLED")],
        )?;
        if reply.status().as_u16() == 404 {
            return Ok(None);
        }
        if !reply.status().is_success() {
            return Err(format!("S3 HEAD failed ({})", reply.status()).into());
        }
        let header = |k: &str| reply.headers().get(k).and_then(|v| v.to_str().ok());
        let etag = header("etag").ok_or("Missing S3 ETag")?;
        let size = header("content-length").ok_or(INVALID)?.parse::<usize>()?;
        let expected = text(&v["checksumSHA256"])?;
        let stored = header("x-amz-checksum-sha256");
        let mut checksum = stored.unwrap_or(expected).to_owned();
        let original = size == index(&v["length"])? && expected == checksum;
        if size == 0 || size > 128 << 20 || STANDARD.decode(&checksum)?.len() != 32 {
            return Err("Invalid S3 object metadata".into());
        }
        if stored.is_none() || !original {
            let mut source = None;
            if !original
                || (stored.is_none()
                    && v["sourceChecksumSHA256"].is_string()
                    && header("x-amz-meta-tammar-data-sha256").is_some())
            {
                let digest = text(&v["sourceChecksumSHA256"])?;
                let limit = index(&v["sourceLength"])?;
                if !(1..=1 << 30).contains(&limit)
                    || size > 2 * limit + 64
                    || header("x-amz-meta-tammar-data-sha256") != Some(digest)
                {
                    return Err("Archive object conflicts with checkpoint".into());
                }
                source = Some((digest, limit));
            }
            let mut get = self.request(
                "GET",
                key,
                header("x-amz-version-id").or(version),
                &[],
                &[("if-match", etag)],
            )?;
            if !get.status().is_success() {
                return Err("Cannot verify S3 contents".into());
            }
            let mut wire = DigestReader(
                get.body_mut().as_reader().take(size as u64 + 1),
                Sha256::new(),
            );
            if let Some((digest, limit)) = source {
                // Different gzip encoders may produce the same uncompressed archive.
                let mut raw = Sha256::new();
                let mut decoder =
                    flate2::read::MultiGzDecoder::new(&mut wire).take(limit as u64 + 1);
                let n = std::io::copy(&mut decoder, &mut raw)?;
                if n != limit as u64 || STANDARD.encode(raw.finalize()) != digest {
                    return Err("Archive content mismatch".into());
                }
            } else {
                std::io::copy(&mut wire, &mut std::io::sink())?;
            }
            let actual = STANDARD.encode(wire.1.finalize());
            if wire.0.limit() != 1 {
                return Err("S3 response length mismatch".into());
            }
            if actual != checksum {
                if stored.is_some() || source.is_none() {
                    return Err("S3 checksum mismatch".into());
                }
                // Some compatible stores omit the wire checksum. The verified source still binds this object.
                checksum = actual;
            }
        }
        let modified = httpdate::parse_http_date(header("last-modified").ok_or(INVALID)?)?
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as u64;
        let mut receipt = json!({"key":key,"bucket":self.bucket,"checksumSHA256":checksum,"length":size,"etag":etag,"lastModified":modified});
        if let Some(ver) = header("x-amz-version-id") {
            receipt["versionId"] = json!(ver);
        }
        Ok(Some(receipt))
    }
    // GetObject pinned to the receipt's version, or to its ETag when unversioned.
    pub fn read_page(&self, receipt: &Value) -> Result<Option<Vec<u8>>> {
        let key = self.check(receipt)?;
        let version = receipt["versionId"].as_str();
        let mut extra = vec![("x-amz-checksum-mode", "ENABLED")];
        if version.is_none() {
            extra.push(("if-match", text(&receipt["etag"])?));
        }
        let query = version.map_or(String::new(), |id| {
            format!("versionId={}", quote(id, false))
        });
        let mut reply = self.send("GET", key, &query, &[], &extra, LONG)?;
        if matches!(reply.status().as_u16(), 404 | 412) {
            return Ok(None);
        }
        if !reply.status().is_success() {
            return Err(format!("S3 GET failed ({})", reply.status()).into());
        }
        let length = index(&receipt["length"])?;
        let mut data = Vec::with_capacity(length);
        reply
            .body_mut()
            .as_reader()
            .take(length as u64 + 1)
            .read_to_end(&mut data)?;
        if data.len() != length
            || STANDARD.encode(Sha256::digest(&data)) != text(&receipt["checksumSHA256"])?
        {
            return Err("Archive page changed".into());
        }
        Ok(Some(data))
    }
    pub fn delete(&self, receipt: &Value) -> Result<()> {
        let pending = receipt.get("uncommitted");
        let target = pending.unwrap_or(receipt);
        if let Some(v) = self.head(target)? {
            if pending.is_none()
                && (target["etag"] != v["etag"]
                    || target["lastModified"] != v["lastModified"]
                    || target["versionId"] != v["versionId"]
                    || lane(&target["expiresAt"])? > now())
            {
                return Err("Stale S3 receipt".into());
            }
            let result = self.request(
                "DELETE",
                self.check(&v)?,
                v["versionId"].as_str(),
                &[],
                &[("if-match", text(&v["etag"])?)],
            )?;
            if !result.status().is_success() && result.status().as_u16() != 404 {
                return Err("S3 deletion failed".into());
            }
        }
        Ok(())
    }
}

/// Persistence objects under their own prefix, tammar/persist/v1/ by default.
pub(super) struct Store(Sink);
const LONG: Option<Duration> = Some(Duration::from_secs(60));
const OBJECT_LIMIT: u64 = 1 << 30;
impl Store {
    pub fn open(v: &Value) -> Result<Self> {
        Ok(Self(Sink::open_with(v, "tammar/persist/v1/")?))
    }
    fn status(r: &Response<Body>, what: &str) -> Result<()> {
        if r.status().is_success() {
            return Ok(());
        }
        Err(format!("S3 {what} failed ({})", r.status()).into())
    }
    fn send(
        &self,
        method: &str,
        key: &str,
        body: &[u8],
        extra: &[(&str, &str)],
    ) -> Result<Response<Body>> {
        let timeout = if method == "DELETE" { None } else { LONG };
        let key = format!("{}{key}", self.0.prefix);
        self.0.send(method, &key, "", body, extra, timeout)
    }
}
// XML text: the five named entities and numeric references.
fn unescape(s: &str) -> Result<String> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let (name, tail) = rest[i + 1..].split_once(';').ok_or(INVALID)?;
        let c = match name {
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            "amp" => '&',
            _ => {
                let n = match name.strip_prefix("#x").or_else(|| name.strip_prefix("#X")) {
                    Some(hex) => u32::from_str_radix(hex, 16)?,
                    None => name.strip_prefix('#').ok_or(INVALID)?.parse()?,
                };
                char::from_u32(n).ok_or(INVALID)?
            }
        };
        out.push(c);
        rest = tail;
    }
    out.push_str(rest);
    Ok(out)
}
fn tags<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    xml.split(open.as_str())
        .skip(1)
        .filter_map(|s| s.split_once(close.as_str()).map(|p| p.0))
        .collect()
}

// XML normalizes line endings. Always preserve the exact UTF-8 object key,
// falling back to individual DELETEs if a key cannot be represented in XML.
fn delete_document(prefix: &str, keys: &[String]) -> Option<String> {
    let mut xml = String::from("<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    for key in keys {
        xml.push_str("<Object><Key>");
        for c in prefix.chars().chain(key.chars()) {
            match c {
                '&' => xml.push_str("&amp;"),
                '<' => xml.push_str("&lt;"),
                '>' => xml.push_str("&gt;"),
                '\r' => xml.push_str("&#13;"),
                '\n' => xml.push_str("&#10;"),
                '\t' => xml.push_str("&#9;"),
                '\u{0}'..='\u{1f}' | '\u{fffe}' | '\u{ffff}' => return None,
                _ => xml.push(c),
            }
        }
        xml.push_str("</Key></Object>");
    }
    xml.push_str("<Quiet>true</Quiet></Delete>");
    Some(xml)
}

fn check_deletion(xml: &str) -> Result<()> {
    let document = roxmltree::Document::parse(xml)?;
    let root = document.root_element();
    if root.tag_name().name() != "DeleteResult"
        || root
            .children()
            .any(|n| n.is_element() && n.tag_name().name() != "Deleted")
    {
        return Err("Incomplete S3 persistence deletion".into());
    }
    Ok(())
}

impl PersistenceStore for Store {
    fn put(&self, key: &str, body: &[u8]) -> Result<()> {
        let r = self.send(
            "PUT",
            key,
            body,
            &[("content-type", "application/octet-stream")],
        )?;
        Self::status(&r, "PUT")
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut r = self.send("GET", key, &[], &[])?;
        if r.status().as_u16() == 404 {
            return Ok(None);
        }
        Self::status(&r, "GET")?;
        let mut data = Vec::new();
        r.body_mut()
            .as_reader()
            .take(OBJECT_LIMIT + 1)
            .read_to_end(&mut data)?;
        if data.len() as u64 > OBJECT_LIMIT {
            return Err(format!("Persistence object {key} exceeds 1 GiB").into());
        }
        Ok(Some(data))
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let full = format!("{}{prefix}", self.0.prefix);
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = String::new();
            if let Some(t) = &token {
                query = format!("continuation-token={}&", quote(t, false));
            }
            query.push_str(&format!("list-type=2&prefix={}", quote(&full, false)));
            let mut r = self.0.send("GET", "", &query, &[], &[], LONG)?;
            Self::status(&r, "LIST")?;
            let xml = r.body_mut().read_to_string()?;
            for k in tags(&xml, "Key") {
                let k = unescape(k)?;
                keys.push(k.strip_prefix(&self.0.prefix).ok_or(INVALID)?.to_string());
            }
            if tags(&xml, "IsTruncated").first() != Some(&"true") {
                break;
            }
            let next = tags(&xml, "NextContinuationToken")
                .first()
                .map(|t| unescape(t))
                .transpose()?;
            if next.is_none() || next == token {
                return Err("S3 listing did not advance".into());
            }
            token = next;
        }
        keys.sort_unstable();
        Ok(keys)
    }
    fn delete(&self, key: &str) -> Result<()> {
        let r = self.send("DELETE", key, &[], &[])?;
        if r.status().as_u16() == 404 {
            return Ok(());
        }
        Self::status(&r, "DELETE")
    }
    fn delete_many(&self, mut keys: &[String]) -> Result<()> {
        while keys.len() > 1 {
            let (chunk, rest) = keys.split_at(keys.len().min(1000));
            let Some(body) = delete_document(&self.0.prefix, chunk) else {
                break;
            };
            // S3 requires the Content-MD5 transport checksum for DeleteObjects.
            let checksum = STANDARD.encode(md5::Md5::digest(body.as_bytes()));
            let mut r = self.0.send(
                "POST",
                "",
                "delete=",
                body.as_bytes(),
                &[
                    ("content-md5", &checksum),
                    ("content-type", "application/xml"),
                ],
                None,
            )?;
            if matches!(r.status().as_u16(), 405 | 501) {
                break;
            }
            Self::status(&r, "DeleteObjects")?;
            check_deletion(&r.body_mut().read_to_string()?)?;
            keys = rest;
        }
        super::persist::delete_individually(self, keys)
    }
}

#[test]
fn bulk_deletion_preserves_keys_and_reports_partial_errors() {
    let key = "a&b\r\n<파일>\t".to_owned();
    let xml = delete_document("p&/", std::slice::from_ref(&key)).unwrap();
    let doc = roxmltree::Document::parse(&xml).unwrap();
    let entry = doc
        .descendants()
        .find(|n| n.tag_name().name() == "Key")
        .unwrap();
    assert_eq!(entry.text().unwrap(), format!("p&/{key}"));
    assert!(delete_document("", &["a\0b".into()]).is_none());
    check_deletion("<DeleteResult xmlns='http://s3.amazonaws.com/doc/2006-03-01/'/>").unwrap();
    check_deletion("<DeleteResult><Deleted><Key>k</Key></Deleted></DeleteResult>").unwrap();
    for reply in [
        "",
        "<DeleteResult>",
        "<Error/>",
        "<DeleteResult><Deleted/><Error><Code>Denied</Code></Error></DeleteResult>",
        "<d:DeleteResult xmlns:d='urn:test'><d:Error/></d:DeleteResult>",
    ] {
        assert!(check_deletion(reply).is_err());
    }
}
