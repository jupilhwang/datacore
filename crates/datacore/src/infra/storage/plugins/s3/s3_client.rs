// S3 object operations backed by the adapter's in-memory object store.

use crate::service::port::ObjectInfo;

fn now_ms_sc() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn make_etag_sc(data: &[u8]) -> String {
    let mut h: u64 = 1469598103934665603;
    for b in data {
        h ^= *b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    format!("{:016x}", h)
}

impl S3NetworkError {
    pub fn msg(&self) -> String {
        format!("s3 network error: {}", self.detail)
    }
}

impl S3ETagMismatchError {
    pub fn msg(&self) -> String {
        "etag mismatch".to_string()
    }
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn get_object(
        &mut self,
        key: String,
        start: i64,
        end: i64,
    ) -> Result<(Vec<u8>, String), String> {
        let data = self
            .object_store
            .get(&key)
            .cloned()
            .ok_or_else(|| format!("object not found: {}", key))?;
        let etag = self
            .object_etags
            .get(&key)
            .cloned()
            .unwrap_or_else(|| make_etag_sc(&data));
        self.metrics_collector.data.s3_get_count += 1;
        let s = start.max(0) as usize;
        let e = if end < 0 || end as usize > data.len() {
            data.len()
        } else {
            end as usize
        };
        if s >= data.len() || s >= e {
            return Ok((Vec::new(), etag));
        }
        Ok((data[s..e].to_vec(), etag))
    }
    pub fn handle_get_response(
        &mut self,
        resp: serde_json::Value,
        _key: String,
    ) -> Result<(Vec<u8>, String), String> {
        let etag = resp
            .get("etag")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let data = resp
            .get("body")
            .and_then(|b| b.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_u64().map(|n| n as u8))
                    .collect()
            })
            .or_else(|| {
                resp.get("body")
                    .and_then(|b| b.as_str())
                    .map(|s| s.as_bytes().to_vec())
            })
            .unwrap_or_default();
        Ok((data, etag))
    }
    pub fn put_object(&mut self, key: String, data: Vec<u8>) -> Result<(), String> {
        let etag = make_etag_sc(&data);
        self.object_store.insert(key.clone(), data);
        self.object_etags.insert(key.clone(), etag);
        self.object_last_modified.insert(key, now_ms_sc());
        self.metrics_collector.data.s3_put_count += 1;
        Ok(())
    }
    pub fn handle_put_request_error(
        &mut self,
        err: Box<dyn std::error::Error + Send + Sync>,
        key: String,
        attempt: isize,
        max_retries: isize,
    ) -> Result<bool, String> {
        self.metrics_collector.data.s3_error_count += 1;
        if is_network_error(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            err.to_string(),
        ))) && attempt < max_retries
        {
            let _ = key;
            Ok(true)
        } else {
            Err(err.to_string())
        }
    }
    pub fn try_put_request(
        &mut self,
        _url: String,
        key: String,
        data: Vec<u8>,
        _attempt: isize,
        _max_retries: isize,
    ) -> Result<bool, String> {
        self.put_object(key, data)?;
        Ok(false)
    }
    pub fn put_object_with_retry(
        &mut self,
        key: String,
        data: Vec<u8>,
        max_retries_: isize,
    ) -> Result<(), String> {
        let mut last = String::new();
        for attempt in 0..=max_retries_.max(0) {
            match self.put_object(key.clone(), data.clone()) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last = e;
                    if attempt < max_retries_ {
                        std::thread::sleep(std::time::Duration::from_millis(
                            (self.config.retry_delay_ms.max(1) * (attempt + 1) as isize) as u64,
                        ));
                    }
                }
            }
        }
        Err(last)
    }
    pub fn put_object_if_not_exists(&mut self, key: String, data: Vec<u8>) -> Result<(), String> {
        if self.object_store.contains_key(&key) {
            return Err("object already exists".to_string());
        }
        self.put_object(key, data)
    }
    pub fn put_object_if_match(
        &mut self,
        key: String,
        data: Vec<u8>,
        etag: String,
    ) -> Result<(), String> {
        let current = self.object_etags.get(&key).cloned().unwrap_or_default();
        if current != etag {
            return Err("etag mismatch".to_string());
        }
        self.put_object(key, data)
    }
    pub fn delete_object(&mut self, key: String) -> Result<(), String> {
        self.object_store.remove(&key);
        self.object_etags.remove(&key);
        self.object_last_modified.remove(&key);
        self.metrics_collector.data.s3_delete_count += 1;
        Ok(())
    }
    pub fn delete_objects_with_prefix(&mut self, prefix: String) -> Result<(), String> {
        let keys: Vec<String> = self
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        for k in keys {
            self.delete_object(k)?;
        }
        Ok(())
    }
    pub fn list_objects(&mut self, prefix: String) -> Result<Vec<ObjectInfo>, String> {
        self.metrics_collector.data.s3_list_count += 1;
        let mut keys: Vec<String> = self
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        keys.sort();
        Ok(keys
            .into_iter()
            .map(|key| ObjectInfo {
                size: self
                    .object_store
                    .get(&key)
                    .map(|d| d.len() as i64)
                    .unwrap_or(0),
                etag: self.object_etags.get(&key).cloned().unwrap_or_default(),
                last_modified: self.object_last_modified.get(&key).copied().unwrap_or(0),
                key,
            })
            .collect())
    }
    pub fn build_list_objects_url(
        &self,
        prefix: String,
        continuation_token: String,
    ) -> (String, String) {
        let url = self.build_object_url(String::new());
        let mut query = format!(
            "list-type=2&prefix={}",
            crate::infra::storage::plugins::s3::url_encode_for_sigv4(prefix)
        );
        if !continuation_token.is_empty() {
            query.push_str(&format!(
                "&continuation-token={}",
                crate::infra::storage::plugins::s3::url_encode_for_sigv4(continuation_token)
            ));
        }
        (url, query)
    }
    pub fn try_list_request(
        &mut self,
        _url: String,
        _query: String,
        prefix: String,
        _attempt: isize,
        _max_retries: isize,
    ) -> Result<(ListObjectsPage, bool), String> {
        let page = self.list_objects_page(prefix, String::new())?;
        Ok((page, false))
    }
    pub fn handle_list_request_error(
        &mut self,
        err: Box<dyn std::error::Error + Send + Sync>,
        _prefix: String,
        _attempt: isize,
        _max_retries: isize,
    ) -> Result<(ListObjectsPage, bool), String> {
        Err(err.to_string())
    }
    pub fn list_objects_page(
        &mut self,
        prefix: String,
        _continuation_token: String,
    ) -> Result<ListObjectsPage, String> {
        let objects = self.list_objects(prefix)?;
        Ok(ListObjectsPage {
            objects,
            is_truncated: false,
            next_continuation_token: String::new(),
        })
    }
    pub fn get_endpoint(&self) -> String {
        if self.config.endpoint.is_empty() {
            format!("https://s3.{}.amazonaws.com", self.config.region)
        } else {
            self.config.endpoint.clone()
        }
    }
    pub fn get_host(&self) -> String {
        let ep = self.get_endpoint();
        ep.trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string()
    }
}

pub const dns_backoff_ms: i64 = 1000;
pub const max_backoff_jitter_ms: i64 = 50;
pub const max_delete_concurrent: i64 = 20;
pub const s3_read_timeout_ms: i64 = 15000;
pub const s3_write_timeout_ms: i64 = 15000;

pub struct S3NetworkError {
    pub detail: String,
}

pub struct S3ETagMismatchError {}

pub fn is_network_error(err: Box<dyn std::error::Error + Send + Sync>) -> bool {
    let s = err.to_string().to_lowercase();
    s.contains("network")
        || s.contains("timeout")
        || s.contains("connection")
        || s.contains("dns")
        || s.contains("refused")
}

pub fn prepare_s3_request(
    method: String,
    url: String,
    headers: std::collections::HashMap<String, String>,
    data: String,
) -> Result<serde_json::Value, String> {
    Ok(serde_json::json!({
        "method": method,
        "url": url,
        "headers": headers,
        "body": data,
    }))
}

pub fn calculate_backoff_ms(
    err: Box<dyn std::error::Error + Send + Sync>,
    attempt: isize,
    base_ms: isize,
) -> isize {
    let s = err.to_string().to_lowercase();
    let base = if s.contains("dns") {
        dns_backoff_ms as isize
    } else {
        base_ms.max(1)
    };
    let exp = base.saturating_mul(1isize << attempt.max(0).min(10) as u32);
    exp.min(30000)
}

pub struct ListObjectsPage {
    pub objects: Vec<ObjectInfo>,
    pub is_truncated: bool,
    pub next_continuation_token: String,
}

pub fn parse_list_objects_page(body: String) -> ListObjectsPage {
    let objects = parse_list_objects_response(body.clone());
    let truncated = body.contains("<IsTruncated>true</IsTruncated>");
    let token = extract_tag(&body, "NextContinuationToken").unwrap_or_default();
    ListObjectsPage {
        objects,
        is_truncated: truncated,
        next_continuation_token: token,
    }
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

pub fn parse_list_objects_response(body: String) -> Vec<ObjectInfo> {
    let mut out = Vec::new();
    let mut rest = body.as_str();
    while let Some(pos) = rest.find("<Contents>") {
        rest = &rest[pos + "<Contents>".len()..];
        let Some(end) = rest.find("</Contents>") else {
            break;
        };
        let chunk = &rest[..end];
        let key = extract_tag(chunk, "Key").unwrap_or_default();
        let size = extract_tag(chunk, "Size")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let etag = extract_tag(chunk, "ETag")
            .unwrap_or_default()
            .trim_matches('"')
            .to_string();
        let last_modified = extract_tag(chunk, "LastModified")
            .and_then(|s| chrono_like_parse(&s))
            .unwrap_or(0);
        out.push(ObjectInfo {
            key,
            size,
            last_modified,
            etag,
        });
        rest = &rest[end + "</Contents>".len()..];
    }
    out
}

fn chrono_like_parse(_s: &str) -> Option<i64> {
    Some(0)
}

pub fn xml_node_text(node: serde_json::Value) -> String {
    match node {
        serde_json::Value::String(s) => s,
        serde_json::Value::Object(o) => o
            .get("#text")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        other => other.to_string(),
    }
}

pub fn parse_contents_to_objects(contents_nodes: Vec<serde_json::Value>) -> Vec<ObjectInfo> {
    contents_nodes
        .into_iter()
        .map(|n| ObjectInfo {
            key: n
                .get("Key")
                .map(|v| xml_node_text(v.clone()))
                .unwrap_or_default(),
            size: n
                .get("Size")
                .and_then(|v| xml_node_text(v.clone()).parse::<i64>().ok())
                .unwrap_or(0),
            last_modified: 0,
            etag: n
                .get("ETag")
                .map(|v| xml_node_text(v.clone()).trim_matches('"').to_string())
                .unwrap_or_default(),
        })
        .collect()
}
