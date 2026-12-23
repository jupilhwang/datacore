// AWS SigV4 request signing helpers.

use sha2::{Digest, Sha256};

fn hmac_sha256_sig(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut k = if key.len() > 64 {
        Sha256::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    k.resize(64, 0);
    let mut ipad = vec![0x36u8; 64];
    let mut opad = vec![0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    ipad.extend_from_slice(data);
    let inner = Sha256::digest(&ipad);
    opad.extend_from_slice(&inner);
    Sha256::digest(&opad).to_vec()
}

fn sha256_hex_sig(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect()
}

fn now_components() -> (String, String) {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs / 86400;
    let (y, m, d) = civil_from_days(days);
    let date_day = format!("{:04}{:02}{:02}", y, m, d);
    let sec_of_day = secs.rem_euclid(86400);
    let amz_date = format!(
        "{}T{:02}{:02}{:02}Z",
        date_day,
        sec_of_day / 3600,
        (sec_of_day % 3600) / 60,
        sec_of_day % 60
    );
    (date_day, amz_date)
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn sign_request(
        &self,
        method: String,
        key: String,
        query: String,
        body: Vec<u8>,
    ) -> std::collections::HashMap<String, String> {
        let (date_day, amz_date) = now_components();
        let host = self.get_host();
        let region = self.config.region.clone();
        let service = "s3";
        let payload_hash = sha256_hex_sig(&body);
        let canonical_uri = format!(
            "/{}/{}",
            self.config.bucket_name,
            key.trim_start_matches('/')
        );
        let canonical_query = self.canonicalize_query(query);
        let mut headers = std::collections::HashMap::new();
        headers.insert("host".to_string(), host.clone());
        headers.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
        headers.insert("x-amz-date".to_string(), amz_date.clone());
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical_request = format!(
            "{}\n{}\n{}\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\n{}\n{}",
            method,
            canonical_uri,
            canonical_query,
            host,
            payload_hash,
            amz_date,
            signed_headers,
            payload_hash
        );
        let scope = format!("{}/{}/{}/aws4_request", date_day, region, service);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            scope,
            sha256_hex_sig(canonical_request.as_bytes())
        );
        let signing_key = self.get_cached_signing_key(date_day.clone());
        let signature: String = hmac_sha256_sig(&signing_key, string_to_sign.as_bytes())
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect();
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.config.access_key, scope, signed_headers, signature
        );
        let mut out = std::collections::HashMap::new();
        out.insert("Authorization".to_string(), auth);
        for (k, v) in headers {
            if k == "host" {
                out.insert("Host".to_string(), v);
            } else {
                out.insert(k, v);
            }
        }
        out
    }
    pub fn get_cached_signing_key(&self, date_day: String) -> Vec<u8> {
        if self.signing_key_cache.date_day == date_day && !self.signing_key_cache.key.is_empty() {
            return self.signing_key_cache.key.clone();
        }
        let mut k = hmac_sha256_sig(
            format!("AWS4{}", self.config.secret_key).as_bytes(),
            date_day.as_bytes(),
        );
        k = hmac_sha256_sig(&k, self.config.region.as_bytes());
        k = hmac_sha256_sig(&k, b"s3");
        hmac_sha256_sig(&k, b"aws4_request")
    }
    pub fn canonicalize_query(&self, query: String) -> String {
        if query.is_empty() {
            return String::new();
        }
        let mut pairs: Vec<(String, String)> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (
                    url_encode_for_sigv4(url_decode(k.to_string())),
                    url_encode_for_sigv4(url_decode(v.to_string())),
                )
            })
            .collect();
        pairs.sort();
        pairs
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&")
    }
}

pub const hmac_block_size: i64 = 64;

#[derive(Clone, Debug)]
pub struct CachedSigningKey {
    pub key: Vec<u8>,
    pub date_day: String,
}

pub fn url_decode(s: String) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn hex_digit_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

pub fn is_hex_char(c: u8) -> bool {
    hex_digit_value(c).is_some()
}

pub fn hex_to_u8(s: String) -> u8 {
    let b = s.as_bytes();
    let hi = b.first().and_then(|c| hex_digit_value(*c)).unwrap_or(0);
    let lo = b.get(1).and_then(|c| hex_digit_value(*c)).unwrap_or(0);
    (hi << 4) | lo
}

pub fn u8_to_hex(c: u8) -> String {
    format!("{:02x}", c)
}

pub fn url_encode_for_sigv4(s: String) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' || b == b'~' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}
