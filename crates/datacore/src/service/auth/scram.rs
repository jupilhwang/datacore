// SCRAM-SHA-256 / SCRAM-SHA-512 authentication (RFC 5802 / 7677).

use sha2::{Digest, Sha256, Sha512};
use std::sync::atomic::{AtomicU64, Ordering};

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(1);

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn random_bytes(n: usize) -> Vec<u8> {
    let c = NONCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = nanos ^ c.wrapping_mul(0x9e3779b97f4a7c15);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(x as u8);
    }
    out
}

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    let mut i = 0;
    while i < data.len() {
        let b0 = data[i] as u32;
        let b1 = if i + 1 < data.len() {
            data[i + 1] as u32
        } else {
            0
        };
        let b2 = if i + 2 < data.len() {
            data[i + 2] as u32
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if i + 1 < data.len() {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if i + 2 < data.len() {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
        i += 3;
    }
    out
}

fn base64_decode(s: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let val = |c: u8| -> Result<u32, String> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid base64".to_string()),
        }
    };
    let mut i = 0;
    while i < bytes.len() {
        let a = val(bytes[i])?;
        let b = if i + 1 < bytes.len() {
            val(bytes[i + 1])?
        } else {
            0
        };
        let c = if i + 2 < bytes.len() && bytes[i + 2] != b'=' {
            val(bytes[i + 2])?
        } else {
            0
        };
        let d = if i + 3 < bytes.len() && bytes[i + 3] != b'=' {
            val(bytes[i + 3])?
        } else {
            0
        };
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push((n >> 16) as u8);
        let has_b = i + 1 < bytes.len() && bytes[i + 1] != b'=';
        let has_c = i + 2 < bytes.len() && bytes[i + 2] != b'=';
        let has_d = i + 3 < bytes.len() && bytes[i + 3] != b'=';
        if has_b && (has_c || has_d) {
            out.push((n >> 8) as u8);
        }
        if has_c && has_d {
            out.push(n as u8);
        }
        i += 4;
    }
    Ok(out)
}

fn unescape_scram(s: &str) -> String {
    s.replace("=2C", ",").replace("=3D", "=")
}

impl ScramSha256Authenticator {
    pub fn mechanism(&self) -> crate::domain::SaslMechanism {
        crate::domain::SaslMechanism::scram_sha_256
    }
    pub fn authenticate(
        &mut self,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String> {
        let msg = String::from_utf8_lossy(&auth_bytes).to_string();
        let Some(cf) = parse_client_first_message(msg) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid client-first-message".to_string(),
            ));
        };
        let creds = match self.user_store.get_scram_credentials(cf.username.clone()) {
            Ok(c) => c,
            Err(e) => {
                return Ok(crate::domain::auth_failure(
                    crate::domain::ErrorCode::sasl_authentication_failed,
                    e,
                ))
            }
        };
        self.username = cf.username;
        self.client_nonce = cf.nonce;
        self.server_nonce = generate_nonce();
        self.combined_nonce = format!("{}{}", self.client_nonce, self.server_nonce);
        self.salt = creds.salt;
        self.iterations = if creds.iterations > 0 {
            creds.iterations
        } else {
            default_iterations as isize
        };
        self.stored_key = creds.stored_key;
        self.server_key = creds.server_key;
        self.client_first_bare = cf.bare;
        let server_first = build_server_first_message(
            self.combined_nonce.clone(),
            self.salt.clone(),
            self.iterations,
        );
        self.server_first = server_first.clone();
        self.state = ScramState::server_first_sent;
        Ok(crate::domain::AuthResult {
            complete: false,
            challenge: server_first.into_bytes(),
            principal: None,
            error_code: crate::domain::ErrorCode::none,
            error_message: String::new(),
        })
    }
    pub fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        let msg = String::from_utf8_lossy(&response).to_string();
        let Some(cf) = parse_client_final_message(msg) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid client-final-message".to_string(),
            ));
        };
        if cf.nonce != self.combined_nonce {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "nonce mismatch".to_string(),
            ));
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, cf.without_proof
        );
        self.auth_message = auth_message.clone();
        let client_signature = hmac_sha256(self.stored_key.clone(), auth_message.into_bytes());
        let proof = match base64_decode(&cf.proof) {
            Ok(p) => p,
            Err(_) => {
                return Ok(crate::domain::auth_failure(
                    crate::domain::ErrorCode::sasl_authentication_failed,
                    "invalid proof".to_string(),
                ))
            }
        };
        let client_key = xor_bytes(proof, client_signature);
        let computed_stored = Sha256::digest(&client_key).to_vec();
        if constant_time_compare(computed_stored, self.stored_key.clone()) {
            self.state = ScramState::completed;
            Ok(crate::domain::auth_success(
                crate::domain::new_user_principal(self.username.clone()),
            ))
        } else {
            self.state = ScramState::failed;
            Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid proof".to_string(),
            ))
        }
    }
}

impl ScramSha512Authenticator {
    pub fn mechanism(&self) -> crate::domain::SaslMechanism {
        crate::domain::SaslMechanism::scram_sha_512
    }
    pub fn authenticate(
        &mut self,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String> {
        let msg = String::from_utf8_lossy(&auth_bytes).to_string();
        let Some(cf) = parse_client_first_message(msg) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid client-first-message".to_string(),
            ));
        };
        let creds = match self.user_store.get_scram_credentials(cf.username.clone()) {
            Ok(c) => c,
            Err(e) => {
                return Ok(crate::domain::auth_failure(
                    crate::domain::ErrorCode::sasl_authentication_failed,
                    e,
                ))
            }
        };
        self.username = cf.username;
        self.client_nonce = cf.nonce;
        self.server_nonce = generate_nonce();
        self.combined_nonce = format!("{}{}", self.client_nonce, self.server_nonce);
        self.salt = creds.salt;
        self.iterations = if creds.iterations > 0 {
            creds.iterations
        } else {
            default_iterations as isize
        };
        self.stored_key = creds.stored_key;
        self.server_key = creds.server_key;
        self.client_first_bare = cf.bare;
        let server_first = build_server_first_message(
            self.combined_nonce.clone(),
            self.salt.clone(),
            self.iterations,
        );
        self.server_first = server_first.clone();
        self.state = ScramState::server_first_sent;
        Ok(crate::domain::AuthResult {
            complete: false,
            challenge: server_first.into_bytes(),
            principal: None,
            error_code: crate::domain::ErrorCode::none,
            error_message: String::new(),
        })
    }
    pub fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        let msg = String::from_utf8_lossy(&response).to_string();
        let Some(cf) = parse_client_final_message(msg) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid client-final-message".to_string(),
            ));
        };
        if cf.nonce != self.combined_nonce {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "nonce mismatch".to_string(),
            ));
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, cf.without_proof
        );
        self.auth_message = auth_message.clone();
        let client_signature = hmac_sha512(self.stored_key.clone(), auth_message.into_bytes());
        let proof = match base64_decode(&cf.proof) {
            Ok(p) => p,
            Err(_) => {
                return Ok(crate::domain::auth_failure(
                    crate::domain::ErrorCode::sasl_authentication_failed,
                    "invalid proof".to_string(),
                ))
            }
        };
        let client_key = xor_bytes(proof, client_signature);
        let computed_stored = Sha512::digest(&client_key).to_vec();
        if constant_time_compare(computed_stored, self.stored_key.clone()) {
            self.state = ScramState::completed;
            Ok(crate::domain::auth_success(
                crate::domain::new_user_principal(self.username.clone()),
            ))
        } else {
            self.state = ScramState::failed;
            Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "invalid proof".to_string(),
            ))
        }
    }
}

pub const default_iterations: i64 = 4096;
pub const nonce_length: i64 = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScramState {
    initial,
    client_first_sent,
    server_first_sent,
    completed,
    failed,
}

pub struct ScramSha256Authenticator {
    pub user_store: Box<dyn crate::service::port::UserStore>,
    pub state: ScramState,
    pub username: String,
    pub client_nonce: String,
    pub server_nonce: String,
    pub combined_nonce: String,
    pub salt: Vec<u8>,
    pub iterations: isize,
    pub auth_message: String,
    pub salted_password: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
    pub client_first_bare: String,
    pub server_first: String,
}

pub fn new_scram_sha256_authenticator(
    user_store: Box<dyn crate::service::port::UserStore>,
) -> Box<ScramSha256Authenticator> {
    Box::new(ScramSha256Authenticator {
        user_store,
        state: ScramState::initial,
        username: String::new(),
        client_nonce: String::new(),
        server_nonce: String::new(),
        combined_nonce: String::new(),
        salt: Vec::new(),
        iterations: default_iterations as isize,
        auth_message: String::new(),
        salted_password: Vec::new(),
        stored_key: Vec::new(),
        server_key: Vec::new(),
        client_first_bare: String::new(),
        server_first: String::new(),
    })
}

pub struct ClientFirstMessage {
    pub gs2_header: String,
    pub username: String,
    pub nonce: String,
    pub bare: String,
}

pub fn parse_client_first_message(msg: String) -> Option<ClientFirstMessage> {
    let idx = msg.find("n=")?;
    let gs2_header = msg[..idx].to_string();
    let bare = msg[idx..].to_string();
    let mut username = String::new();
    let mut nonce = String::new();
    for part in bare.split(',') {
        if let Some(v) = part.strip_prefix("n=") {
            username = unescape_scram(v);
        } else if let Some(v) = part.strip_prefix("r=") {
            nonce = v.to_string();
        }
    }
    if username.is_empty() || nonce.is_empty() {
        return None;
    }
    Some(ClientFirstMessage {
        gs2_header,
        username,
        nonce,
        bare,
    })
}

pub struct ClientFinalMessage {
    pub channel_binding: String,
    pub nonce: String,
    pub proof: String,
    pub without_proof: String,
}

pub fn parse_client_final_message(msg: String) -> Option<ClientFinalMessage> {
    let proof_idx = msg.rfind(",p=")?;
    let without_proof = msg[..proof_idx].to_string();
    let proof = msg[proof_idx + 3..].to_string();
    let mut channel_binding = String::new();
    let mut nonce = String::new();
    for part in without_proof.split(',') {
        if let Some(v) = part.strip_prefix("c=") {
            channel_binding = v.to_string();
        } else if let Some(v) = part.strip_prefix("r=") {
            nonce = v.to_string();
        }
    }
    if nonce.is_empty() || proof.is_empty() {
        return None;
    }
    Some(ClientFinalMessage {
        channel_binding,
        nonce,
        proof,
        without_proof,
    })
}

pub fn build_server_first_message(
    combined_nonce: String,
    salt: Vec<u8>,
    iterations: isize,
) -> String {
    format!(
        "r={},s={},i={}",
        combined_nonce,
        base64_encode(&salt),
        iterations
    )
}

pub fn generate_nonce() -> String {
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let bytes = random_bytes(nonce_length as usize);
    bytes
        .iter()
        .map(|b| CHARS[(*b as usize) % CHARS.len()] as char)
        .collect()
}

pub fn generate_salt() -> Vec<u8> {
    random_bytes(16)
}

pub fn generate_user_salt(username: String) -> Vec<u8> {
    let digest = Sha256::digest(username.as_bytes());
    digest[..16].to_vec()
}

pub fn pbkdf2_sha256(password: Vec<u8>, salt: Vec<u8>, iterations: isize) -> Vec<u8> {
    let mut block = salt;
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(password.clone(), block);
    let mut result = u.clone();
    for _ in 1..iterations.max(1) {
        u = hmac_sha256(password.clone(), u);
        for (i, b) in u.iter().enumerate() {
            result[i] ^= *b;
        }
    }
    result
}

pub fn hmac_sha256(key: Vec<u8>, message: Vec<u8>) -> Vec<u8> {
    let mut k = if key.len() > 64 {
        Sha256::digest(&key).to_vec()
    } else {
        key
    };
    k.resize(64, 0);
    let mut ipad = vec![0x36u8; 64];
    let mut opad = vec![0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    ipad.extend_from_slice(&message);
    let inner = Sha256::digest(&ipad);
    opad.extend_from_slice(&inner);
    Sha256::digest(&opad).to_vec()
}

pub fn compute_stored_key(salted_password: Vec<u8>) -> Vec<u8> {
    let client_key = compute_client_key_from_salted(salted_password);
    Sha256::digest(&client_key).to_vec()
}

pub fn compute_server_key(salted_password: Vec<u8>) -> Vec<u8> {
    hmac_sha256(salted_password, b"Server Key".to_vec())
}

pub fn compute_client_key_from_salted(salted_password: Vec<u8>) -> Vec<u8> {
    hmac_sha256(salted_password, b"Client Key".to_vec())
}

pub fn xor_bytes(a: Vec<u8>, b: Vec<u8>) -> Vec<u8> {
    a.into_iter()
        .zip(b.into_iter())
        .map(|(x, y)| x ^ y)
        .collect()
}

pub fn constant_time_compare(a: Vec<u8>, b: Vec<u8>) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.into_iter().zip(b.into_iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub struct ScramSha512Authenticator {
    pub user_store: Box<dyn crate::service::port::UserStore>,
    pub state: ScramState,
    pub username: String,
    pub client_nonce: String,
    pub server_nonce: String,
    pub combined_nonce: String,
    pub salt: Vec<u8>,
    pub iterations: isize,
    pub auth_message: String,
    pub salted_password: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
    pub client_first_bare: String,
    pub server_first: String,
}

pub fn new_scram_sha512_authenticator(
    user_store: Box<dyn crate::service::port::UserStore>,
) -> Box<ScramSha512Authenticator> {
    Box::new(ScramSha512Authenticator {
        user_store,
        state: ScramState::initial,
        username: String::new(),
        client_nonce: String::new(),
        server_nonce: String::new(),
        combined_nonce: String::new(),
        salt: Vec::new(),
        iterations: default_iterations as isize,
        auth_message: String::new(),
        salted_password: Vec::new(),
        stored_key: Vec::new(),
        server_key: Vec::new(),
        client_first_bare: String::new(),
        server_first: String::new(),
    })
}

pub fn hmac_sha512(key: Vec<u8>, message: Vec<u8>) -> Vec<u8> {
    let mut k = if key.len() > 128 {
        Sha512::digest(&key).to_vec()
    } else {
        key
    };
    k.resize(128, 0);
    let mut ipad = vec![0x36u8; 128];
    let mut opad = vec![0x5cu8; 128];
    for i in 0..128 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    ipad.extend_from_slice(&message);
    let inner = Sha512::digest(&ipad);
    opad.extend_from_slice(&inner);
    Sha512::digest(&opad).to_vec()
}

pub fn pbkdf2_sha512(password: Vec<u8>, salt: Vec<u8>, iterations: isize) -> Vec<u8> {
    let mut block = salt;
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha512(password.clone(), block);
    let mut result = u.clone();
    for _ in 1..iterations.max(1) {
        u = hmac_sha512(password.clone(), u);
        for (i, b) in u.iter().enumerate() {
            result[i] ^= *b;
        }
    }
    result
}

pub fn compute_stored_key_sha512(salted_password: Vec<u8>) -> Vec<u8> {
    let client_key = compute_client_key_from_salted_sha512(salted_password);
    Sha512::digest(&client_key).to_vec()
}

pub fn compute_server_key_sha512(salted_password: Vec<u8>) -> Vec<u8> {
    hmac_sha512(salted_password, b"Server Key".to_vec())
}

pub fn compute_client_key_from_salted_sha512(salted_password: Vec<u8>) -> Vec<u8> {
    hmac_sha512(salted_password, b"Client Key".to_vec())
}

pub fn register_scram_sha256_credentials(
    mut store: Box<dyn crate::service::port::UserStore>,
    username: String,
    password: String,
) -> Result<(), String> {
    let salt = generate_user_salt(username.clone());
    let iterations = default_iterations as isize;
    let salted = pbkdf2_sha256(password.into_bytes(), salt.clone(), iterations);
    let stored_key = compute_stored_key(salted.clone());
    let server_key = compute_server_key(salted);
    store.store_scram_credentials(
        username.clone(),
        crate::domain::ScramCredentials {
            username,
            salt,
            iterations,
            stored_key,
            server_key,
        },
    )
}

pub fn register_scram_sha512_credentials(
    mut store: Box<dyn crate::service::port::UserStore>,
    username: String,
    password: String,
) -> Result<(), String> {
    let salt = generate_user_salt(username.clone());
    let iterations = default_iterations as isize;
    let salted = pbkdf2_sha512(password.into_bytes(), salt.clone(), iterations);
    let stored_key = compute_stored_key_sha512(salted.clone());
    let server_key = compute_server_key_sha512(salted);
    store.store_scram_credentials(
        username.clone(),
        crate::domain::ScramCredentials {
            username,
            salt,
            iterations,
            stored_key,
            server_key,
        },
    )
}

impl crate::service::port::SaslAuthenticator for ScramSha256Authenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism {
        ScramSha256Authenticator::mechanism(self)
    }
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        ScramSha256Authenticator::authenticate(self, auth_bytes)
    }
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        ScramSha256Authenticator::step(self, response)
    }
}
impl crate::service::port::SaslAuthenticator for ScramSha512Authenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism {
        ScramSha512Authenticator::mechanism(self)
    }
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        ScramSha512Authenticator::authenticate(self, auth_bytes)
    }
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        ScramSha512Authenticator::step(self, response)
    }
}
