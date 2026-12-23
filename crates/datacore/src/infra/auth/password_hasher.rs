// Password hashing (salted SHA-256).

use sha2::{Digest, Sha256};

fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{:02x}", b)).collect()
}

fn random_salt() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let digest = Sha256::digest(nanos.to_be_bytes());
    hex(&digest[..8])
}

pub fn hash_password(password: String) -> String {
    let salt = random_salt();
    let hash = compute_hash(salt.clone(), password);
    format!("{}:{}", salt, hash)
}

pub fn verify_password(password: String, stored_hash: String) -> bool {
    if let Some((salt, expected)) = stored_hash.split_once(':') {
        compute_hash(salt.to_string(), password) == expected
    } else {
        compute_hash(String::new(), password) == stored_hash
    }
}

pub fn compute_hash(salt: String, password: String) -> String {
    let mut hasher = Sha256::new();
    hasher.update(salt.as_bytes());
    hasher.update(b":");
    hasher.update(password.as_bytes());
    hex(&hasher.finalize())
}
