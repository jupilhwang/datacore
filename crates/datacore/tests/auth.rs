use datacore::domain::*;
use datacore::service::auth::authenticator::*;
use datacore::service::auth::oauthbearer::*;
use datacore::service::auth::scram::*;
use datacore::service::port::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct StoreData {
    users: HashMap<String, String>,
    scram: HashMap<String, ScramCredentials>,
}

struct MockStore {
    data: Arc<Mutex<StoreData>>,
}

impl MockStore {
    fn new(data: Arc<Mutex<StoreData>>) -> Box<Self> {
        Box::new(Self { data })
    }
}

impl UserStore for MockStore {
    fn get_user(&mut self, username: String) -> Result<User, String> {
        let d = self.data.lock().unwrap();
        let pw = d
            .users
            .get(&username)
            .ok_or_else(|| "user not found".to_string())?;
        Ok(User {
            username,
            password_hash: pw.clone(),
            mechanism: SaslMechanism::plain,
            created_at: 0,
            updated_at: 0,
        })
    }
    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: SaslMechanism,
    ) -> Result<User, String> {
        self.data
            .lock()
            .unwrap()
            .users
            .insert(username.clone(), password.clone());
        Ok(User {
            username,
            password_hash: password,
            mechanism,
            created_at: 0,
            updated_at: 0,
        })
    }
    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String> {
        self.data
            .lock()
            .unwrap()
            .users
            .insert(username, new_password);
        Ok(())
    }
    fn delete_user(&mut self, username: String) -> Result<(), String> {
        self.data.lock().unwrap().users.remove(&username);
        Ok(())
    }
    fn list_users(&mut self) -> Result<Vec<User>, String> {
        let d = self.data.lock().unwrap();
        Ok(d.users
            .iter()
            .map(|(u, p)| User {
                username: u.clone(),
                password_hash: p.clone(),
                mechanism: SaslMechanism::plain,
                created_at: 0,
                updated_at: 0,
            })
            .collect())
    }
    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String> {
        Ok(self
            .data
            .lock()
            .unwrap()
            .users
            .get(&username)
            .map(|p| p == &password)
            .unwrap_or(false))
    }
    fn get_scram_credentials(&mut self, username: String) -> Result<ScramCredentials, String> {
        self.data
            .lock()
            .unwrap()
            .scram
            .get(&username)
            .cloned()
            .ok_or_else(|| "scram credentials not found".to_string())
    }
    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: ScramCredentials,
    ) -> Result<(), String> {
        self.data.lock().unwrap().scram.insert(username, creds);
        Ok(())
    }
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

#[test]
fn test_plain_and_auth_service() {
    let data = Arc::new(Mutex::new(StoreData::default()));
    data.lock()
        .unwrap()
        .users
        .insert("alice".to_string(), "secret".to_string());
    let mut svc = new_auth_service(
        MockStore::new(data),
        vec![SaslMechanism::plain, SaslMechanism::scram_sha_256],
    );
    assert_eq!(svc.supported_mechanisms().len(), 2);
    assert!(svc.is_mechanism_supported("PLAIN".to_string()));
    assert!(!svc.is_mechanism_supported("OAUTHBEARER".to_string()));
    let mut payload = vec![0u8];
    payload.extend_from_slice(b"alice");
    payload.push(0);
    payload.extend_from_slice(b"secret");
    let res = svc.authenticate(SaslMechanism::plain, payload).unwrap();
    assert!(res.complete);
    assert_eq!(res.principal.unwrap().name, "alice");
    let bad = svc
        .authenticate(SaslMechanism::plain, b"\0alice\0wrong".to_vec())
        .unwrap();
    assert_eq!(bad.error_code, ErrorCode::sasl_authentication_failed);
    let summary = svc.get_metrics_summary();
    assert!(summary.contains("attempts=2"));
    let metrics = svc.get_metrics();
    assert_eq!(metrics.auth_success, 1);
    svc.reset_metrics();
    assert!(svc.get_metrics_summary().contains("attempts=0"));
}

#[test]
fn test_scram_sha256_and_512_flow() {
    let data = Arc::new(Mutex::new(StoreData::default()));
    register_scram_sha256_credentials(
        MockStore::new(data.clone()),
        "bob".to_string(),
        "pw".to_string(),
    )
    .unwrap();
    let mut auth = new_scram_sha256_authenticator(MockStore::new(data.clone()));
    assert_eq!(auth.mechanism(), SaslMechanism::scram_sha_256);
    let first = "n,,n=bob,r=clientnonce";
    let r1 = auth.authenticate(first.as_bytes().to_vec()).unwrap();
    assert!(!r1.complete);
    let server_first = String::from_utf8(r1.challenge).unwrap();
    let mut combined = String::new();
    let mut salt = Vec::new();
    let mut iterations = 0isize;
    for part in server_first.split(',') {
        if let Some(v) = part.strip_prefix("r=") {
            combined = v.to_string();
        }
        if let Some(v) = part.strip_prefix("s=") {
            // decode base64 salt
            let table = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let mut bits = 0u32;
            let mut acc = 0u32;
            for c in v.bytes() {
                if c == b'=' {
                    break;
                }
                let val = table.iter().position(|&x| x == c).unwrap() as u32;
                acc = (acc << 6) | val;
                bits += 6;
                if bits >= 8 {
                    bits -= 8;
                    salt.push(((acc >> bits) & 0xff) as u8);
                }
            }
        }
        if let Some(v) = part.strip_prefix("i=") {
            iterations = v.parse().unwrap();
        }
    }
    let salted = pbkdf2_sha256(b"pw".to_vec(), salt, iterations);
    let client_key = compute_client_key_from_salted(salted.clone());
    let stored_key = compute_stored_key(salted);
    let without_proof = format!("c=biws,r={}", combined);
    let auth_message = format!(
        "{},{},{}",
        "n=bob,r=clientnonce", server_first, without_proof
    );
    let client_sig = hmac_sha256(stored_key, auth_message.into_bytes());
    let proof = base64_encode(&xor_bytes(client_key, client_sig));
    let final_msg = format!("{},p={}", without_proof, proof);
    let r2 = auth.step(final_msg.into_bytes()).unwrap();
    assert!(r2.complete);
    assert_eq!(r2.principal.unwrap().name, "bob");

    let data2 = Arc::new(Mutex::new(StoreData::default()));
    register_scram_sha512_credentials(
        MockStore::new(data2.clone()),
        "carol".to_string(),
        "pw2".to_string(),
    )
    .unwrap();
    let mut auth512 = new_scram_sha512_authenticator(MockStore::new(data2));
    assert_eq!(auth512.mechanism(), SaslMechanism::scram_sha_512);
    let r = auth512.authenticate(b"n,,n=carol,r=abc".to_vec()).unwrap();
    assert!(!r.complete);
    assert!(String::from_utf8(r.challenge).unwrap().starts_with("r=abc"));
}

#[test]
fn test_scram_crypto_helpers() {
    let pbkdf = pbkdf2_sha256(b"password".to_vec(), b"salt".to_vec(), 1);
    let hex: String = pbkdf.iter().map(|b| format!("{:02x}", b)).collect();
    assert_eq!(
        hex,
        "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
    );
    assert!(constant_time_compare(vec![1, 2], vec![1, 2]));
    assert!(!constant_time_compare(vec![1, 2], vec![1, 3]));
    assert_eq!(xor_bytes(vec![1, 2], vec![3, 4]), vec![2, 6]);
    let nonce = generate_nonce();
    assert_eq!(nonce.len(), nonce_length as usize);
    assert_eq!(generate_user_salt("u".to_string()).len(), 16);
    assert_eq!(
        parse_client_first_message("n,,n=a,r=1".to_string())
            .unwrap()
            .username,
        "a"
    );
    assert_eq!(
        parse_client_final_message("c=biws,r=1,p=abc".to_string())
            .unwrap()
            .proof,
        "abc"
    );
}

#[test]
fn test_oauthbearer() {
    let token = parse_oauthbearer_token(b"n,,\x01auth=Bearer mytoken\x01\x01".to_vec()).unwrap();
    assert_eq!(token, "mytoken");
    let mut auth = new_oauthbearer_authenticator(serde_json::json!({}));
    assert_eq!(auth.mechanism(), SaslMechanism::oauthbearer);
    let t = auth.validate_token("user.jwt.token".to_string()).unwrap();
    assert_eq!(t.principal_name, "user");
    let res = auth
        .authenticate(b"n,,\x01auth=Bearer user.jwt.token\x01\x01".to_vec())
        .unwrap();
    assert_eq!(res.principal.unwrap().name, "user");
    let bad = auth
        .authenticate(b"n,,\x01auth=Bearer invalid\x01\x01".to_vec())
        .unwrap();
    assert_eq!(bad.error_code, ErrorCode::sasl_authentication_failed);
    let err = build_oauthbearer_error_response("invalid_token".to_string(), "bad".to_string());
    assert!(String::from_utf8(err).unwrap().contains("invalid_token"));
    assert!(parse_plain_auth(b"\0u\0p".to_vec()).is_some());
    assert_eq!(
        new_plain_authenticator(MockStore::new(Arc::new(Mutex::new(StoreData::default()))))
            .mechanism(),
        SaslMechanism::plain
    );
}
