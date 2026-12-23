// @generated from src/domain/auth.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl SaslMechanism {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl AuthError {
    pub fn msg(&self) -> String {
        todo!()
    }
}

pub enum SaslMechanism {
    plain,
    scram_sha_256,
    scram_sha_512,
    oauthbearer,
}

pub fn sasl_mechanism_from_str(s: String) -> Option<SaslMechanism> {
    todo!()
}

pub struct Principal {
    pub name: String,
    pub principal_type: String,
}

pub const anonymous_principal: &'static str = "";

pub fn new_user_principal(name: String) -> Principal {
    todo!()
}

pub enum AuthState {
    initial,
    handshake_complete,
    authenticated,
    failed,
}

pub trait AuthConnection {
    fn is_authenticated(&mut self) -> bool
    where
        Self: Sized;
    fn set_authenticated(&mut self, principal: Principal)
    where
        Self: Sized;
}

pub struct User {
    pub username: String,
    pub password_hash: String,
    pub mechanism: SaslMechanism,
    pub created_at: i64,
    pub updated_at: i64,
}

pub struct ScramCredentials {
    pub username: String,
    pub salt: Vec<u8>,
    pub iterations: isize,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

pub struct AuthResult {
    pub complete: bool,
    pub challenge: Vec<u8>,
    pub principal: Option<Principal>,
    pub error_code: crate::domain::ErrorCode,
    pub error_message: String,
}

pub fn auth_success(principal: Principal) -> AuthResult {
    todo!()
}

pub fn auth_failure(code: crate::domain::ErrorCode, message: String) -> AuthResult {
    todo!()
}

pub struct AuthError {
    pub code: crate::domain::ErrorCode,
    pub message: String,
}
