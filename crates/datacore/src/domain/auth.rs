// Authentication domain models.

impl SaslMechanism {
    pub fn str(&self) -> String {
        match self {
            SaslMechanism::plain => "PLAIN",
            SaslMechanism::scram_sha_256 => "SCRAM-SHA-256",
            SaslMechanism::scram_sha_512 => "SCRAM-SHA-512",
            SaslMechanism::oauthbearer => "OAUTHBEARER",
        }
        .to_string()
    }
}

impl AuthError {
    pub fn msg(&self) -> String {
        self.message.clone()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SaslMechanism {
    plain,
    scram_sha_256,
    scram_sha_512,
    oauthbearer,
}

pub fn sasl_mechanism_from_str(s: String) -> Option<SaslMechanism> {
    match s.to_uppercase().as_str() {
        "PLAIN" => Some(SaslMechanism::plain),
        "SCRAM-SHA-256" => Some(SaslMechanism::scram_sha_256),
        "SCRAM-SHA-512" => Some(SaslMechanism::scram_sha_512),
        "OAUTHBEARER" => Some(SaslMechanism::oauthbearer),
        _ => None,
    }
}

#[derive(Clone, Debug)]
pub struct Principal {
    pub name: String,
    pub principal_type: String,
}

pub const anonymous_principal: &'static str = "ANONYMOUS";

pub fn new_user_principal(name: String) -> Principal {
    Principal {
        name,
        principal_type: "User".to_string(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Debug)]
pub struct User {
    pub username: String,
    pub password_hash: String,
    pub mechanism: SaslMechanism,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug)]
pub struct ScramCredentials {
    pub username: String,
    pub salt: Vec<u8>,
    pub iterations: isize,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct AuthResult {
    pub complete: bool,
    pub challenge: Vec<u8>,
    pub principal: Option<Principal>,
    pub error_code: crate::domain::ErrorCode,
    pub error_message: String,
}

pub fn auth_success(principal: Principal) -> AuthResult {
    AuthResult {
        complete: true,
        challenge: Vec::new(),
        principal: Some(principal),
        error_code: crate::domain::ErrorCode::none,
        error_message: String::new(),
    }
}

pub fn auth_failure(code: crate::domain::ErrorCode, message: String) -> AuthResult {
    AuthResult {
        complete: true,
        challenge: Vec::new(),
        principal: None,
        error_code: code,
        error_message: message,
    }
}

#[derive(Clone, Debug)]
pub struct AuthError {
    pub code: crate::domain::ErrorCode,
    pub message: String,
}
