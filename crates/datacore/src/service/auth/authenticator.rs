// SASL authentication service and PLAIN authenticator.

impl AuthMetrics {
    pub fn record_auth_attempt(&mut self, mechanism: String, latency_ms: i64, success: bool) {
        let _g = self.lock.lock().unwrap();
        self.auth_attempts += 1;
        if success {
            self.auth_success += 1;
        } else {
            self.auth_failures += 1;
        }
        *self
            .mechanism_attempts
            .entry(mechanism.clone())
            .or_insert(0) += 1;
        if success {
            *self.mechanism_success.entry(mechanism).or_insert(0) += 1;
        }
        self.auth_latency_sum += latency_ms;
        self.auth_latency_count += 1;
    }
    pub fn reset(&mut self) {
        let _g = self.lock.lock().unwrap();
        self.auth_attempts = 0;
        self.auth_success = 0;
        self.auth_failures = 0;
        self.mechanism_attempts.clear();
        self.mechanism_success.clear();
        self.auth_latency_sum = 0;
        self.auth_latency_count = 0;
    }
    pub fn get_summary(&mut self) -> String {
        let _g = self.lock.lock().unwrap();
        let avg = if self.auth_latency_count > 0 {
            self.auth_latency_sum as f64 / self.auth_latency_count as f64
        } else {
            0.0
        };
        format!(
            "[Auth Metrics] attempts={}, success={}, failures={}, avg_latency={:.2}ms",
            self.auth_attempts, self.auth_success, self.auth_failures, avg
        )
    }
}

impl AuthService {
    pub fn supported_mechanisms(&self) -> Vec<crate::domain::SaslMechanism> {
        self.mechanisms.clone()
    }
    pub fn supported_mechanism_strings(&self) -> Vec<String> {
        self.mechanisms.iter().map(|m| m.str()).collect()
    }
    pub fn is_mechanism_supported(&self, mechanism: String) -> bool {
        let target = mechanism.to_uppercase();
        self.mechanisms.iter().any(|m| m.str() == target)
    }
    pub fn get_authenticator(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<Box<dyn crate::service::port::SaslAuthenticator>, String> {
        let store = Box::new(SharedUserStore {
            inner: self.user_store.clone(),
        });
        match mechanism {
            crate::domain::SaslMechanism::plain => {
                Ok(Box::new(PlainAuthenticator { user_store: store }))
            }
            crate::domain::SaslMechanism::scram_sha_256 => Ok(
                crate::service::auth::scram::new_scram_sha256_authenticator(store),
            ),
            crate::domain::SaslMechanism::scram_sha_512 => Ok(
                crate::service::auth::scram::new_scram_sha512_authenticator(store),
            ),
            crate::domain::SaslMechanism::oauthbearer => Ok(Box::new(
                crate::service::auth::oauthbearer::OAuthBearerAuthenticator {
                    user_store: Some(store),
                },
            )),
        }
    }
    pub fn authenticate(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String> {
        let start = now_millis();
        let mut auth = self.get_authenticator(mechanism)?;
        let result = auth.authenticate(auth_bytes)?;
        let success =
            result.error_code == crate::domain::ErrorCode::none && result.principal.is_some();
        self.metrics
            .record_auth_attempt(mechanism.str(), now_millis() - start, success);
        Ok(result)
    }
    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics.get_summary()
    }
    pub fn get_metrics(&mut self) -> Box<AuthMetrics> {
        let _g = self.metrics.lock.lock().unwrap();
        Box::new(AuthMetrics {
            auth_attempts: self.metrics.auth_attempts,
            auth_success: self.metrics.auth_success,
            auth_failures: self.metrics.auth_failures,
            mechanism_attempts: self.metrics.mechanism_attempts.clone(),
            mechanism_success: self.metrics.mechanism_success.clone(),
            auth_latency_sum: self.metrics.auth_latency_sum,
            auth_latency_count: self.metrics.auth_latency_count,
            lock: std::sync::Mutex::new(()),
        })
    }
    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }
}

impl PlainAuthenticator {
    pub fn mechanism(&self) -> crate::domain::SaslMechanism {
        crate::domain::SaslMechanism::plain
    }
    pub fn authenticate(
        &mut self,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String> {
        let Some(data) = parse_plain_auth(auth_bytes) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "Invalid PLAIN credentials format".to_string(),
            ));
        };
        match self
            .user_store
            .validate_password(data.username.clone(), data.password)
        {
            Ok(true) => Ok(crate::domain::auth_success(
                crate::domain::new_user_principal(data.username),
            )),
            Ok(false) => Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "Invalid username or password".to_string(),
            )),
            Err(e) => Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                e,
            )),
        }
    }
    pub fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        self.authenticate(response)
    }
}

impl crate::service::port::SaslAuthenticator for PlainAuthenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism {
        PlainAuthenticator::mechanism(self)
    }
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        PlainAuthenticator::authenticate(self, auth_bytes)
    }
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        PlainAuthenticator::step(self, response)
    }
}

struct SharedUserStore {
    inner: std::sync::Arc<std::sync::Mutex<Box<dyn crate::service::port::UserStore>>>,
}

impl crate::service::port::UserStore for SharedUserStore {
    fn get_user(&mut self, username: String) -> Result<crate::domain::User, String> {
        self.inner.lock().unwrap().get_user(username)
    }
    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<crate::domain::User, String> {
        self.inner
            .lock()
            .unwrap()
            .create_user(username, password, mechanism)
    }
    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String> {
        self.inner
            .lock()
            .unwrap()
            .update_password(username, new_password)
    }
    fn delete_user(&mut self, username: String) -> Result<(), String> {
        self.inner.lock().unwrap().delete_user(username)
    }
    fn list_users(&mut self) -> Result<Vec<crate::domain::User>, String> {
        self.inner.lock().unwrap().list_users()
    }
    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String> {
        self.inner
            .lock()
            .unwrap()
            .validate_password(username, password)
    }
    fn get_scram_credentials(
        &mut self,
        username: String,
    ) -> Result<crate::domain::ScramCredentials, String> {
        self.inner.lock().unwrap().get_scram_credentials(username)
    }
    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: crate::domain::ScramCredentials,
    ) -> Result<(), String> {
        self.inner
            .lock()
            .unwrap()
            .store_scram_credentials(username, creds)
    }
}

pub struct AuthMetrics {
    pub auth_attempts: i64,
    pub auth_success: i64,
    pub auth_failures: i64,
    pub mechanism_attempts: std::collections::HashMap<String, i64>,
    pub mechanism_success: std::collections::HashMap<String, i64>,
    pub auth_latency_sum: i64,
    pub auth_latency_count: i64,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_auth_metrics() -> Box<AuthMetrics> {
    Box::new(AuthMetrics {
        auth_attempts: 0,
        auth_success: 0,
        auth_failures: 0,
        mechanism_attempts: std::collections::HashMap::new(),
        mechanism_success: std::collections::HashMap::new(),
        auth_latency_sum: 0,
        auth_latency_count: 0,
        lock: std::sync::Mutex::new(()),
    })
}

pub struct AuthService {
    pub user_store: std::sync::Arc<std::sync::Mutex<Box<dyn crate::service::port::UserStore>>>,
    pub mechanisms: Vec<crate::domain::SaslMechanism>,
    pub authenticators:
        std::collections::HashMap<String, Box<dyn crate::service::port::SaslAuthenticator>>,
    pub metrics: Box<AuthMetrics>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
}

pub fn new_auth_service(
    user_store: Box<dyn crate::service::port::UserStore>,
    mechanisms: Vec<crate::domain::SaslMechanism>,
) -> Box<AuthService> {
    Box::new(AuthService {
        user_store: std::sync::Arc::new(std::sync::Mutex::new(user_store)),
        mechanisms,
        authenticators: std::collections::HashMap::new(),
        metrics: new_auth_metrics(),
        logger: crate::service::port::logger_port::new_noop_logger(),
    })
}

pub struct PlainAuthenticator {
    pub user_store: Box<dyn crate::service::port::UserStore>,
}

pub fn new_plain_authenticator(
    user_store: Box<dyn crate::service::port::UserStore>,
) -> Box<PlainAuthenticator> {
    Box::new(PlainAuthenticator { user_store })
}

pub struct PlainAuthData {
    pub authzid: String,
    pub username: String,
    pub password: String,
}

pub fn parse_plain_auth(data: Vec<u8>) -> Option<PlainAuthData> {
    let parts: Vec<&[u8]> = data.split(|b| *b == 0).collect();
    if parts.len() >= 3 {
        Some(PlainAuthData {
            authzid: String::from_utf8_lossy(parts[0]).to_string(),
            username: String::from_utf8_lossy(parts[1]).to_string(),
            password: String::from_utf8_lossy(parts[2]).to_string(),
        })
    } else if parts.len() == 2 {
        Some(PlainAuthData {
            authzid: String::new(),
            username: String::from_utf8_lossy(parts[0]).to_string(),
            password: String::from_utf8_lossy(parts[1]).to_string(),
        })
    } else {
        None
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
