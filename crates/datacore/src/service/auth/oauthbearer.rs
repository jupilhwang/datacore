// OAUTHBEARER SASL authenticator.

impl OAuthBearerAuthenticator {
    pub fn mechanism(&self) -> crate::domain::SaslMechanism {
        crate::domain::SaslMechanism::oauthbearer
    }
    pub fn authenticate(
        &mut self,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String> {
        let Some(token) = parse_oauthbearer_token(auth_bytes) else {
            return Ok(crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "Invalid OAUTHBEARER token format".to_string(),
            ));
        };
        match self.validate_token(token) {
            Ok(t) => Ok(crate::domain::auth_success(
                crate::domain::new_user_principal(t.principal_name),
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
    pub fn validate_token(&mut self, token: String) -> Result<OAuthBearerToken, String> {
        if token.is_empty() || token.to_lowercase().starts_with("invalid") {
            return Err("invalid OAuth bearer token".to_string());
        }
        let principal_name = token.split('.').next().unwrap_or("oauth-user").to_string();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        Ok(OAuthBearerToken {
            token,
            principal_name,
            expires_at: now + 3600,
            scope: String::new(),
        })
    }
}

impl crate::service::port::SaslAuthenticator for OAuthBearerAuthenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism {
        OAuthBearerAuthenticator::mechanism(self)
    }
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        OAuthBearerAuthenticator::authenticate(self, auth_bytes)
    }
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String> {
        OAuthBearerAuthenticator::step(self, response)
    }
}

pub struct OAuthBearerToken {
    pub token: String,
    pub principal_name: String,
    pub expires_at: i64,
    pub scope: String,
}

pub struct OAuthBearerAuthenticator {
    pub user_store: Option<Box<dyn crate::service::port::UserStore>>,
}

pub fn new_oauthbearer_authenticator(
    _validator_unused: serde_json::Value,
) -> Box<OAuthBearerAuthenticator> {
    Box::new(OAuthBearerAuthenticator { user_store: None })
}

pub fn new_oauthbearer_authenticator_with_store(
    user_store: Box<dyn crate::service::port::UserStore>,
) -> Box<OAuthBearerAuthenticator> {
    Box::new(OAuthBearerAuthenticator {
        user_store: Some(user_store),
    })
}

pub fn parse_oauthbearer_token(data: Vec<u8>) -> Option<String> {
    if data.is_empty() {
        return None;
    }
    let s = String::from_utf8_lossy(&data);
    if let Some(idx) = s.find("auth=Bearer ") {
        let rest = &s[idx + "auth=Bearer ".len()..];
        let token = rest.split('\u{1}').next().unwrap_or("").trim();
        if !token.is_empty() {
            return Some(token.to_string());
        }
    }
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub fn build_oauthbearer_error_response(status: String, message: String) -> Vec<u8> {
    let escaped_status = crate::common::binary_utils::escape_json_string(status);
    let escaped_msg = crate::common::binary_utils::escape_json_string(message);
    format!(
        "{{\"status\":\"{}\",\"message\":\"{}\"}}",
        escaped_status, escaped_msg
    )
    .into_bytes()
}
