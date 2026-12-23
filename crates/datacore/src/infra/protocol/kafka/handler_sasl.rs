// SASL handshake and authenticate handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl SaslHandshakeResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::sasl_handshake, version);
        let mut w = new_writer();
        w.write_i16(self.error_code);
        if flexible {
            w.write_compact_array_len(self.mechanisms.len() as isize);
        } else {
            w.write_array_len(self.mechanisms.len() as isize);
        }
        for m in &self.mechanisms {
            if flexible {
                w.write_compact_string(m.clone());
            } else {
                w.write_string(m.clone());
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl SaslAuthenticateResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::sasl_authenticate, version);
        let mut w = new_writer();
        w.write_i16(self.error_code);
        if flexible {
            w.write_compact_nullable_string(self.error_message.clone());
        } else {
            w.write_nullable_string(self.error_message.clone());
        }
        if flexible {
            w.write_compact_bytes(self.auth_bytes.clone());
        } else {
            w.write_bytes(self.auth_bytes.clone());
        }
        if version >= 1 {
            w.write_i64(self.session_lifetime_ms);
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_sasl_handshake(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::sasl_handshake, version);
        let req = parse_sasl_handshake_request(new_reader(body), version, flexible)?;
        let mechanisms: Vec<String> = if let Some(auth) = self.auth_manager.as_mut() {
            auth.supported_mechanisms()
                .iter()
                .map(|m| m.str())
                .collect()
        } else {
            vec!["PLAIN".to_string()]
        };
        let supported = self
            .auth_manager
            .as_mut()
            .map(|a| a.is_mechanism_supported(req.mechanism.clone()))
            .unwrap_or(req.mechanism.eq_ignore_ascii_case("PLAIN"));
        let resp = SaslHandshakeResponse {
            error_code: if supported { 0 } else { 33 },
            mechanisms,
        };
        Ok(resp.encode(version))
    }
    pub fn handle_sasl_authenticate(
        &mut self,
        body: Vec<u8>,
        version: i16,
        _client_addr: String,
    ) -> Result<SaslAuthenticateResult, String> {
        let flexible = is_flexible_version(ApiKey::sasl_authenticate, version);
        let req = parse_sasl_authenticate_request(new_reader(body), version, flexible)?;
        let mechanism = self
            .negotiated_mechanism
            .unwrap_or_else(|| detect_sasl_mechanism(req.auth_bytes.clone()));
        let result = if let Some(auth) = self.auth_manager.as_mut() {
            auth.authenticate(mechanism, req.auth_bytes.clone())?
        } else {
            crate::domain::auth_failure(
                crate::domain::ErrorCode::sasl_authentication_failed,
                "authentication not configured".to_string(),
            )
        };
        let resp = SaslAuthenticateResponse {
            error_code: result.error_code as i16,
            error_message: if result.error_message.is_empty() {
                None
            } else {
                Some(result.error_message.clone())
            },
            auth_bytes: result.challenge.clone(),
            session_lifetime_ms: 0,
        };
        Ok(SaslAuthenticateResult {
            response_bytes: resp.encode(version),
            principal: result.principal,
        })
    }
}

pub struct SaslHandshakeRequest {
    pub mechanism: String,
}

pub fn parse_sasl_handshake_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<SaslHandshakeRequest, String> {
    let mechanism = reader.read_flex_string(is_flexible)?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(SaslHandshakeRequest { mechanism })
}

pub struct SaslAuthenticateRequest {
    pub auth_bytes: Vec<u8>,
}

pub fn parse_sasl_authenticate_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<SaslAuthenticateRequest, String> {
    let auth_bytes = reader.read_flex_bytes(is_flexible)?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(SaslAuthenticateRequest { auth_bytes })
}

pub struct SaslHandshakeResponse {
    pub error_code: i16,
    pub mechanisms: Vec<String>,
}

pub struct SaslAuthenticateResponse {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub auth_bytes: Vec<u8>,
    pub session_lifetime_ms: i64,
}

pub struct SaslAuthenticateResult {
    pub response_bytes: Vec<u8>,
    pub principal: Option<crate::domain::Principal>,
}

pub fn detect_sasl_mechanism(auth_bytes: Vec<u8>) -> crate::domain::SaslMechanism {
    let s = String::from_utf8_lossy(&auth_bytes);
    if s.contains("auth=Bearer") {
        crate::domain::SaslMechanism::oauthbearer
    } else if s.starts_with("n,,") || s.starts_with("n,") {
        if auth_bytes.len() > 200 {
            crate::domain::SaslMechanism::scram_sha_512
        } else {
            crate::domain::SaslMechanism::scram_sha_256
        }
    } else {
        crate::domain::SaslMechanism::plain
    }
}
