// DataCore Rust implementation.

pub trait AuditLoggerPort {
    fn log_auth_success(&mut self, client_ip: String, principal: String, mechanism: String)
    where
        Self: Sized;
    fn log_auth_failure(&mut self, client_ip: String, reason: String)
    where
        Self: Sized;
}
