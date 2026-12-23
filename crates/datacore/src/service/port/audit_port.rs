// @generated from src/service/port/audit_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait AuditLoggerPort {
    fn log_auth_success(&mut self, client_ip: String, principal: String, mechanism: String)
    where
        Self: Sized;
    fn log_auth_failure(&mut self, client_ip: String, reason: String)
    where
        Self: Sized;
}
