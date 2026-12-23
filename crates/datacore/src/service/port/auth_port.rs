// @generated from src/service/port/auth_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait UserStore {
    fn get_user(&mut self, username: String) -> Result<crate::domain::User, String>
    where
        Self: Sized;
    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<crate::domain::User, String>
    where
        Self: Sized;
    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String>
    where
        Self: Sized;
    fn delete_user(&mut self, username: String) -> Result<(), String>
    where
        Self: Sized;
    fn list_users(&mut self) -> Result<Vec<crate::domain::User>, String>
    where
        Self: Sized;
    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String>
    where
        Self: Sized;
    fn get_scram_credentials(
        &mut self,
        username: String,
    ) -> Result<crate::domain::ScramCredentials, String>
    where
        Self: Sized;
    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: crate::domain::ScramCredentials,
    ) -> Result<(), String>
    where
        Self: Sized;
}

pub trait SaslAuthenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism
    where
        Self: Sized;
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String>
    where
        Self: Sized;
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String>
    where
        Self: Sized;
}

pub trait AuthManager {
    fn supported_mechanisms(&mut self) -> Vec<crate::domain::SaslMechanism>
    where
        Self: Sized;
    fn is_mechanism_supported(&mut self, mechanism: String) -> bool
    where
        Self: Sized;
    fn get_authenticator(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<Box<dyn SaslAuthenticator>, String>
    where
        Self: Sized;
    fn authenticate(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String>
    where
        Self: Sized;
}

pub trait AclManager {
    fn create_acls(
        &mut self,
        acls: Vec<crate::domain::AclBinding>,
    ) -> Result<Vec<crate::domain::AclCreateResult>, String>
    where
        Self: Sized;
    fn delete_acls(
        &mut self,
        filters: Vec<crate::domain::AclBindingFilter>,
    ) -> Result<Vec<crate::domain::AclDeleteResult>, String>
    where
        Self: Sized;
    fn describe_acls(
        &mut self,
        filter: crate::domain::AclBindingFilter,
    ) -> Result<Vec<crate::domain::AclBinding>, String>
    where
        Self: Sized;
    fn authorize(
        &mut self,
        principal: String,
        host: String,
        operation: crate::domain::AclOperation,
        resource: crate::domain::ResourcePattern,
    ) -> Result<bool, String>
    where
        Self: Sized;
}
