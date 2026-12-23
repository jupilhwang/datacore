// DataCore Rust implementation.

pub trait UserStore {
    fn get_user(&mut self, username: String) -> Result<crate::domain::User, String>;
    fn create_user(
        &mut self,
        username: String,
        password: String,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<crate::domain::User, String>;
    fn update_password(&mut self, username: String, new_password: String) -> Result<(), String>;
    fn delete_user(&mut self, username: String) -> Result<(), String>;
    fn list_users(&mut self) -> Result<Vec<crate::domain::User>, String>;
    fn validate_password(&mut self, username: String, password: String) -> Result<bool, String>;
    fn get_scram_credentials(
        &mut self,
        username: String,
    ) -> Result<crate::domain::ScramCredentials, String>;
    fn store_scram_credentials(
        &mut self,
        username: String,
        creds: crate::domain::ScramCredentials,
    ) -> Result<(), String>;
}

pub trait SaslAuthenticator {
    fn mechanism(&mut self) -> crate::domain::SaslMechanism;
    fn authenticate(&mut self, auth_bytes: Vec<u8>) -> Result<crate::domain::AuthResult, String>;
    fn step(&mut self, response: Vec<u8>) -> Result<crate::domain::AuthResult, String>;
}

pub trait AuthManager {
    fn supported_mechanisms(&mut self) -> Vec<crate::domain::SaslMechanism>;
    fn is_mechanism_supported(&mut self, mechanism: String) -> bool;
    fn get_authenticator(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
    ) -> Result<Box<dyn SaslAuthenticator>, String>;
    fn authenticate(
        &mut self,
        mechanism: crate::domain::SaslMechanism,
        auth_bytes: Vec<u8>,
    ) -> Result<crate::domain::AuthResult, String>;
}

pub trait AclManager {
    fn create_acls(
        &mut self,
        acls: Vec<crate::domain::AclBinding>,
    ) -> Result<Vec<crate::domain::AclCreateResult>, String>;
    fn delete_acls(
        &mut self,
        filters: Vec<crate::domain::AclBindingFilter>,
    ) -> Result<Vec<crate::domain::AclDeleteResult>, String>;
    fn describe_acls(
        &mut self,
        filter: crate::domain::AclBindingFilter,
    ) -> Result<Vec<crate::domain::AclBinding>, String>;
    fn authorize(
        &mut self,
        principal: String,
        host: String,
        operation: crate::domain::AclOperation,
        resource: crate::domain::ResourcePattern,
    ) -> Result<bool, String>;
}
