// @generated from src/interface/rest/schema_api_test.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl MockSchemaRegistry {
    pub fn list_subjects(&mut self) -> Vec<String> {
        todo!()
    }
    pub fn list_versions(&mut self, subject: String) -> Result<Vec<isize>, String> {
        todo!()
    }
    pub fn delete_subject(&mut self, subject: String) -> Result<Vec<isize>, String> {
        todo!()
    }
    pub fn register(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<isize, String> {
        todo!()
    }
    pub fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<crate::domain::Schema, String> {
        todo!()
    }
    pub fn get_schema(&mut self, schema_id: isize) -> Result<crate::domain::Schema, String> {
        todo!()
    }
    pub fn delete_version(&mut self, subject: String, version: isize) -> Result<isize, String> {
        todo!()
    }
    pub fn get_global_config(&mut self) -> crate::domain::SubjectConfig {
        todo!()
    }
    pub fn set_global_config(&mut self, config: crate::domain::SubjectConfig) {
        todo!()
    }
    pub fn get_compatibility(&mut self, subject: String) -> crate::domain::CompatibilityLevel {
        todo!()
    }
    pub fn set_compatibility(&mut self, subject: String, level: crate::domain::CompatibilityLevel) {
        todo!()
    }
    pub fn test_compatibility(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<bool, String> {
        todo!()
    }
}

pub struct MockSchemaRegistry {
    pub schemas: std::collections::HashMap<isize, crate::domain::Schema>,
    pub subjects: std::collections::HashMap<String, Vec<isize>>,
    pub next_id: isize,
    pub global_config: crate::domain::SubjectConfig,
    pub subject_configs: std::collections::HashMap<String, crate::domain::CompatibilityLevel>,
}

pub fn new_mock_schema_registry() -> Box<MockSchemaRegistry> {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_uses_port_interface() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_register_and_get() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_get_schema_by_id() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_config_endpoints() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_not_found() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_schema_api_subject_not_found() {
    todo!()
}
