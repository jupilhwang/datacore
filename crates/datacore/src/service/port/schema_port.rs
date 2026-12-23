// @generated from src/service/port/schema_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait SchemaRegistryPort {
    fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<crate::domain::Schema, String>
    where
        Self: Sized;
}

pub trait SchemaRegistryRestPort {
    fn list_subjects(&mut self) -> Vec<String>
    where
        Self: Sized;
    fn list_versions(&mut self, subject: String) -> Result<Vec<isize>, String>
    where
        Self: Sized;
    fn delete_subject(&mut self, subject: String) -> Result<Vec<isize>, String>
    where
        Self: Sized;
    fn register(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<isize, String>
    where
        Self: Sized;
    fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<crate::domain::Schema, String>
    where
        Self: Sized;
    fn get_schema(&mut self, schema_id: isize) -> Result<crate::domain::Schema, String>
    where
        Self: Sized;
    fn delete_version(&mut self, subject: String, version: isize) -> Result<isize, String>
    where
        Self: Sized;
    fn get_global_config(&mut self) -> crate::domain::SubjectConfig
    where
        Self: Sized;
    fn set_global_config(&mut self, config: crate::domain::SubjectConfig)
    where
        Self: Sized;
    fn get_compatibility(&mut self, subject: String) -> crate::domain::CompatibilityLevel
    where
        Self: Sized;
    fn set_compatibility(&mut self, subject: String, level: crate::domain::CompatibilityLevel)
    where
        Self: Sized;
    fn test_compatibility(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<bool, String>
    where
        Self: Sized;
}
