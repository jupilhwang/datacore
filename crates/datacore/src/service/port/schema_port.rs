// DataCore Rust implementation.

pub trait SchemaRegistryPort {
    fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<crate::domain::Schema, String>;
}

pub trait SchemaRegistryRestPort {
    fn list_subjects(&mut self) -> Vec<String>;
    fn list_versions(&mut self, subject: String) -> Result<Vec<isize>, String>;
    fn delete_subject(&mut self, subject: String) -> Result<Vec<isize>, String>;
    fn register(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<isize, String>;
    fn get_schema_by_subject(
        &mut self,
        subject: String,
        version: isize,
    ) -> Result<crate::domain::Schema, String>;
    fn get_schema(&mut self, schema_id: isize) -> Result<crate::domain::Schema, String>;
    fn delete_version(&mut self, subject: String, version: isize) -> Result<isize, String>;
    fn get_global_config(&mut self) -> crate::domain::SubjectConfig;
    fn set_global_config(&mut self, config: crate::domain::SubjectConfig);
    fn get_compatibility(&mut self, subject: String) -> crate::domain::CompatibilityLevel;
    fn set_compatibility(&mut self, subject: String, level: crate::domain::CompatibilityLevel);
    fn test_compatibility(
        &mut self,
        subject: String,
        schema_str: String,
        schema_type: crate::domain::SchemaType,
    ) -> Result<bool, String>;
}
