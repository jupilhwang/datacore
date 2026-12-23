// @generated from src/interface/rest/schema_api.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl SchemaAPI {
    pub fn handle_request(
        &mut self,
        method: String,
        path: String,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn handle_subjects(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn handle_schemas(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn handle_config(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn handle_compatibility(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn list_subjects(&mut self) -> (isize, String) {
        todo!()
    }
    pub fn get_subject(&mut self, subject: String) -> (isize, String) {
        todo!()
    }
    pub fn delete_subject(&mut self, subject: String) -> (isize, String) {
        todo!()
    }
    pub fn list_versions(&mut self, subject: String) -> (isize, String) {
        todo!()
    }
    pub fn register_schema(&mut self, subject: String, body: String) -> (isize, String) {
        todo!()
    }
    pub fn get_schema_by_version(&mut self, subject: String, version: isize) -> (isize, String) {
        todo!()
    }
    pub fn delete_version(&mut self, subject: String, version: isize) -> (isize, String) {
        todo!()
    }
    pub fn get_raw_schema(&mut self, subject: String, version: isize) -> (isize, String) {
        todo!()
    }
    pub fn get_schema_by_id(&mut self, schema_id: isize) -> (isize, String) {
        todo!()
    }
    pub fn get_raw_schema_by_id(&mut self, schema_id: isize) -> (isize, String) {
        todo!()
    }
    pub fn get_global_config(&mut self) -> (isize, String) {
        todo!()
    }
    pub fn set_global_config(&mut self, body: String) -> (isize, String) {
        todo!()
    }
    pub fn get_subject_config(&mut self, subject: String) -> (isize, String) {
        todo!()
    }
    pub fn set_subject_config(&mut self, subject: String, body: String) -> (isize, String) {
        todo!()
    }
    pub fn check_compatibility(
        &mut self,
        subject: String,
        version: isize,
        body: String,
    ) -> (isize, String) {
        todo!()
    }
    pub fn error_response(
        &self,
        status: isize,
        error_code: isize,
        message: String,
    ) -> (isize, String) {
        todo!()
    }
}

pub struct SchemaAPI {
    pub registry: Box<dyn crate::service::port::SchemaRegistryRestPort>,
}

pub fn new_schema_api(
    registry: Box<dyn crate::service::port::SchemaRegistryRestPort>,
) -> Box<SchemaAPI> {
    todo!()
}

pub struct RegisterSchemaRequest {
    pub schema: String,
    pub schema_type: String,
    pub references: Vec<ReferenceRequest>,
}

pub struct ReferenceRequest {
    pub name: String,
    pub subject: String,
    pub version: isize,
}

pub struct SchemaResponse {
    pub schema: String,
    pub schema_type: String,
}

pub struct RegisterResponse {
    pub id: isize,
}

pub struct VersionResponse {
    pub subject: String,
    pub id: isize,
    pub version: isize,
    pub schema: String,
    pub schema_type: String,
}

pub struct CompatibilityRequest {
    pub compatibility: String,
}

pub struct CompatibilityResponse {
    pub compatibility_level: String,
}

pub struct CompatibilityCheckResponse {
    pub is_compatible: bool,
}

pub struct ErrorResponse {
    pub error_code: isize,
    pub message: String,
}
