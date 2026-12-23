// @generated from src/domain/schema.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl SchemaType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl CompatibilityLevel {
    pub fn str(&self) -> String {
        todo!()
    }
}

pub enum SchemaType {
    avro,
    json,
    protobuf,
}

pub struct Schema {
    pub id: isize,
    pub schema_type: SchemaType,
    pub schema_str: String,
    pub references: Vec<SchemaReference>,
    pub fingerprint: String,
}

pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: isize,
}

pub struct SchemaVersion {
    pub version: isize,
    pub schema_id: isize,
    pub subject: String,
    pub compatibility: CompatibilityLevel,
    pub created_at: i64,
}

pub enum CompatibilityLevel {
    none,
    backward,
    backward_transitive,
    forward,
    forward_transitive,
    full,
    full_transitive,
}

pub struct SubjectConfig {
    pub compatibility: CompatibilityLevel,
    pub alias: String,
    pub normalize: bool,
}

pub struct SchemaInfo {
    pub id: isize,
    pub schema_type: String,
    pub schema_str: String,
    pub subject: String,
    pub version: isize,
    pub created_at: i64,
}

pub struct SubjectVersion {
    pub subject: String,
    pub versions: Vec<isize>,
}

pub const default_compatibility: &'static str = "";

pub fn schema_type_from_str(s: String) -> Result<SchemaType, String> {
    todo!()
}

pub fn compatibility_from_str(s: String) -> Result<CompatibilityLevel, String> {
    todo!()
}
