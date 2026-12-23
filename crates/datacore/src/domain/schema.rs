// Schema registry domain models.

impl SchemaType {
    pub fn str(&self) -> String {
        match self {
            SchemaType::avro => "AVRO",
            SchemaType::json => "JSON",
            SchemaType::protobuf => "PROTOBUF",
        }
        .to_string()
    }
}

impl CompatibilityLevel {
    pub fn str(&self) -> String {
        match self {
            CompatibilityLevel::none => "NONE",
            CompatibilityLevel::backward => "BACKWARD",
            CompatibilityLevel::backward_transitive => "BACKWARD_TRANSITIVE",
            CompatibilityLevel::forward => "FORWARD",
            CompatibilityLevel::forward_transitive => "FORWARD_TRANSITIVE",
            CompatibilityLevel::full => "FULL",
            CompatibilityLevel::full_transitive => "FULL_TRANSITIVE",
        }
        .to_string()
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

pub const default_compatibility: &'static str = "BACKWARD";

pub fn schema_type_from_str(s: String) -> Result<SchemaType, String> {
    match s.to_uppercase().as_str() {
        "AVRO" => Ok(SchemaType::avro),
        "JSON" => Ok(SchemaType::json),
        "PROTOBUF" => Ok(SchemaType::protobuf),
        _ => Err(format!("unknown schema type: {}", s)),
    }
}

pub fn compatibility_from_str(s: String) -> Result<CompatibilityLevel, String> {
    match s.to_uppercase().as_str() {
        "NONE" => Ok(CompatibilityLevel::none),
        "BACKWARD" => Ok(CompatibilityLevel::backward),
        "BACKWARD_TRANSITIVE" => Ok(CompatibilityLevel::backward_transitive),
        "FORWARD" => Ok(CompatibilityLevel::forward),
        "FORWARD_TRANSITIVE" => Ok(CompatibilityLevel::forward_transitive),
        "FULL" => Ok(CompatibilityLevel::full),
        "FULL_TRANSITIVE" => Ok(CompatibilityLevel::full_transitive),
        _ => Err(format!("unknown compatibility level: {}", s)),
    }
}
