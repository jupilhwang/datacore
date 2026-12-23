// @generated from src/service/schema/json_compatibility.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct JsonSchemaInfo {
    pub schema_type: String,
    pub properties: std::collections::HashMap<String, JsonPropertyInfo>,
    pub required: Vec<String>,
    pub additional_properties: bool,
    pub has_default: bool,
    pub enum_values: Vec<String>,
    pub minimum: f64,
    pub maximum: f64,
    pub has_minimum: bool,
    pub has_maximum: bool,
    pub min_length: isize,
    pub max_length: isize,
    pub pattern: String,
    pub min_items: isize,
    pub max_items: isize,
}

pub struct JsonPropertyInfo {
    pub prop_type: String,
    pub has_default: bool,
    pub nullable: bool,
    pub enum_values: Vec<String>,
}

pub fn check_json_backward_compatible(old_schema: String, new_schema: String) -> bool {
    todo!()
}

pub fn check_json_forward_compatible(old_schema: String, new_schema: String) -> bool {
    todo!()
}

pub fn parse_json_schema_info(schema_str: String) -> JsonSchemaInfo {
    todo!()
}

pub fn apply_schema_info_constraints(
    info: JsonSchemaInfo,
    obj: std::collections::HashMap<String, serde_json::Value>,
) {
    todo!()
}

pub fn build_properties_info_from_map(
    props_map: std::collections::HashMap<String, serde_json::Value>,
) -> std::collections::HashMap<String, JsonPropertyInfo> {
    todo!()
}

pub fn is_json_type_backward_compatible(old_type: String, new_type: String) -> bool {
    todo!()
}

pub fn is_json_type_forward_compatible(old_type: String, new_type: String) -> bool {
    todo!()
}

pub fn is_json_property_backward_compatible(
    old_prop: JsonPropertyInfo,
    new_prop: JsonPropertyInfo,
) -> bool {
    todo!()
}
