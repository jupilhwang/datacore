// @generated from src/service/schema/protobuf_compatibility.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct ProtoFieldInfo {
    pub name: String,
    pub field_type: String,
    pub number: isize,
    pub is_repeated: bool,
    pub is_optional: bool,
    pub is_required: bool,
}

pub struct ProtoSchemaInfo {
    pub syntax: String,
    pub message_name: String,
    pub fields: std::collections::HashMap<isize, ProtoFieldInfo>,
    pub reserved_nums: Vec<isize>,
    pub reserved_names: Vec<String>,
    pub nested_messages: Vec<String>,
    pub enums: Vec<String>,
}

pub fn check_protobuf_backward_compatible(old_schema: String, new_schema: String) -> bool {
    todo!()
}

pub fn check_protobuf_forward_compatible(old_schema: String, new_schema: String) -> bool {
    todo!()
}

pub fn parse_protobuf_schema_info(schema_str: String) -> ProtoSchemaInfo {
    todo!()
}

pub fn parse_protobuf_field_info(line: String, syntax: String) -> Option<ProtoFieldInfo> {
    todo!()
}

pub fn is_protobuf_type_backward_compatible(old_type: String, new_type: String) -> bool {
    todo!()
}

pub fn is_protobuf_type_forward_compatible(old_type: String, new_type: String) -> bool {
    todo!()
}

pub fn extract_protobuf_fields(schema_str: String) -> std::collections::HashMap<isize, String> {
    todo!()
}
