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

// Protobuf schema parsing and compatibility checks.

pub fn parse_protobuf_schema_info(schema_str: String) -> ProtoSchemaInfo {
    let mut info = ProtoSchemaInfo {
        syntax: "proto3".to_string(),
        message_name: String::new(),
        fields: std::collections::HashMap::new(),
        reserved_nums: Vec::new(),
        reserved_names: Vec::new(),
        nested_messages: Vec::new(),
        enums: Vec::new(),
    };
    for line in schema_str.lines() {
        let line = line.trim();
        if line.starts_with("syntax") {
            if line.contains("proto2") {
                info.syntax = "proto2".to_string();
            }
        } else if line.starts_with("message ") {
            info.message_name = line
                .trim_start_matches("message ")
                .trim_end_matches('{')
                .trim()
                .to_string();
        } else if let Some(f) = parse_protobuf_field_info(line.to_string(), info.syntax.clone()) {
            info.fields.insert(f.number, f);
        }
    }
    info
}

pub fn parse_protobuf_field_info(line: String, _syntax: String) -> Option<ProtoFieldInfo> {
    let line = line.trim();
    if line.is_empty()
        || line.starts_with("//")
        || line.ends_with('{')
        || line == "}"
        || line.starts_with("syntax")
        || line.starts_with("message")
    {
        return None;
    }
    let eq = line.find('=')?;
    let left = line[..eq].trim();
    let num = line[eq + 1..]
        .trim()
        .trim_end_matches(';')
        .trim()
        .parse::<isize>()
        .ok()?;
    let parts: Vec<&str> = left.split_whitespace().collect();
    if parts.len() < 2 {
        return None;
    }
    let (is_repeated, is_optional, is_required, rest) = if parts[0] == "repeated" {
        (true, false, false, &parts[1..])
    } else if parts[0] == "optional" {
        (false, true, false, &parts[1..])
    } else if parts[0] == "required" {
        (false, false, true, &parts[1..])
    } else {
        (false, false, false, &parts[..])
    };
    if rest.len() < 2 {
        return None;
    }
    let field_type = rest[0].to_string();
    let name = rest[1].to_string();
    Some(ProtoFieldInfo {
        name,
        field_type,
        number: num,
        is_repeated,
        is_optional,
        is_required,
    })
}

pub fn is_protobuf_type_backward_compatible(old_type: String, new_type: String) -> bool {
    if old_type == new_type {
        return true;
    }
    let wire = |t: &str| match t {
        "int32" | "int64" | "uint32" | "uint64" | "sint32" | "sint64" | "bool" | "enum" => 0,
        "fixed64" | "sfixed64" | "double" => 1,
        "string" | "bytes" | "message" => 2,
        "fixed32" | "sfixed32" | "float" => 5,
        _ => -1,
    };
    wire(&old_type) == wire(&new_type)
}

pub fn is_protobuf_type_forward_compatible(old_type: String, new_type: String) -> bool {
    is_protobuf_type_backward_compatible(old_type, new_type)
}

pub fn check_protobuf_backward_compatible(old_schema: String, new_schema: String) -> bool {
    let old = parse_protobuf_schema_info(old_schema);
    let new = parse_protobuf_schema_info(new_schema);
    for (num, of) in &old.fields {
        if let Some(nf) = new.fields.get(num) {
            if !is_protobuf_type_backward_compatible(of.field_type.clone(), nf.field_type.clone()) {
                return false;
            }
        }
    }
    true
}

pub fn check_protobuf_forward_compatible(old_schema: String, new_schema: String) -> bool {
    let old = parse_protobuf_schema_info(old_schema);
    let new = parse_protobuf_schema_info(new_schema);
    for (num, nf) in &new.fields {
        if let Some(of) = old.fields.get(num) {
            if !is_protobuf_type_forward_compatible(of.field_type.clone(), nf.field_type.clone()) {
                return false;
            }
        }
    }
    true
}

pub fn extract_protobuf_fields(schema_str: String) -> std::collections::HashMap<isize, String> {
    parse_protobuf_schema_info(schema_str)
        .fields
        .into_iter()
        .map(|(k, v)| (k, v.field_type))
        .collect()
}
