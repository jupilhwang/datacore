// JSON Schema compatibility checks.

use serde_json::Value;

#[derive(Clone)]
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

#[derive(Clone)]
pub struct JsonPropertyInfo {
    pub prop_type: String,
    pub has_default: bool,
    pub nullable: bool,
    pub enum_values: Vec<String>,
}

pub fn parse_json_schema_info(schema_str: String) -> JsonSchemaInfo {
    let mut info = JsonSchemaInfo {
        schema_type: String::new(),
        properties: std::collections::HashMap::new(),
        required: Vec::new(),
        additional_properties: true,
        has_default: false,
        enum_values: Vec::new(),
        minimum: 0.0,
        maximum: 0.0,
        has_minimum: false,
        has_maximum: false,
        min_length: 0,
        max_length: 0,
        pattern: String::new(),
        min_items: 0,
        max_items: 0,
    };
    let Ok(v) = serde_json::from_str::<Value>(&schema_str) else {
        return info;
    };
    if let Some(obj) = v.as_object() {
        apply_schema_info_constraints(
            info.clone(),
            obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        );
        info.schema_type = obj
            .get("type")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        info.required = obj
            .get("required")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        info.additional_properties = obj
            .get("additionalProperties")
            .and_then(|x| x.as_bool())
            .unwrap_or(true);
        info.has_default = obj.contains_key("default");
        info.enum_values = obj
            .get("enum")
            .and_then(|x| x.as_array())
            .map(|a| a.iter().map(|x| x.to_string()).collect())
            .unwrap_or_default();
        if let Some(p) = obj.get("properties").and_then(|x| x.as_object()) {
            info.properties = build_properties_info_from_map(
                p.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            );
        }
    }
    info
}

pub fn apply_schema_info_constraints(
    _info: JsonSchemaInfo,
    _obj: std::collections::HashMap<String, serde_json::Value>,
) {
}

pub fn build_properties_info_from_map(
    props_map: std::collections::HashMap<String, serde_json::Value>,
) -> std::collections::HashMap<String, JsonPropertyInfo> {
    props_map
        .into_iter()
        .map(|(name, v)| {
            let prop_type = v
                .get("type")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let nullable = prop_type == "null"
                || v.get("type")
                    .and_then(|x| x.as_array())
                    .map(|a| a.iter().any(|x| x.as_str() == Some("null")))
                    .unwrap_or(false);
            let has_default = v.get("default").is_some();
            let enum_values = v
                .get("enum")
                .and_then(|x| x.as_array())
                .map(|a| a.iter().map(|x| x.to_string()).collect())
                .unwrap_or_default();
            (
                name,
                JsonPropertyInfo {
                    prop_type,
                    has_default,
                    nullable,
                    enum_values,
                },
            )
        })
        .collect()
}

pub fn is_json_type_backward_compatible(old_type: String, new_type: String) -> bool {
    old_type == new_type
        || old_type.is_empty()
        || new_type.is_empty()
        || (old_type == "integer" && new_type == "number")
}

pub fn is_json_type_forward_compatible(old_type: String, new_type: String) -> bool {
    is_json_type_backward_compatible(old_type, new_type)
}

pub fn is_json_property_backward_compatible(
    old_prop: JsonPropertyInfo,
    new_prop: JsonPropertyInfo,
) -> bool {
    is_json_type_backward_compatible(old_prop.prop_type, new_prop.prop_type)
}

pub fn check_json_backward_compatible(old_schema: String, new_schema: String) -> bool {
    let old = parse_json_schema_info(old_schema);
    let new = parse_json_schema_info(new_schema);
    for (name, np) in &new.properties {
        match old.properties.get(name) {
            Some(op) => {
                if !is_json_property_backward_compatible(op.clone(), np.clone()) {
                    return false;
                }
            }
            None => {
                if !np.has_default && new.required.contains(name) {
                    return false;
                }
            }
        }
    }
    true
}

pub fn check_json_forward_compatible(old_schema: String, new_schema: String) -> bool {
    let old = parse_json_schema_info(old_schema);
    let new = parse_json_schema_info(new_schema);
    for (name, op) in &old.properties {
        match new.properties.get(name) {
            Some(np) => {
                if !is_json_property_backward_compatible(op.clone(), np.clone()) {
                    return false;
                }
            }
            None => {
                if !op.has_default && old.required.contains(name) {
                    return false;
                }
            }
        }
    }
    true
}
