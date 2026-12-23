// JSON Schema encoder/validator.

impl JsonEncoder {
    pub fn format(&mut self) -> crate::service::schema::Format {
        crate::service::schema::encoder::Format::json
    }
    pub fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        let text = String::from_utf8_lossy(&data).to_string();
        let schema = parse_json_schema(schema_str)?;
        validate(text.clone(), schema)?;
        Ok(text.into_bytes())
    }
    pub fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        self.encode(data, schema_str)
    }
}

impl crate::service::schema::encoder::Encoder for JsonEncoder {
    fn encode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        JsonEncoder::encode(self, data, schema)
    }
    fn decode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        JsonEncoder::decode(self, data, schema)
    }
    fn format(&mut self) -> crate::service::schema::Format {
        JsonEncoder::format(self)
    }
}

pub struct JsonEncoder {}

pub fn new_json_encoder() -> Result<JsonEncoder, String> {
    Ok(JsonEncoder {})
}

pub fn validate(json_str: String, schema: Box<JsonSchema>) -> Result<(), String> {
    let v: serde_json::Value =
        serde_json::from_str(&json_str).map_err(|e| format!("invalid JSON: {}", e))?;
    validate_value(&v, &schema)
}

fn validate_value(v: &serde_json::Value, schema: &JsonSchema) -> Result<(), String> {
    let t = schema.schema_type.as_str();
    match t {
        "object" | "" if v.is_object() => {
            validate_object(serde_json::to_string(v).unwrap(), Box::new(schema.clone()))
        }
        "array" if v.is_array() => {
            validate_array(serde_json::to_string(v).unwrap(), Box::new(schema.clone()))
        }
        "string" if v.is_string() => {
            validate_string(serde_json::to_string(v).unwrap(), Box::new(schema.clone()))
        }
        "integer" | "number" if v.is_number() => {
            validate_number(serde_json::to_string(v).unwrap(), Box::new(schema.clone()))
        }
        "boolean" if v.is_boolean() => Ok(()),
        "null" if v.is_null() => Ok(()),
        "" => Ok(()),
        _ => Err(format!("JSON value does not match schema type '{}'", t)),
    }
}

pub fn validate_object(json_str: String, schema: Box<JsonSchema>) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
    let obj = v
        .as_object()
        .ok_or_else(|| "expected JSON object".to_string())?;
    for req in &schema.required {
        if !obj.contains_key(req) {
            return Err(format!("missing required property '{}'", req));
        }
    }
    if !schema.additional_properties {
        for k in obj.keys() {
            if !schema.properties.contains_key(k) {
                return Err(format!("additional property not allowed: '{}'", k));
            }
        }
    }
    if schema.min_properties > 0 && obj.len() < schema.min_properties as usize {
        return Err("too few properties".to_string());
    }
    if schema.max_properties > 0 && obj.len() > schema.max_properties as usize {
        return Err("too many properties".to_string());
    }
    for (k, val) in obj {
        if let Some(ps) = schema.properties.get(k) {
            validate_value(val, ps)?;
        }
    }
    Ok(())
}

pub fn validate_array(json_str: String, schema: Box<JsonSchema>) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
    let arr = v
        .as_array()
        .ok_or_else(|| "expected JSON array".to_string())?;
    if schema.min_items > 0 && arr.len() < schema.min_items as usize {
        return Err("array has too few items".to_string());
    }
    if schema.max_items > 0 && arr.len() > schema.max_items as usize {
        return Err("array has too many items".to_string());
    }
    if let Some(items_schema) = &schema.items_schema {
        for item in arr {
            validate_value(item, items_schema)?;
        }
    }
    if schema.unique_items {
        let mut seen = std::collections::HashSet::new();
        for item in arr {
            if !seen.insert(item.to_string()) {
                return Err("array items must be unique".to_string());
            }
        }
    }
    Ok(())
}

pub fn validate_string(json_str: String, schema: Box<JsonSchema>) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
    let s = v
        .as_str()
        .ok_or_else(|| "expected JSON string".to_string())?;
    if schema.min_length > 0 && s.len() < schema.min_length as usize {
        return Err("string too short".to_string());
    }
    if schema.max_length > 0 && s.len() > schema.max_length as usize {
        return Err("string too long".to_string());
    }
    if !schema.pattern.is_empty() && !s.contains(&schema.pattern) {
        return Err(format!(
            "string does not match pattern '{}'",
            schema.pattern
        ));
    }
    if !schema.enum_values.is_empty() && !schema.enum_values.iter().any(|x| x == s) {
        return Err("string not in enum".to_string());
    }
    Ok(())
}

pub fn validate_number(json_str: String, schema: Box<JsonSchema>) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
    let n = v
        .as_f64()
        .ok_or_else(|| "expected JSON number".to_string())?;
    if schema.schema_type == "integer" && n.fract() != 0.0 {
        return Err("expected integer".to_string());
    }
    if schema.has_minimum && n < schema.minimum {
        return Err("number below minimum".to_string());
    }
    if schema.has_maximum && n > schema.maximum {
        return Err("number above maximum".to_string());
    }
    if schema.has_exclusive_minimum && n <= schema.exclusive_minimum {
        return Err("number not above exclusive minimum".to_string());
    }
    if schema.has_exclusive_maximum && n >= schema.exclusive_maximum {
        return Err("number not below exclusive maximum".to_string());
    }
    if schema.multiple_of > 0.0 && (n / schema.multiple_of).fract() != 0.0 {
        return Err("number not a multipleOf".to_string());
    }
    Ok(())
}

#[derive(Clone)]
pub struct JsonSchema {
    pub schema_type: String,
    pub properties: std::collections::HashMap<String, Box<JsonSchema>>,
    pub required: Vec<String>,
    pub additional_properties: bool,
    pub min_properties: isize,
    pub max_properties: isize,
    pub items_schema: Option<Box<JsonSchema>>,
    pub min_items: isize,
    pub max_items: isize,
    pub unique_items: bool,
    pub min_length: isize,
    pub max_length: isize,
    pub pattern: String,
    pub format: String,
    pub enum_values: Vec<String>,
    pub minimum: f64,
    pub maximum: f64,
    pub exclusive_minimum: f64,
    pub exclusive_maximum: f64,
    pub has_minimum: bool,
    pub has_maximum: bool,
    pub has_exclusive_minimum: bool,
    pub has_exclusive_maximum: bool,
    pub multiple_of: f64,
}

fn empty_schema() -> Box<JsonSchema> {
    Box::new(JsonSchema {
        schema_type: String::new(),
        properties: std::collections::HashMap::new(),
        required: Vec::new(),
        additional_properties: true,
        min_properties: 0,
        max_properties: 0,
        items_schema: None,
        min_items: 0,
        max_items: 0,
        unique_items: false,
        min_length: 0,
        max_length: 0,
        pattern: String::new(),
        format: String::new(),
        enum_values: Vec::new(),
        minimum: 0.0,
        maximum: 0.0,
        exclusive_minimum: 0.0,
        exclusive_maximum: 0.0,
        has_minimum: false,
        has_maximum: false,
        has_exclusive_minimum: false,
        has_exclusive_maximum: false,
        multiple_of: 0.0,
    })
}

pub fn parse_json_schema(schema_str: String) -> Result<Box<JsonSchema>, String> {
    let v: serde_json::Value =
        serde_json::from_str(&schema_str).map_err(|e| format!("invalid JSON schema: {}", e))?;
    let obj = v
        .as_object()
        .ok_or_else(|| "schema must be object".to_string())?;
    build_json_schema_from_map(obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

pub fn build_json_schema_from_map(
    obj: std::collections::HashMap<String, serde_json::Value>,
) -> Result<Box<JsonSchema>, String> {
    let mut schema = empty_schema();
    if let Some(t) = obj.get("type").and_then(|v| v.as_str()) {
        schema.schema_type = t.to_string();
    }
    if let Some(arr) = obj.get("required").and_then(|v| v.as_array()) {
        schema.required = arr
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect();
    }
    if let Some(b) = obj.get("additionalProperties").and_then(|v| v.as_bool()) {
        schema.additional_properties = b;
    }
    if let Some(p) = obj.get("properties").and_then(|v| v.as_object()) {
        for (k, val) in p {
            if let Some(m) = val.as_object() {
                schema.properties.insert(
                    k.clone(),
                    build_json_schema_from_map(
                        m.iter().map(|(kk, vv)| (kk.clone(), vv.clone())).collect(),
                    )?,
                );
            }
        }
    }
    if let Some(items) = obj.get("items").and_then(|v| v.as_object()) {
        schema.items_schema = Some(build_json_schema_from_map(
            items.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        )?);
    }
    apply_string_constraints(&mut schema, obj.clone());
    apply_int_constraints(&mut schema, obj.clone());
    apply_float_constraints(&mut schema, obj);
    Ok(schema)
}

pub fn apply_string_constraints(
    schema: &mut JsonSchema,
    obj: std::collections::HashMap<String, serde_json::Value>,
) {
    if let Some(n) = obj.get("minLength").and_then(|v| v.as_i64()) {
        schema.min_length = n as isize;
    }
    if let Some(n) = obj.get("maxLength").and_then(|v| v.as_i64()) {
        schema.max_length = n as isize;
    }
    if let Some(s) = obj.get("pattern").and_then(|v| v.as_str()) {
        schema.pattern = s.to_string();
    }
    if let Some(s) = obj.get("format").and_then(|v| v.as_str()) {
        schema.format = s.to_string();
    }
    if let Some(arr) = obj.get("enum").and_then(|v| v.as_array()) {
        schema.enum_values = arr
            .iter()
            .map(|x| {
                x.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| x.to_string())
            })
            .collect();
    }
}

pub fn apply_int_constraints(
    schema: &mut JsonSchema,
    obj: std::collections::HashMap<String, serde_json::Value>,
) {
    if let Some(n) = obj.get("minItems").and_then(|v| v.as_i64()) {
        schema.min_items = n as isize;
    }
    if let Some(n) = obj.get("maxItems").and_then(|v| v.as_i64()) {
        schema.max_items = n as isize;
    }
    if let Some(n) = obj.get("minProperties").and_then(|v| v.as_i64()) {
        schema.min_properties = n as isize;
    }
    if let Some(n) = obj.get("maxProperties").and_then(|v| v.as_i64()) {
        schema.max_properties = n as isize;
    }
    if let Some(b) = obj.get("uniqueItems").and_then(|v| v.as_bool()) {
        schema.unique_items = b;
    }
}

pub fn apply_float_constraints(
    schema: &mut JsonSchema,
    obj: std::collections::HashMap<String, serde_json::Value>,
) {
    if let Some(n) = obj.get("minimum").and_then(|v| v.as_f64()) {
        schema.minimum = n;
        schema.has_minimum = true;
    }
    if let Some(n) = obj.get("maximum").and_then(|v| v.as_f64()) {
        schema.maximum = n;
        schema.has_maximum = true;
    }
    if let Some(n) = obj.get("exclusiveMinimum").and_then(|v| v.as_f64()) {
        schema.exclusive_minimum = n;
        schema.has_exclusive_minimum = true;
    }
    if let Some(n) = obj.get("exclusiveMaximum").and_then(|v| v.as_f64()) {
        schema.exclusive_maximum = n;
        schema.has_exclusive_maximum = true;
    }
    if let Some(n) = obj.get("multipleOf").and_then(|v| v.as_f64()) {
        schema.multiple_of = n;
    }
}

pub fn detect_json_type(s: String) -> String {
    let t = s.trim();
    if t.starts_with('{') {
        "object".to_string()
    } else if t.starts_with('[') {
        "array".to_string()
    } else if t.starts_with('"') {
        "string".to_string()
    } else if t == "true" || t == "false" {
        "boolean".to_string()
    } else if t == "null" {
        "null".to_string()
    } else if is_json_integer(t.to_string()) {
        "integer".to_string()
    } else {
        "number".to_string()
    }
}

pub fn is_json_integer(s: String) -> bool {
    s.trim().parse::<i64>().is_ok()
}

pub fn normalize_json(s: String) -> String {
    serde_json::from_str::<serde_json::Value>(&s)
        .map(|v| v.to_string())
        .unwrap_or(s)
}
