// Schema syntax validation.

pub fn validate_schema(
    schema_type: crate::domain::SchemaType,
    schema_str: String,
) -> Result<(), String> {
    match schema_type {
        crate::domain::SchemaType::avro => validate_avro_schema_syntax(schema_str),
        crate::domain::SchemaType::json => validate_json_schema_syntax(schema_str),
        crate::domain::SchemaType::protobuf => validate_protobuf_schema_syntax(schema_str),
    }
}

pub fn validate_avro_schema_syntax(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value =
        serde_json::from_str(&schema_str).map_err(|e| format!("invalid Avro JSON: {}", e))?;
    let t = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
    if t.is_empty() {
        return Err("Avro schema missing type".to_string());
    }
    match t {
        "record" => validate_avro_record_schema(schema_str),
        "enum" => validate_avro_enum_schema(schema_str),
        "array" => validate_avro_array_schema(schema_str),
        "map" => validate_avro_map_schema(schema_str),
        "fixed" => validate_avro_fixed_schema(schema_str),
        _ => Ok(()),
    }
}

pub fn validate_avro_record_schema(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if v.get("name").and_then(|x| x.as_str()).is_none() {
        return Err("Avro record missing name".to_string());
    }
    if !v.get("fields").map(|f| f.is_array()).unwrap_or(false) {
        return Err("Avro record missing fields".to_string());
    }
    Ok(())
}

pub fn validate_avro_enum_schema(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if !v.get("symbols").map(|f| f.is_array()).unwrap_or(false) {
        return Err("Avro enum missing symbols".to_string());
    }
    Ok(())
}

pub fn validate_avro_array_schema(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if v.get("items").is_none() {
        return Err("Avro array missing items".to_string());
    }
    Ok(())
}

pub fn validate_avro_map_schema(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if v.get("values").is_none() {
        return Err("Avro map missing values".to_string());
    }
    Ok(())
}

pub fn validate_avro_fixed_schema(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if v.get("size").and_then(|x| x.as_i64()).is_none() {
        return Err("Avro fixed missing size".to_string());
    }
    Ok(())
}

pub fn validate_json_schema_syntax(schema_str: String) -> Result<(), String> {
    serde_json::from_str::<serde_json::Value>(&schema_str)
        .map_err(|e| format!("invalid JSON schema: {}", e))?;
    Ok(())
}

pub fn validate_json_schema_keywords(schema_str: String) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    if v.get("type").is_none() && v.get("properties").is_none() {
        return Err("JSON schema missing type or properties".to_string());
    }
    Ok(())
}

pub fn validate_protobuf_schema_syntax(schema_str: String) -> Result<(), String> {
    if !schema_str.contains("message ") {
        return Err("Protobuf schema missing message definition".to_string());
    }
    if !schema_str.contains('{') || !schema_str.contains('}') {
        return Err("Protobuf schema has unbalanced braces".to_string());
    }
    Ok(())
}

pub fn validate_protobuf_fields(body: String) -> Result<(), String> {
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with("//") || line.ends_with('{') || line == "}" {
            continue;
        }
        if line.ends_with(';') && line.contains('=') {
            let num = line
                .split('=')
                .nth(1)
                .and_then(|s| s.trim().split(';').next())
                .and_then(|s| s.trim().parse::<isize>().ok());
            if num.is_none() || num.unwrap() <= 0 {
                return Err(format!("invalid protobuf field: {}", line));
            }
        }
    }
    Ok(())
}
