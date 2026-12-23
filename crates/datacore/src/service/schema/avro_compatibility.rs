// Avro schema parsing and compatibility checks.

use serde_json::Value;

#[derive(Clone)]
pub struct AvroField {
    pub name: String,
    pub field_type: String,
    pub has_default: bool,
    pub is_nullable: bool,
    pub is_array: bool,
    pub is_map: bool,
    pub is_union: bool,
    pub union_types: Vec<String>,
}

#[derive(Clone)]
pub struct AvroSchema {
    pub schema_type: String,
    pub name: String,
    pub namespace: String,
    pub fields: Vec<AvroField>,
    pub symbols: Vec<String>,
    pub items_type: String,
    pub values_type: String,
    pub union_types: Vec<String>,
    pub fixed_size: isize,
}

fn field_from_json(v: &Value) -> Option<AvroField> {
    let name = v.get("name")?.as_str()?.to_string();
    let tv = v.get("type")?;
    let (field_type, is_nullable, is_array, is_map, is_union, union_types) = match tv {
        Value::String(s) => (
            s.clone(),
            s == "null",
            s == "array",
            s == "map",
            false,
            Vec::new(),
        ),
        Value::Array(arr) => {
            let types: Vec<String> = arr
                .iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect();
            (
                "union".to_string(),
                types.iter().any(|t| t == "null"),
                false,
                false,
                true,
                types,
            )
        }
        Value::Object(o) => {
            let t = o
                .get("type")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            (
                t.clone(),
                false,
                t == "array",
                t == "map",
                false,
                Vec::new(),
            )
        }
        _ => return None,
    };
    Some(AvroField {
        name,
        field_type,
        has_default: v.get("default").is_some(),
        is_nullable,
        is_array,
        is_map,
        is_union,
        union_types,
    })
}

pub fn parse_avro_fields(schema_str: String) -> Result<Vec<AvroField>, String> {
    let v: Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    let fields = v
        .get("fields")
        .and_then(|f| f.as_array())
        .ok_or_else(|| "missing fields".to_string())?;
    Ok(fields.iter().filter_map(field_from_json).collect())
}

pub fn parse_single_avro_field(field_json: String) -> Option<AvroField> {
    let v: Value = serde_json::from_str(&field_json).ok()?;
    field_from_json(&v)
}

pub fn parse_union_types(union_str: String) -> Vec<String> {
    union_str
        .trim_matches(|c| c == '[' || c == ']' || c == '"' || c == ' ')
        .split(',')
        .map(|s| s.trim().trim_matches('"').to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

pub fn parse_avro_schema(schema_str: String) -> Result<AvroSchema, String> {
    let v: Value = serde_json::from_str(&schema_str).map_err(|e| e.to_string())?;
    let schema_type = v
        .get("type")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let name = v
        .get("name")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let namespace = v
        .get("namespace")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let fields = parse_avro_fields(schema_str.clone()).unwrap_or_default();
    let symbols = v
        .get("symbols")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let items_type = v
        .get("items")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let values_type = v
        .get("values")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let union_types = v
        .get("type")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let fixed_size = v.get("size").and_then(|x| x.as_i64()).unwrap_or(0) as isize;
    Ok(AvroSchema {
        schema_type,
        name,
        namespace,
        fields,
        symbols,
        items_type,
        values_type,
        union_types,
        fixed_size,
    })
}

pub fn check_avro_backward_compatible(old_schema: String, new_schema: String) -> bool {
    let (Ok(old), Ok(new)) = (parse_avro_schema(old_schema), parse_avro_schema(new_schema)) else {
        return false;
    };
    if old.schema_type == "enum" && new.schema_type == "enum" {
        return check_avro_enum_backward_compatible(old, new);
    }
    if old.schema_type == "record" && new.schema_type == "record" {
        return check_avro_record_backward_compatible(old, new);
    }
    old.schema_type == new.schema_type
}

pub fn check_avro_forward_compatible(old_schema: String, new_schema: String) -> bool {
    let (Ok(old), Ok(new)) = (parse_avro_schema(old_schema), parse_avro_schema(new_schema)) else {
        return false;
    };
    if old.schema_type == "enum" && new.schema_type == "enum" {
        return check_avro_enum_forward_compatible(old, new);
    }
    if old.schema_type == "record" && new.schema_type == "record" {
        return check_avro_record_forward_compatible(old, new);
    }
    old.schema_type == new.schema_type
}

pub fn check_avro_record_backward_compatible(
    old_schema: AvroSchema,
    new_schema: AvroSchema,
) -> bool {
    // New reader reads old data: new fields absent in old must have defaults.
    for nf in &new_schema.fields {
        match old_schema.fields.iter().find(|of| of.name == nf.name) {
            Some(of) => {
                if !is_avro_type_compatible(of.clone(), nf.clone()) {
                    return false;
                }
            }
            None => {
                if !nf.has_default {
                    return false;
                }
            }
        }
    }
    true
}

pub fn check_avro_record_forward_compatible(
    old_schema: AvroSchema,
    new_schema: AvroSchema,
) -> bool {
    // Old reader reads new data: old fields absent in new must have defaults.
    for of in &old_schema.fields {
        match new_schema.fields.iter().find(|nf| nf.name == of.name) {
            Some(nf) => {
                if !is_avro_type_compatible(of.clone(), nf.clone()) {
                    return false;
                }
            }
            None => {
                if !of.has_default {
                    return false;
                }
            }
        }
    }
    true
}

pub fn check_avro_enum_backward_compatible(old_schema: AvroSchema, new_schema: AvroSchema) -> bool {
    old_schema
        .symbols
        .iter()
        .all(|s| new_schema.symbols.contains(s))
}

pub fn check_avro_enum_forward_compatible(old_schema: AvroSchema, new_schema: AvroSchema) -> bool {
    new_schema
        .symbols
        .iter()
        .all(|s| old_schema.symbols.contains(s))
}

pub fn is_avro_type_compatible(old_field: AvroField, new_field: AvroField) -> bool {
    let numeric = |t: &str| matches!(t, "int" | "long" | "float" | "double");
    if old_field.field_type == new_field.field_type {
        return true;
    }
    if old_field.is_union || new_field.is_union {
        let old_types = if old_field.is_union {
            old_field.union_types.clone()
        } else {
            vec![old_field.field_type.clone()]
        };
        let new_types = if new_field.is_union {
            new_field.union_types.clone()
        } else {
            vec![new_field.field_type.clone()]
        };
        return old_types
            .iter()
            .all(|t| t == "null" || new_types.contains(t));
    }
    numeric(&old_field.field_type) && numeric(&new_field.field_type)
}
