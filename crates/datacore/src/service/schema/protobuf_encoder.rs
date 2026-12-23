// Protobuf wire-format encoder/decoder (subset).

use crate::service::schema::encoder::Format;

impl ProtobufEncoder {
    pub fn format(&mut self) -> Format {
        Format::protobuf
    }
    pub fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        let msg = parse_protobuf_schema(schema_str)?;
        let json_str = String::from_utf8_lossy(&data).to_string();
        encode_message(json_str, msg)
    }
    pub fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        let msg = parse_protobuf_schema(schema_str)?;
        let reader = ProtoReader { data, pos: 0 };
        Ok(decode_message(reader, msg)?.into_bytes())
    }
}

impl crate::service::schema::encoder::Encoder for ProtobufEncoder {
    fn encode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        ProtobufEncoder::encode(self, data, schema)
    }
    fn decode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        ProtobufEncoder::decode(self, data, schema)
    }
    fn format(&mut self) -> Format {
        ProtobufEncoder::format(self)
    }
}

pub struct ProtobufEncoder {}

pub fn new_protobuf_encoder() -> Result<ProtobufEncoder, String> {
    Ok(ProtobufEncoder {})
}

pub const wire_varint: i64 = 0;
pub const wire_64bit: i64 = 1;
pub const wire_length_delimited: i64 = 2;
pub const wire_32bit: i64 = 5;

fn encode_varint_u64(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        if v < 0x80 {
            out.push(v as u8);
            break;
        }
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    out
}

fn zigzag32(v: i32) -> u32 {
    ((v << 1) ^ (v >> 31)) as u32
}
fn zigzag64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn encode_tag(field_number: isize, wire: isize) -> Vec<u8> {
    encode_varint_u64(((field_number as u64) << 3) | (wire as u64))
}

fn json_scalar(value: &serde_json::Value, field_type: &str) -> Result<Vec<u8>, String> {
    match field_type {
        "int32" | "int64" | "uint32" | "uint64" | "bool" | "enum" => {
            let n = match value {
                serde_json::Value::Bool(b) => {
                    if *b {
                        1
                    } else {
                        0
                    }
                }
                serde_json::Value::Number(n) => n
                    .as_i64()
                    .unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64),
                serde_json::Value::String(s) => s.parse::<i64>().unwrap_or(0),
                _ => 0,
            };
            Ok(encode_varint_u64(n as u64))
        }
        "sint32" => {
            let n = value
                .as_i64()
                .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0) as i32;
            Ok(encode_varint_u64(zigzag32(n) as u64))
        }
        "sint64" => {
            let n = value
                .as_i64()
                .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0);
            Ok(encode_varint_u64(zigzag64(n)))
        }
        "fixed64" | "sfixed64" | "double" => {
            let n = value
                .as_f64()
                .or_else(|| value.as_i64().map(|x| x as f64))
                .unwrap_or(0.0);
            let bits = if field_type == "double" {
                n.to_bits()
            } else {
                n as i64 as u64
            };
            Ok(bits.to_le_bytes().to_vec())
        }
        "fixed32" | "sfixed32" | "float" => {
            let n = value
                .as_f64()
                .or_else(|| value.as_i64().map(|x| x as f64))
                .unwrap_or(0.0);
            let bits = if field_type == "float" {
                (n as f32).to_bits()
            } else {
                n as i32 as u32
            };
            Ok(bits.to_le_bytes().to_vec())
        }
        "string" | "bytes" => {
            let bytes = match value {
                serde_json::Value::String(s) => s.clone().into_bytes(),
                other => other.to_string().into_bytes(),
            };
            let mut out = encode_varint_u64(bytes.len() as u64);
            out.extend(bytes);
            Ok(out)
        }
        _ => Err(format!("unsupported protobuf field type: {}", field_type)),
    }
}

pub fn encode_message(json_str: String, schema: ProtoMessage) -> Result<Vec<u8>, String> {
    let v: serde_json::Value =
        serde_json::from_str(&json_str).map_err(|e| format!("invalid JSON: {}", e))?;
    let obj = v
        .as_object()
        .ok_or_else(|| "expected JSON object".to_string())?;
    let mut out = Vec::new();
    for field in &schema.fields {
        let Some(val) = obj.get(&field.name) else {
            continue;
        };
        if field.is_repeated {
            if let Some(arr) = val.as_array() {
                for item in arr {
                    out.extend(encode_field(item.to_string(), field.clone())?);
                }
            }
        } else {
            out.extend(encode_field(val.to_string(), field.clone())?);
        }
    }
    Ok(out)
}

pub fn encode_field(value: String, field: ProtoField) -> Result<Vec<u8>, String> {
    let v: serde_json::Value = serde_json::from_str(&value).map_err(|e| e.to_string())?;
    if v.is_null() {
        return Ok(Vec::new());
    }
    let wire = get_wire_type(field.field_type.clone());
    let mut out = encode_tag(field.number, wire);
    out.extend(json_scalar(&v, &field.field_type)?);
    Ok(out)
}

pub fn decode_message(reader: ProtoReader, schema: ProtoMessage) -> Result<String, String> {
    let mut obj = serde_json::Map::new();
    let mut repeated: std::collections::HashMap<String, Vec<serde_json::Value>> =
        std::collections::HashMap::new();
    let len = reader.data.len();
    let mut pos = reader.pos;
    while (pos as usize) < len {
        let mut cur = ProtoReader {
            data: reader.data.clone(),
            pos,
        };
        let tag = proto_decode_varint(cur.clone())?;
        pos += encode_varint_u64(tag).len() as isize;
        let field_number = (tag >> 3) as isize;
        let wire_type = (tag & 7) as isize;
        let Some(field) = schema
            .fields
            .iter()
            .find(|f| f.number == field_number)
            .cloned()
        else {
            let mut skip = ProtoReader {
                data: reader.data.clone(),
                pos,
            };
            if wire_type == wire_varint as isize {
                let v = proto_decode_varint(skip.clone())?;
                pos += encode_varint_u64(v).len() as isize;
            } else if wire_type == wire_64bit as isize {
                pos += 8;
            } else if wire_type == wire_32bit as isize {
                pos += 4;
            } else if wire_type == wire_length_delimited as isize {
                let n = proto_decode_varint(skip.clone())? as isize;
                pos += encode_varint_u64(n as u64).len() as isize + n;
            } else {
                return Err(format!("cannot skip wire type: {}", wire_type));
            }
            if (pos as usize) > len {
                return Err("unexpected EOF skipping field".to_string());
            }
            continue;
        };
        cur.pos = pos;
        let (val, new_pos) = decode_field_at(cur, field.clone(), wire_type)?;
        pos = new_pos;
        if field.is_repeated {
            repeated.entry(field.name.clone()).or_default().push(val);
        } else {
            obj.insert(field.name.clone(), val);
        }
    }
    for (k, v) in repeated {
        obj.insert(k, serde_json::Value::Array(v));
    }
    Ok(serde_json::Value::Object(obj).to_string())
}

fn decode_field_at(
    reader: ProtoReader,
    field: ProtoField,
    wire_type: isize,
) -> Result<(serde_json::Value, isize), String> {
    let start = reader.pos as usize;
    match wire_type {
        w if w == wire_varint as isize => {
            let raw = proto_decode_varint(reader.clone())?;
            let next = start + encode_varint_u64(raw).len();
            let val = match field.field_type.as_str() {
                "bool" => serde_json::Value::Bool(raw != 0),
                "sint32" => {
                    let z = raw as u32;
                    serde_json::Value::from(((z >> 1) as i32) ^ (-((z & 1) as i32)))
                }
                "sint64" => serde_json::Value::from(((raw >> 1) as i64) ^ (-((raw & 1) as i64))),
                "int32" | "int64" => serde_json::Value::from(raw as i64),
                _ => serde_json::Value::from(raw),
            };
            Ok((val, next as isize))
        }
        w if w == wire_64bit as isize => {
            let raw = proto_decode_fixed64(reader.clone())?;
            let next = start + 8;
            let val = if field.field_type == "double" {
                serde_json::Value::from(f64::from_bits(raw))
            } else {
                serde_json::Value::from(raw)
            };
            Ok((val, next as isize))
        }
        w if w == wire_length_delimited as isize => {
            let len = proto_decode_varint(reader.clone())? as usize;
            let hdr = encode_varint_u64(len as u64).len();
            let s = start + hdr;
            let e = s + len;
            if e > reader.data.len() {
                return Err("unexpected EOF reading length-delimited field".to_string());
            }
            let bytes = reader.data[s..e].to_vec();
            let val = if field.field_type == "bytes" {
                serde_json::Value::String(String::from_utf8_lossy(&bytes).to_string())
            } else {
                serde_json::Value::String(String::from_utf8_lossy(&bytes).to_string())
            };
            Ok((val, e as isize))
        }
        w if w == wire_32bit as isize => {
            let raw = proto_decode_fixed32(reader.clone())?;
            let next = start + 4;
            let val = if field.field_type == "float" {
                serde_json::Value::from(f32::from_bits(raw) as f64)
            } else {
                serde_json::Value::from(raw)
            };
            Ok((val, next as isize))
        }
        _ => Err(format!("unsupported protobuf wire type: {}", wire_type)),
    }
}

pub fn decode_field(
    reader: ProtoReader,
    field: ProtoField,
    wire_type: isize,
) -> Result<String, String> {
    Ok(decode_field_at(reader, field, wire_type)?.0.to_string())
}

pub fn skip_field(reader: ProtoReader, wire_type: isize) -> Result<(), String> {
    let start = reader.pos as usize;
    match wire_type {
        w if w == wire_varint as isize => {
            let raw = proto_decode_varint(reader)?;
            let _ = start + encode_varint_u64(raw).len();
            Ok(())
        }
        w if w == wire_64bit as isize || w == wire_32bit as isize => Ok(()),
        w if w == wire_length_delimited as isize => {
            let len = proto_decode_varint(reader)? as usize;
            if start + len > usize::MAX / 2 {
                return Err("invalid length".to_string());
            }
            Ok(())
        }
        _ => Err(format!("cannot skip wire type: {}", wire_type)),
    }
}

#[derive(Clone)]
pub struct ProtoReader {
    pub data: Vec<u8>,
    pub pos: isize,
}

pub fn proto_decode_varint(reader: ProtoReader) -> Result<u64, String> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    let mut pos = reader.pos as usize;
    loop {
        if pos >= reader.data.len() {
            return Err("unexpected EOF reading varint".to_string());
        }
        let b = reader.data[pos];
        pos += 1;
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err("varint too long".to_string());
        }
    }
    Ok(result)
}

pub fn proto_decode_zigzag32(reader: ProtoReader) -> Result<isize, String> {
    let raw = proto_decode_varint(reader)? as u32;
    Ok((((raw >> 1) as i32) ^ (-((raw & 1) as i32))) as isize)
}

pub fn proto_decode_zigzag64(reader: ProtoReader) -> Result<i64, String> {
    let raw = proto_decode_varint(reader)?;
    Ok(((raw >> 1) as i64) ^ (-((raw & 1) as i64)))
}

pub fn proto_decode_fixed32(reader: ProtoReader) -> Result<u32, String> {
    let start = reader.pos as usize;
    if start + 4 > reader.data.len() {
        return Err("unexpected EOF reading fixed32".to_string());
    }
    Ok(u32::from_le_bytes(
        reader.data[start..start + 4].try_into().unwrap(),
    ))
}

pub fn proto_decode_fixed64(reader: ProtoReader) -> Result<u64, String> {
    let start = reader.pos as usize;
    if start + 8 > reader.data.len() {
        return Err("unexpected EOF reading fixed64".to_string());
    }
    Ok(u64::from_le_bytes(
        reader.data[start..start + 8].try_into().unwrap(),
    ))
}

pub fn get_wire_type(field_type: String) -> isize {
    match field_type.as_str() {
        "int32" | "int64" | "uint32" | "uint64" | "sint32" | "sint64" | "bool" | "enum" => {
            wire_varint as isize
        }
        "fixed64" | "sfixed64" | "double" => wire_64bit as isize,
        "string" | "bytes" | "message" => wire_length_delimited as isize,
        "fixed32" | "sfixed32" | "float" => wire_32bit as isize,
        _ => wire_length_delimited as isize,
    }
}

#[derive(Clone)]
pub struct ProtoMessage {
    pub name: String,
    pub fields: Vec<ProtoField>,
}

#[derive(Clone)]
pub struct ProtoField {
    pub name: String,
    pub field_type: String,
    pub number: isize,
    pub is_repeated: bool,
    pub is_optional: bool,
    pub is_enum: bool,
    pub enum_values: Vec<String>,
}

pub fn parse_protobuf_schema(schema_str: String) -> Result<ProtoMessage, String> {
    let mut name = String::new();
    let mut fields = Vec::new();
    let mut enum_values: Vec<String> = Vec::new();
    let mut in_enum = false;
    for raw_line in schema_str.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with("//") {
            continue;
        }
        if line.starts_with("enum ") {
            in_enum = true;
            if name.is_empty() {
                name = line
                    .trim_start_matches("enum ")
                    .trim_end_matches('{')
                    .trim()
                    .to_string();
            }
            continue;
        }
        if in_enum {
            if line.starts_with('}') {
                in_enum = false;
                continue;
            }
            if let Some(eq) = line.find('=') {
                let sym = line[..eq].trim();
                if !sym.is_empty() {
                    enum_values.push(sym.to_string());
                }
            }
            continue;
        }
        if line.starts_with("message ") {
            if name.is_empty() {
                name = line
                    .trim_start_matches("message ")
                    .trim_end_matches('{')
                    .trim()
                    .to_string();
            }
            continue;
        }
        if line.starts_with('}')
            || line.starts_with("syntax")
            || line.starts_with("package")
            || line.starts_with("import")
        {
            continue;
        }
        if let Some(mut f) = parse_proto_field(line.to_string()) {
            if f.field_type == "enum"
                || !enum_values.is_empty() && !is_primitive_proto_type(&f.field_type)
            {
                if enum_values.iter().any(|v| v == &f.field_type)
                    || enum_values.is_empty() && f.field_type == "enum"
                {
                    f.is_enum = true;
                    f.enum_values = enum_values.clone();
                }
            }
            fields.push(f);
        }
    }
    if name.is_empty() {
        return Err("protobuf schema missing message definition".to_string());
    }
    Ok(ProtoMessage { name, fields })
}

fn is_primitive_proto_type(t: &str) -> bool {
    matches!(
        t,
        "double"
            | "float"
            | "int32"
            | "int64"
            | "uint32"
            | "uint64"
            | "sint32"
            | "sint64"
            | "fixed32"
            | "fixed64"
            | "sfixed32"
            | "sfixed64"
            | "bool"
            | "string"
            | "bytes"
    )
}

pub fn parse_proto_field(line: String) -> Option<ProtoField> {
    let line = line.trim();
    if line.is_empty() || line.starts_with("//") || line.ends_with('{') || line == "}" {
        return None;
    }
    if !line.ends_with(';') || !line.contains('=') {
        return None;
    }
    let eq = line.find('=')?;
    let left = line[..eq].trim();
    let number = line[eq + 1..]
        .trim()
        .trim_end_matches(';')
        .trim()
        .parse::<isize>()
        .ok()?;
    let parts: Vec<&str> = left.split_whitespace().collect();
    if parts.len() < 2 {
        return None;
    }
    let (is_repeated, is_optional, rest) = if parts[0] == "repeated" {
        (true, false, &parts[1..])
    } else if parts[0] == "optional" {
        (false, true, &parts[1..])
    } else {
        (false, false, &parts[..])
    };
    if rest.len() < 2 {
        return None;
    }
    let field_type = rest[0]
        .trim_start_matches("map<")
        .trim_end_matches('>')
        .to_string();
    let field_type = if rest[0].starts_with("map<") {
        "message".to_string()
    } else {
        field_type
    };
    Some(ProtoField {
        name: rest[1].to_string(),
        field_type,
        number,
        is_repeated,
        is_optional,
        is_enum: false,
        enum_values: Vec::new(),
    })
}
