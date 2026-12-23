// Avro binary encoder/decoder.

use crate::service::schema::encoder::Format;
use crate::service::schema::encoder_primitives::*;
use crate::service::schema::{AvroField, AvroSchema};

impl AvroEncoder {
    pub fn format(&mut self) -> Format {
        Format::avro
    }
    pub fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        let schema = crate::service::schema::avro_compatibility::parse_avro_schema(schema_str)?;
        let json_str = String::from_utf8_lossy(&data).to_string();
        let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
        let obj = v
            .as_object()
            .ok_or_else(|| "expected JSON object for Avro record".to_string())?;
        let mut map = std::collections::HashMap::new();
        for (k, val) in obj {
            map.insert(k.clone(), val.to_string());
        }
        self.encode_record(map, schema)
    }
    pub fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String> {
        let schema = crate::service::schema::avro_compatibility::parse_avro_schema(schema_str)?;
        let reader = AvroReader { data, pos: 0 };
        Ok(self.decode_record(reader, schema)?.into_bytes())
    }
    pub fn encode_record(
        &mut self,
        data: std::collections::HashMap<String, String>,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        for f in &schema.fields {
            let value = data
                .get(&f.name)
                .cloned()
                .unwrap_or_else(|| "null".to_string());
            let bytes = self.encode_field_value(
                f.clone(),
                f.field_type.clone(),
                f.is_nullable,
                f.union_types.clone(),
                value,
                schema.clone(),
            )?;
            out.extend(bytes);
        }
        Ok(out)
    }
    pub fn decode_record(
        &mut self,
        mut reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        let mut obj = serde_json::Map::new();
        for f in &schema.fields {
            let v = self.decode_field_value(f.clone(), reader.clone(), schema.clone())?;
            let json_val: serde_json::Value =
                serde_json::from_str(&v).unwrap_or(serde_json::Value::String(v));
            obj.insert(f.name.clone(), json_val);
            reader.pos = self.last_pos.max(reader.pos);
        }
        Ok(serde_json::Value::Object(obj).to_string())
    }
    pub fn encode_field_value(
        &mut self,
        field: AvroField,
        field_type: String,
        is_nullable: bool,
        union_types: Vec<String>,
        value: String,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let _ = (field, is_nullable);
        if field_type == "union" || !union_types.is_empty() {
            return self.encode_union_value(value, union_types, schema);
        }
        self.encode_value_by_type(field_type, value, schema)
    }
    pub fn encode_value_by_type(
        &mut self,
        field_type: String,
        value: String,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        match field_type.as_str() {
            "null" => Ok(Vec::new()),
            "boolean" => Ok(vec![if parse_json_bool(value).unwrap_or(false) {
                1
            } else {
                0
            }]),
            "int" => Ok(encode_varint_zigzag(parse_json_long(value).unwrap_or(0))),
            "long" => Ok(encode_varint_zigzag(parse_json_long(value).unwrap_or(0))),
            "float" => Ok(encode_float(parse_json_float(value).unwrap_or(0.0) as f32)),
            "double" => Ok(encode_double(parse_json_double(value).unwrap_or(0.0))),
            "string" => {
                let s = parse_json_string_value(value.clone()).unwrap_or(value);
                Ok(encode_string(s))
            }
            "bytes" => Ok(encode_bytes(
                parse_json_bytes(value).ok_or_else(|| "invalid bytes value".to_string())?,
            )),
            "enum" => self.encode_enum_value(value, schema),
            "array" => self.encode_array(value, schema),
            "map" => self.encode_map(value, schema),
            "fixed" => self.encode_fixed(parse_json_bytes(value).unwrap_or_default(), schema),
            _ => {
                let s = parse_json_string_value(value.clone()).unwrap_or(value);
                Ok(encode_string(s))
            }
        }
    }
    pub fn decode_field_value(
        &mut self,
        field: AvroField,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        if field.is_union || field.field_type == "union" {
            return self.decode_union_value(field.union_types, reader, schema);
        }
        self.decode_value_by_type(field.field_type, reader, schema)
    }
    pub fn decode_value_by_type(
        &mut self,
        field_type: String,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        let start = reader.pos as usize;
        let (val, next_pos) = match field_type.as_str() {
            "null" => ("null".to_string(), start),
            "boolean" => {
                if start >= reader.data.len() {
                    return Err("unexpected EOF reading bool".to_string());
                }
                (decode_bool(reader.clone())?.to_string(), start + 1)
            }
            "int" | "long" => {
                let v = decode_varint_zigzag(reader.clone())?;
                (v.to_string(), start + encode_varint_zigzag(v).len())
            }
            "float" => (
                serde_json::to_string(&decode_float(reader.clone())?)
                    .unwrap_or_else(|_| "0".to_string()),
                start + 4,
            ),
            "double" => (
                serde_json::to_string(&decode_double(reader.clone())?)
                    .unwrap_or_else(|_| "0".to_string()),
                start + 8,
            ),
            "string" => {
                let len = decode_varint_zigzag(reader.clone())?;
                if len < 0 {
                    return Err("negative string length".to_string());
                }
                let hdr = encode_varint_zigzag(len).len();
                let end = start + hdr + len as usize;
                if end > reader.data.len() {
                    return Err("unexpected EOF reading string".to_string());
                }
                let s = String::from_utf8(reader.data[start + hdr..end].to_vec())
                    .map_err(|e| e.to_string())?;
                (serde_json::Value::String(s).to_string(), end)
            }
            "bytes" => {
                let len = decode_varint_zigzag(reader.clone())?;
                if len < 0 {
                    return Err("negative bytes length".to_string());
                }
                let hdr = encode_varint_zigzag(len).len();
                let end = start + hdr + len as usize;
                if end > reader.data.len() {
                    return Err("unexpected EOF reading bytes".to_string());
                }
                (
                    format_json_bytes(reader.data[start + hdr..end].to_vec()),
                    end,
                )
            }
            "enum" => {
                let idx = decode_varint_zigzag(reader.clone())? as usize;
                let s = schema
                    .symbols
                    .get(idx)
                    .cloned()
                    .ok_or_else(|| "enum index out of range".to_string())?;
                (
                    serde_json::Value::String(s).to_string(),
                    start + encode_varint_zigzag(idx as i64).len(),
                )
            }
            "array" => {
                let v = self.decode_array(reader.clone(), schema)?;
                (v, self.last_pos as usize)
            }
            "map" => {
                let v = self.decode_map(reader.clone(), schema)?;
                (v, self.last_pos as usize)
            }
            "fixed" => {
                let v = self.decode_fixed(reader.clone(), schema)?;
                (format_json_bytes(v), self.last_pos as usize)
            }
            _ => {
                let len = decode_varint_zigzag(reader.clone())?;
                if len < 0 {
                    return Err("negative string length".to_string());
                }
                let hdr = encode_varint_zigzag(len).len();
                let end = start + hdr + len as usize;
                if end > reader.data.len() {
                    return Err("unexpected EOF reading string".to_string());
                }
                let s = String::from_utf8(reader.data[start + hdr..end].to_vec())
                    .map_err(|e| e.to_string())?;
                (serde_json::Value::String(s).to_string(), end)
            }
        };
        self.last_pos = next_pos as isize;
        Ok(val)
    }
    pub fn encode_union_value(
        &mut self,
        value: String,
        union_types: Vec<String>,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let idx = union_types
            .iter()
            .position(|t| self.matches_union_type(value.clone(), t.clone(), schema.clone()))
            .ok_or_else(|| format!("value does not match any union type: {}", value))?;
        let mut out = encode_varint_zigzag(idx as i64);
        let t = union_types[idx].clone();
        if t != "null" {
            out.extend(self.encode_value_by_type(t, value, schema)?);
        }
        Ok(out)
    }
    pub fn matches_union_type(
        &mut self,
        value: String,
        union_type: String,
        schema: AvroSchema,
    ) -> bool {
        if union_type == "null" {
            return is_json_null(value);
        }
        match union_type.as_str() {
            "boolean" => parse_json_bool(value).is_some(),
            "int" | "long" => parse_json_long(value).is_some(),
            "float" | "double" => parse_json_double(value).is_some(),
            "string" => parse_json_string_value(value).is_some(),
            "array" => serde_json::from_str::<serde_json::Value>(&value)
                .map(|v| v.is_array())
                .unwrap_or(false),
            "map" => serde_json::from_str::<serde_json::Value>(&value)
                .map(|v| v.is_object())
                .unwrap_or(false),
            "enum" => {
                let s = parse_json_string_value(value.clone()).unwrap_or(value);
                schema.symbols.contains(&s)
            }
            _ => true,
        }
    }
    pub fn decode_union_value(
        &mut self,
        union_types: Vec<String>,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        let idx = decode_varint_zigzag(reader.clone())? as usize;
        let consumed = encode_varint_zigzag(idx as i64).len() as isize;
        let t = union_types
            .get(idx)
            .cloned()
            .ok_or_else(|| "union index out of range".to_string())?;
        if t == "null" {
            self.last_pos = reader.pos + consumed;
            return Ok("null".to_string());
        }
        let mut rr = reader;
        rr.pos += consumed;
        self.decode_value_by_type(t, rr, schema)
    }
    pub fn encode_enum_value(
        &mut self,
        value: String,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let symbol = parse_json_string_value(value.clone()).unwrap_or(value);
        let idx = schema
            .symbols
            .iter()
            .position(|s| s == &symbol)
            .ok_or_else(|| format!("enum symbol not found: {}", symbol))?;
        Ok(encode_varint_zigzag(idx as i64))
    }
    pub fn decode_enum(
        &mut self,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        let idx = decode_varint_zigzag(reader.clone())? as usize;
        let s = schema
            .symbols
            .get(idx)
            .cloned()
            .ok_or_else(|| "enum index out of range".to_string())?;
        self.last_pos = reader.pos + encode_varint_zigzag(idx as i64).len() as isize;
        Ok(serde_json::Value::String(s).to_string())
    }
    pub fn encode_array(
        &mut self,
        json_str: String,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
        let arr = v.as_array().ok_or_else(|| "expected array".to_string())?;
        let mut out = Vec::new();
        if !arr.is_empty() {
            out.extend(encode_varint_zigzag(arr.len() as i64));
            for item in arr {
                let s = match item {
                    serde_json::Value::String(s) => {
                        serde_json::Value::String(s.clone()).to_string()
                    }
                    o => o.to_string(),
                };
                out.extend(self.encode_value_by_type(
                    schema.items_type.clone(),
                    s,
                    schema.clone(),
                )?);
            }
        }
        out.extend(encode_varint_zigzag(0));
        Ok(out)
    }
    pub fn decode_array(
        &mut self,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<String, String> {
        let mut items = Vec::new();
        let mut pos = reader.pos;
        loop {
            let mut r = reader.clone();
            r.pos = pos;
            let count = decode_varint_zigzag(r.clone())?;
            pos += encode_varint_zigzag(count).len() as isize;
            if count == 0 {
                break;
            }
            let n = if count < 0 {
                (-count) as usize
            } else {
                count as usize
            };
            if count < 0 {
                let mut r2 = reader.clone();
                r2.pos = pos;
                let _ = decode_varint_zigzag(r2)?;
                pos += 1;
            }
            for _ in 0..n {
                let mut r2 = reader.clone();
                r2.pos = pos;
                let v = self.decode_value_by_type(schema.items_type.clone(), r2, schema.clone())?;
                pos = self.last_pos;
                items.push(serde_json::from_str(&v).unwrap_or(serde_json::Value::String(v)));
            }
        }
        self.last_pos = pos;
        Ok(serde_json::Value::Array(items).to_string())
    }
    pub fn encode_map(&mut self, json_str: String, schema: AvroSchema) -> Result<Vec<u8>, String> {
        let v: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| e.to_string())?;
        let obj = v.as_object().ok_or_else(|| "expected object".to_string())?;
        let mut out = Vec::new();
        if !obj.is_empty() {
            out.extend(encode_varint_zigzag(obj.len() as i64));
            for (k, val) in obj {
                out.extend(encode_string(k.clone()));
                let s = match val {
                    serde_json::Value::String(st) => st.clone(),
                    o => o.to_string(),
                };
                out.extend(self.encode_value_by_type(
                    schema.values_type.clone(),
                    s,
                    schema.clone(),
                )?);
            }
        }
        out.extend(encode_varint_zigzag(0));
        Ok(out)
    }
    pub fn decode_map(&mut self, reader: AvroReader, schema: AvroSchema) -> Result<String, String> {
        let mut obj = serde_json::Map::new();
        let mut pos = reader.pos;
        loop {
            let mut r = reader.clone();
            r.pos = pos;
            let count = decode_varint_zigzag(r)?;
            pos += encode_varint_zigzag(count).len() as isize;
            if count == 0 {
                break;
            }
            let n = if count < 0 {
                (-count) as usize
            } else {
                count as usize
            };
            for _ in 0..n {
                let mut rk = reader.clone();
                rk.pos = pos;
                let key = decode_string(rk)?;
                pos += encode_string(key.clone()).len() as isize;
                let mut rv = reader.clone();
                rv.pos = pos;
                let val =
                    self.decode_value_by_type(schema.values_type.clone(), rv, schema.clone())?;
                pos = self.last_pos;
                obj.insert(
                    key,
                    serde_json::from_str(&val).unwrap_or(serde_json::Value::String(val)),
                );
            }
        }
        self.last_pos = pos;
        Ok(serde_json::Value::Object(obj).to_string())
    }
    pub fn encode_fixed(&mut self, data: Vec<u8>, schema: AvroSchema) -> Result<Vec<u8>, String> {
        if schema.fixed_size > 0 && data.len() != schema.fixed_size as usize {
            return Err(format!(
                "fixed size mismatch: expected {}, got {}",
                schema.fixed_size,
                data.len()
            ));
        }
        Ok(data)
    }
    pub fn decode_fixed(
        &mut self,
        reader: AvroReader,
        schema: AvroSchema,
    ) -> Result<Vec<u8>, String> {
        let size = schema.fixed_size.max(0) as usize;
        let start = reader.pos as usize;
        let end = start + size;
        if end > reader.data.len() {
            return Err("unexpected EOF decoding fixed".to_string());
        }
        self.last_pos = end as isize;
        Ok(reader.data[start..end].to_vec())
    }
}

#[derive(Clone)]
pub struct AvroReader {
    pub data: Vec<u8>,
    pub pos: isize,
}

pub struct AvroEncoder {
    pub last_pos: isize,
}

pub fn new_avro_encoder() -> Result<AvroEncoder, String> {
    Ok(AvroEncoder { last_pos: 0 })
}

pub fn decode_varint_zigzag(reader: AvroReader) -> Result<i64, String> {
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
    Ok(((result >> 1) as i64) ^ (-((result & 1) as i64)))
}

pub fn decode_string(reader: AvroReader) -> Result<String, String> {
    let bytes = decode_bytes(reader)?;
    String::from_utf8(bytes).map_err(|e| e.to_string())
}

pub fn decode_bytes(reader: AvroReader) -> Result<Vec<u8>, String> {
    let len = decode_varint_zigzag(reader.clone())?;
    if len < 0 {
        return Err("negative bytes length".to_string());
    }
    let header = encode_varint_zigzag(len).len();
    let start = reader.pos as usize + header;
    let end = start + len as usize;
    if end > reader.data.len() {
        return Err("unexpected EOF reading bytes".to_string());
    }
    Ok(reader.data[start..end].to_vec())
}

pub fn decode_float(reader: AvroReader) -> Result<f32, String> {
    let start = reader.pos as usize;
    if start + 4 > reader.data.len() {
        return Err("unexpected EOF reading float".to_string());
    }
    Ok(f32::from_le_bytes(
        reader.data[start..start + 4].try_into().unwrap(),
    ))
}

pub fn decode_double(reader: AvroReader) -> Result<f64, String> {
    let start = reader.pos as usize;
    if start + 8 > reader.data.len() {
        return Err("unexpected EOF reading double".to_string());
    }
    Ok(f64::from_le_bytes(
        reader.data[start..start + 8].try_into().unwrap(),
    ))
}

pub fn decode_bool(reader: AvroReader) -> Result<bool, String> {
    let start = reader.pos as usize;
    if start >= reader.data.len() {
        return Err("unexpected EOF reading bool".to_string());
    }
    Ok(reader.data[start] != 0)
}

pub fn parse_json_bytes(json_str: String) -> Option<Vec<u8>> {
    let v: serde_json::Value = serde_json::from_str(&json_str).ok()?;
    match v {
        serde_json::Value::String(s) => Some(s.into_bytes()),
        serde_json::Value::Array(a) => Some(
            a.iter()
                .filter_map(|x| x.as_u64().map(|n| n as u8))
                .collect(),
        ),
        _ => None,
    }
}

pub fn format_json_bytes(bytes: Vec<u8>) -> String {
    match String::from_utf8(bytes.clone()) {
        Ok(s) => serde_json::Value::String(s).to_string(),
        Err(_) => serde_json::Value::Array(
            bytes
                .into_iter()
                .map(|b| serde_json::Value::from(b as u64))
                .collect(),
        )
        .to_string(),
    }
}

pub fn parse_json_long(json_str: String) -> Option<i64> {
    serde_json::from_str::<serde_json::Value>(&json_str)
        .ok()?
        .as_i64()
}

pub fn parse_json_float(json_str: String) -> Option<f64> {
    parse_json_double(json_str)
}

pub fn parse_json_double(json_str: String) -> Option<f64> {
    let v: serde_json::Value = serde_json::from_str(&json_str).ok()?;
    v.as_f64().or_else(|| v.as_i64().map(|x| x as f64))
}

pub fn parse_json_bool(json_str: String) -> Option<bool> {
    serde_json::from_str::<serde_json::Value>(&json_str)
        .ok()?
        .as_bool()
}

pub fn is_json_null(json_str: String) -> bool {
    json_str.trim() == "null"
}

impl crate::service::schema::encoder::Encoder for AvroEncoder {
    fn encode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        AvroEncoder::encode(self, data, schema)
    }
    fn decode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String> {
        AvroEncoder::decode(self, data, schema)
    }
    fn format(&mut self) -> Format {
        AvroEncoder::format(self)
    }
}

use crate::service::schema::encoder_json_helpers::parse_json_string_value;
